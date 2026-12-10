// Copyright Dynatrace LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package azureblobpollingreceiver

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/azureblob"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	xstorage "go.opentelemetry.io/collector/extension/xextension/storage"
)

// chunkJournalReceiver is newJournalTestReceiver for tc's format, reading through read in chunk-byte requests.
func chunkJournalReceiver(store *batchStore, tc chunkCase, read func(context.Context, string, string, int64, int64) ([]byte, int64, error), next *flakyLogs, chunk int64) *pollingReceiver {
	mc := new(azureblob.MockBlobClient)
	mc.EXPECT().DownloadBlobRange(mock.Anything, "c", mock.Anything, mock.Anything, mock.Anything).RunAndReturn(read).Maybe()
	r := newJournalTestReceiver(store, mc, nil)
	r.cfg.BlobFormat, r.cfg.EnablePerLineText, r.cfg.FingerprintSize = tc.format, tc.perLine, minFingerprintSize
	r.withConsumer(tc.newCons(next))
	r.readChunkSize = chunk
	return r
}

// holdRead serves blob but holds read n (1-based, every read counted) until ctx ends, like a request
// in flight when the process dies; reached is closed once read n starts.
func holdRead(blob *chunkedBlob, n int32, reached chan struct{}) func(context.Context, string, string, int64, int64) ([]byte, int64, error) {
	var reads atomic.Int32
	return func(ctx context.Context, c, name string, off, count int64) ([]byte, int64, error) {
		if reads.Add(1) == n {
			close(reached)
			<-ctx.Done()
			return nil, 0, ctx.Err()
		}
		return blob.serve(ctx, c, name, off, count)
	}
}

// waitClosed waits for ch to close.
func waitClosed(t *testing.T, ch chan struct{}) {
	t.Helper()
	require.Eventually(t, func() bool {
		select {
		case <-ch:
			return true
		default:
			return false
		}
	}, 5*time.Second, time.Millisecond)
}

// setFrozen makes every write to s fail (or succeed again), so nothing after a simulated process death lands.
func (s *batchStore) setFrozen(frozen bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failBatch = frozen
	s.failSet = nil
	if frozen {
		s.failSet = func(string) bool { return true }
	}
}

// kill stops r as a process death would after the journal committed everything queued: no later write lands.
func kill(t *testing.T, store *batchStore, r *pollingReceiver) {
	t.Helper()
	waitJournalIdle(t, r)
	store.setFrozen(true)
	crash(t, r)
	store.setFrozen(false)
}

// replayedProgress starts a receiver on store and returns the progress it loaded, then stops it.
func replayedProgress(t *testing.T, store *batchStore) map[string]BlobProgress {
	t.Helper()
	mc := new(azureblob.MockBlobClient)
	expectStream(mc, nil, false)
	r := newJournalTestReceiver(store, mc, nil)
	require.NoError(t, r.Start(context.Background(), nil))
	r.mut.Lock()
	out := make(map[string]BlobProgress, len(r.checkpoint.Progress))
	for k, v := range r.checkpoint.Progress {
		out[k] = v
	}
	r.mut.Unlock()
	crash(t, r)
	return out
}

func TestPollingReceiver_Journal_DeletedBlobNotReplayed(t *testing.T) {
	// A blob deleted after its seal flush must not come back from journal entries the flush wrote.
	tc := chunkCases[0]
	f := sealFixtureFor(tc, keysOf(12))
	name := "b" + tc.ext
	store := newBatchStore()
	blob := &chunkedBlob{content: f.content}
	r := chunkJournalReceiver(store, tc, blob.serve, &flakyLogs{}, 8)
	r.cfg.DeleteOnRead = true
	mockOf(r).EXPECT().DeleteBlob(mock.Anything, "c", name).Return(nil).Once()
	startTestJournal(t, r)

	prog := sealProgress(f, f.mid)
	prog.LastModified = journalTestNow.Add(-24 * time.Hour)
	r.finalizeAgedBlobs(context.Background(), map[string]BlobProgress{name: prog})
	waitJournalIdle(t, r)
	require.Positive(t, store.journalWriteCount(), "the chunked flush journaled mid-blob progress")

	require.NotContains(t, replayedProgress(t, store), name, "a crash before the poll-end save does not revive the deleted blob")
}

func TestPollingReceiver_Journal_AgedOutRemovalsNotReplayed(t *testing.T) {
	// Entries the poll end prunes or drops stay gone after a crash during the seal flushes that follow.
	tc := chunkCases[0]
	f := sealFixtureFor(tc, keysOf(12))
	store := newBatchStore()
	blob := &chunkedBlob{content: f.content}
	reached := make(chan struct{})
	r := chunkJournalReceiver(store, tc, holdRead(blob, 2, reached), &flakyLogs{}, 8)
	startTestJournal(t, r)

	old := journalTestNow.Add(-30 * 24 * time.Hour)
	held := sealProgress(f, f.mid)
	held.LastModified = journalTestNow.Add(-24 * time.Hour)
	entries := map[string]BlobProgress{
		"pruned.json":     {Offset: 5, LastModified: old, Quarantined: true},
		"never-read.json": {LastModified: old, LastReadError: "boom"},
		"held" + tc.ext:   held,
	}
	for name, prog := range entries {
		r.saveProgress(name, prog)
	}
	waitJournalIdle(t, r)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.finalizePoll(ctx, journalTestNow.Add(-time.Hour), journalTestNow)
	}()
	waitClosed(t, reached) // the held blob's flush is in flight, so the poll-end save hasn't run
	waitJournalIdle(t, r)
	store.setFrozen(true)
	cancel()
	<-done
	store.setFrozen(false)

	replayed := replayedProgress(t, store)
	require.NotContains(t, replayed, "pruned.json")
	require.NotContains(t, replayed, "never-read.json")
	require.Contains(t, replayed, "held"+tc.ext, "an aged entry finalize still owns is kept")
}

func TestPollingReceiver_finalizeAgedBlobs_ChangedBeforeFirstRecordFlushes(t *testing.T) {
	// A blob that shrank before its first record was read is readable, not a failed read: once it
	// ages out it is flushed and deleted rather than dropped as never read.
	oldKeys := keysOf(12)
	newKeys := []string{"n0", "n1", "n2"}
	for _, tc := range chunkCases {
		t.Run(tc.name, func(t *testing.T) {
			replacement := []byte(tc.render(newKeys))
			blob := &chunkedBlob{content: []byte(tc.render(oldKeys))}
			blob.afterRead = func(n int, _ int64) {
				if n == 1 {
					blob.set(replacement)
				}
			}
			cp := NewPollingCheckpoint()
			next := &flakyLogs{}
			r := chunkReceiver(tc, blob, cp, next, 2, minFingerprintSize)
			r.cfg.DeleteOnRead = true
			name := "b" + tc.ext
			mockOf(r).EXPECT().DeleteBlob(mock.Anything, "c", name).Return(nil).Once()

			_, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: name, Size: 64, LastModified: chunkLM})
			require.NoError(t, err)
			prog, ok := cp.ProgressFor(name)
			require.True(t, ok)
			require.Equal(t, BlobProgress{LastModified: chunkLM, ReadInProgress: true}, prog,
				"premise: the in-progress entry is saved at offset 0")
			require.Empty(t, next.delivered())

			cp.RemoveProgress(name)
			r.finalizeAgedBlobs(context.Background(), map[string]BlobProgress{name: prog})
			require.Equal(t, newKeys, next.delivered(), "the aged blob is flushed from the start")
			mockOf(r).AssertExpectations(t)
			_, kept := cp.ProgressFor(name)
			require.False(t, kept, "the deleted blob's entry is dropped")
		})
	}
}

func TestPollingReceiver_Journal_CrashMidChunkedReadResumes(t *testing.T) {
	// A process death partway through a chunked incremental read resumes, after restart, from the
	// last chunk the journal committed: no record is re-sent or skipped.
	keys := keysOf(12)
	for _, tc := range chunkCases {
		t.Run(tc.name, func(t *testing.T) {
			content := []byte(tc.render(keys))
			name := "b" + tc.ext
			info := &azureblob.BlobInfo{Name: name, Size: int64(len(content)), LastModified: journalTestNow.Add(-time.Minute)}
			store := newBatchStore()

			// Run 1 dies while its fifth chunk is in flight; the listing never finishes, so no poll-end save.
			reached := make(chan struct{})
			first := &flakyLogs{}
			r1 := chunkJournalReceiver(store, tc, holdRead(&chunkedBlob{content: content}, 5, reached), first, 8)
			expectStream(mockOf(r1), []*azureblob.BlobInfo{info}, false)
			require.NoError(t, r1.Start(context.Background(), nil))
			waitClosed(t, reached)
			waitJournalIdle(t, r1)
			saved, ok := r1.currentProgress(name)
			require.True(t, ok)
			require.Positive(t, saved.Offset)
			require.Less(t, saved.Offset, int64(len(content)))
			require.True(t, saved.ReadInProgress)
			require.Empty(t, saved.LastReadError)
			require.NotEmpty(t, first.delivered())
			kill(t, store, r1)
			require.Empty(t, store.savedCheckpoint(t, r1.checkpointKey()).Progress, "only the journal holds the progress")

			// Run 2 lists the same unchanged blob and resumes it.
			blob := &chunkedBlob{content: content}
			second := &flakyLogs{}
			r2 := chunkJournalReceiver(store, tc, blob.serve, second, 8)
			expectStream(mockOf(r2), []*azureblob.BlobInfo{info}, true)
			require.NoError(t, r2.Start(context.Background(), nil))
			require.Eventually(t, func() bool { return pollFinalized(store.memStore, r2.checkpointKey()) }, 5*time.Second, time.Millisecond)
			require.NoError(t, r2.Shutdown(context.Background()))

			require.Equal(t, saved.Offset, blob.deltaReads(minFingerprintSize)[0][0], "the read resumes at the journaled offset")
			require.Equal(t, keys, append(first.delivered(), second.delivered()...), "each record exactly once")
			final, _ := store.savedCheckpoint(t, r2.checkpointKey()).ProgressFor(name)
			require.Empty(t, final.LastReadError, "the resumed read reached the blob end")
		})
	}
}

// journalWritesSince maps each blob journaled in store's batches after the first from to whether its
// last entry was a tombstone.
func journalWritesSince(t *testing.T, store *batchStore, from int) map[string]bool {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	out := map[string]bool{}
	for _, ops := range store.batches[from:] {
		for _, op := range ops {
			if op.Type != xstorage.Set || !isJournalKey(op.Key) {
				continue
			}
			var e journalEntry
			require.NoError(t, e.Unmarshal(op.Value))
			out[e.Name] = e.Removed
		}
	}
	return out
}

func TestPollingReceiver_finalizePoll_JournalsOnlyDroppedEntries(t *testing.T) {
	// The poll end journals only entries it drops for good: a surviving entry gets no write, and an
	// aged one finalize still works on is not tombstoned.
	tc := chunkCases[0]
	f := sealFixtureFor(tc, keysOf(12))
	store := newBatchStore()
	reached := make(chan struct{})
	r := chunkJournalReceiver(store, tc, holdRead(&chunkedBlob{content: f.content}, 1, reached), &flakyLogs{}, 8)
	startTestJournal(t, r)

	held := sealProgress(f, f.mid)
	held.LastModified = journalTestNow.Add(-24 * time.Hour)
	r.saveProgress("surviving.json", BlobProgress{Offset: 5, LastModified: journalTestNow.Add(-time.Minute)})
	r.saveProgress("pruned.json", BlobProgress{Offset: 5, LastModified: journalTestNow.Add(-30 * 24 * time.Hour), Quarantined: true})
	r.saveProgress("held"+tc.ext, held)
	waitJournalIdle(t, r)
	_, mark := store.lastBatch()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.finalizePoll(ctx, journalTestNow.Add(-time.Hour), journalTestNow)
	}()
	waitClosed(t, reached) // finalize I/O has started, so the poll end's own journal writes are queued
	waitJournalIdle(t, r)
	written := journalWritesSince(t, store, mark)
	cancel()
	<-done

	require.Equal(t, map[string]bool{"pruned.json": true}, written)
}

func TestPollingReceiver_Journal_AgedEntryNotTombstonedWhileFinalizing(t *testing.T) {
	// A progress write still queued when the poll end ages its blob out lands as progress, not a
	// tombstone, while finalize works on the blob: a crash then replays the entry rather than losing it.
	tc := chunkCases[0]
	f := sealFixtureFor(tc, keysOf(12))
	store := newBatchStore()
	reached := make(chan struct{})
	r := chunkJournalReceiver(store, tc, holdRead(&chunkedBlob{content: f.content}, 1, reached), &flakyLogs{}, 8)
	startTestJournal(t, r)

	// Hold one write in flight so the aged blob's progress is still queued when it ages out.
	store.gate = make(chan struct{})
	r.saveProgress("other.json", BlobProgress{Offset: 1, LastModified: journalTestNow.Add(-time.Minute)})
	require.Eventually(t, func() bool { return store.gated.Load() == 1 }, 5*time.Second, time.Millisecond)
	held := sealProgress(f, f.mid)
	held.LastModified = journalTestNow.Add(-24 * time.Hour)
	r.saveProgress("held"+tc.ext, held)
	_, mark := store.lastBatch()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.finalizePoll(ctx, journalTestNow.Add(-time.Hour), journalTestNow)
	}()
	waitClosed(t, reached) // held is out of the progress map and its flush is in flight
	close(store.gate)
	waitJournalIdle(t, r)
	written := journalWritesSince(t, store, mark)
	store.setFrozen(true)
	cancel()
	<-done
	store.setFrozen(false)

	require.Equal(t, map[string]bool{"other.json": false, "held" + tc.ext: false}, written, "held's last entry is progress")
	replayed := replayedProgress(t, store)
	require.Contains(t, replayed, "held"+tc.ext)
	require.Equal(t, held.Offset, replayed["held"+tc.ext].Offset)
}

func TestPollingReceiver_finalizeAgedBlobs_ChunkedFlushBlobGoneDropsEntry(t *testing.T) {
	// A blob deleted between chunks of a seal flush, after a mid-flush save re-tracked its entry, is
	// dropped and tombstoned rather than left for every later poll to flush again.
	tc := chunkCases[1]
	content := []byte("{\"k\":\"a\"}\n{\"k\":\"b\"}\n{\"k\":\"c\"}\n") // 10-byte lines
	blob := &chunkedBlob{content: content, failRead: map[int]error{2: blobNotFoundErr()}}
	store := newBatchStore()
	next := &flakyLogs{}
	r := chunkJournalReceiver(store, tc, blob.serve, next, 10)
	startTestJournal(t, r)
	_, mark := store.lastBatch()

	r.finalizeAgedBlobs(context.Background(), map[string]BlobProgress{"b.json": {LastModified: chunkLM}})
	require.Equal(t, []string{"a"}, next.delivered(), "the chunk before the delete is delivered")
	r.mut.Lock()
	_, ok := r.checkpoint.ProgressFor("b.json")
	r.mut.Unlock()
	require.False(t, ok, "the mid-flush entry is dropped")
	waitJournalIdle(t, r)
	require.Equal(t, map[string]bool{"b.json": true}, journalWritesSince(t, store, mark), "its last journal write is a tombstone")
	mockOf(r).AssertNotCalled(t, "DeleteBlob", mock.Anything, mock.Anything, mock.Anything)
}
