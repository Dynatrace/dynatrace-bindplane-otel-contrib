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
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/azureblob"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/blobconsume"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// sealFixture is a sealed blob whose last line or footer is the final residue, plus a resume offset
// at the start of record 3.
type sealFixture struct {
	content []byte
	mid     int64 // offset of record 3
	end     int64 // offset a complete seal flush stores
}

func sealFixtureFor(tc chunkCase, keys []string) sealFixture {
	content := []byte(tc.render(keys))
	f := sealFixture{content: content, end: int64(len(content))}
	switch tc.format {
	case BlobFormatRecordsJSON:
		f.mid = int64(strings.Index(string(content), `,{"k":"r3`))
		f.end -= int64(len(`]}`)) // the footer is validated, not consumed
	default:
		f.content = content[:len(content)-1] // final line without a trailing newline
		f.end = int64(len(f.content))
		f.mid = int64(strings.Index(string(content), "r3"))
		if tc.format == BlobFormatJSON {
			f.mid -= int64(len(`{"k":"`))
		}
	}
	return f
}

func sealProgress(f sealFixture, offset int64) BlobProgress {
	prog := BlobProgress{Offset: offset, LastModified: chunkLM}
	if offset > 0 {
		prog.Fingerprint = blobconsume.Fingerprint(f.content[:offset], minFingerprintSize)
	}
	return prog
}

func mockOf(r *pollingReceiver) *azureblob.MockBlobClient {
	return r.azureClient.(*azureblob.MockBlobClient)
}

func requireBoundedReads(t *testing.T, blob *chunkedBlob, chunk, tail int64) {
	t.Helper()
	reads := blob.deltaReads(minFingerprintSize)
	if tail > chunk {
		require.Greater(t, len(reads), 1, "the tail is read in several requests")
	}
	for _, rd := range reads {
		require.Positive(t, rd[1], "no seal read is unbounded")
		require.LessOrEqual(t, rd[1], chunk, "every seal read is capped at the chunk size")
	}
}

func TestPollingReceiver_flushSealedBlob_ChunkedMatchesUnchunked(t *testing.T) {
	// Every chunk size, including ones that split every record, flushes each remaining record once
	// and whole and returns the same offset and fingerprint as one unbounded read.
	keys := keysOf(12)
	for _, tc := range chunkCases {
		t.Run(tc.name, func(t *testing.T) {
			f := sealFixtureFor(tc, keys)
			for _, start := range []int64{0, f.mid} {
				t.Run(fmt.Sprintf("start=%d", start), func(t *testing.T) {
					want := keys
					if start > 0 {
						want = keys[3:]
					}
					stored := sealProgress(f, start)
					wantFP := stored.Fingerprint
					if start == 0 {
						wantFP = f.content[:minFingerprintSize] // fingerprinted from the consumed prefix
					}
					for _, chunk := range []int64{1, 5, 13, 64} {
						t.Run(fmt.Sprintf("chunk=%d", chunk), func(t *testing.T) {
							blob := &chunkedBlob{content: f.content}
							next := &flakyLogs{}
							r := chunkReceiver(tc, blob, NewPollingCheckpoint(), next, chunk, minFingerprintSize)
							off, fp, err := r.flushSealedBlob(context.Background(), "b"+tc.ext, stored)
							require.NoError(t, err)
							require.Equal(t, want, next.delivered(), "each record once, whole, in order")
							require.Equal(t, f.end, off)
							require.Equal(t, wantFP, fp)
							requireBoundedReads(t, blob, chunk, int64(len(f.content))-start)
						})
					}
				})
			}
		})
	}
}

func TestPollingReceiver_flushSealedBlob_CrashMidFlushResumes(t *testing.T) {
	// A process death partway through a chunked seal flush resumes, after restart, from the last
	// chunk the journal committed: every record is delivered exactly once.
	keys := keysOf(12)
	for _, tc := range chunkCases {
		t.Run(tc.name, func(t *testing.T) {
			f := sealFixtureFor(tc, keys)
			name := "b" + tc.ext
			store := newBatchStore()
			stored := sealProgress(f, f.mid)
			stored.LastModified = journalTestNow.Add(-24 * time.Hour) // aged out at the next poll end
			seed := NewPollingCheckpoint()
			seed.UpdateProgress(name, stored)

			// Run 1 seals the blob at poll end and dies mid-flush (identity read, three chunks, then held).
			reached := make(chan struct{})
			first := &flakyLogs{}
			r1 := chunkJournalReceiver(store, tc, holdRead(&chunkedBlob{content: f.content}, 5, reached), first, 8)
			require.NoError(t, store.SaveStorageData(context.Background(), r1.checkpointKey(), seed))
			expectStream(mockOf(r1), nil, true)
			require.NoError(t, r1.Start(context.Background(), nil))
			waitClosed(t, reached)
			waitJournalIdle(t, r1)
			saved, ok := r1.currentProgress(name)
			require.True(t, ok)
			require.Greater(t, saved.Offset, stored.Offset, "chunks were flushed before the crash")
			require.True(t, saved.ReadInProgress)
			require.Empty(t, saved.LastReadError)
			kill(t, store, r1)
			require.False(t, pollFinalized(store.memStore, r1.checkpointKey()), "the crashed poll never saved its checkpoint")

			// Run 2 replays the journal, seals the blob again and finishes the flush.
			blob := &chunkedBlob{content: f.content}
			second := &flakyLogs{}
			r2 := chunkJournalReceiver(store, tc, blob.serve, second, 8)
			expectStream(mockOf(r2), nil, true)
			require.NoError(t, r2.Start(context.Background(), nil))
			require.Eventually(t, func() bool { return pollFinalized(store.memStore, r2.checkpointKey()) }, 5*time.Second, time.Millisecond)
			require.NoError(t, r2.Shutdown(context.Background()))

			require.Equal(t, saved.Offset, blob.deltaReads(minFingerprintSize)[0][0], "the flush resumes at the journaled offset")
			require.Equal(t, keys[3:], append(first.delivered(), second.delivered()...), "each record exactly once")
			final, _ := store.savedCheckpoint(t, r2.checkpointKey()).ProgressFor(name)
			require.Equal(t, BlobProgress{Offset: f.end, Fingerprint: stored.Fingerprint, LastModified: stored.LastModified, Sealed: true}, final)
		})
	}
}

func TestPollingReceiver_finalizeAgedBlobs_ChunkedFlushFailureResumes(t *testing.T) {
	keys := keysOf(12)
	for _, tc := range chunkCases {
		for name, fail := range map[string]struct {
			read error
			next map[int]bool
		}{
			"download error":   {read: errors.New("connection reset")},
			"downstream error": {next: map[int]bool{3: true}},
		} {
			t.Run(tc.name+" "+name, func(t *testing.T) {
				f := sealFixtureFor(tc, keys)
				blobName := "b" + tc.ext
				stored := sealProgress(f, f.mid)
				blob := &chunkedBlob{content: f.content}
				if fail.read != nil {
					blob.failRead = map[int]error{4: fail.read}
				}
				cp := NewPollingCheckpoint()
				next := &flakyLogs{failOn: fail.next}
				r := chunkReceiver(tc, blob, cp, next, 8, minFingerprintSize)
				r.cfg.DeleteOnRead = true
				mockOf(r).EXPECT().DeleteBlob(mock.Anything, "c", blobName).Return(nil).Maybe()

				r.finalizeAgedBlobs(context.Background(), map[string]BlobProgress{blobName: stored})
				retry, ok := cp.ProgressFor(blobName)
				require.True(t, ok, "re-tracked for a later retry")
				require.Equal(t, 1, retry.FinalizeFailures)
				require.Greater(t, retry.Offset, stored.Offset, "chunks before the failure stay committed")
				require.Less(t, retry.Offset, f.end)
				mockOf(r).AssertNotCalled(t, "DeleteBlob", mock.Anything, mock.Anything, mock.Anything)

				r.finalizeAgedBlobs(context.Background(), map[string]BlobProgress{blobName: retry})
				require.Equal(t, keys[3:], next.delivered(), "every record delivered exactly once across the retry")
				mockOf(r).AssertCalled(t, "DeleteBlob", mock.Anything, "c", blobName)
				_, ok = cp.ProgressFor(blobName)
				require.False(t, ok, "a deleted blob leaves no mid-flush entry behind")
			})
		}
	}
}

func TestPollingReceiver_finalizeAgedBlobs_ChunkedFlushSealsClean(t *testing.T) {
	// Without delete_on_read the sealed entry carries the final offset and no in-progress marker.
	keys := keysOf(12)
	for _, tc := range chunkCases {
		t.Run(tc.name, func(t *testing.T) {
			f := sealFixtureFor(tc, keys)
			blob := &chunkedBlob{content: f.content}
			cp := NewPollingCheckpoint()
			next := &flakyLogs{}
			r := chunkReceiver(tc, blob, cp, next, 8, minFingerprintSize)
			stored := sealProgress(f, f.mid)
			r.finalizeAgedBlobs(context.Background(), map[string]BlobProgress{"b" + tc.ext: stored})
			require.Equal(t, keys[3:], next.delivered())
			prog, _ := cp.ProgressFor("b" + tc.ext)
			require.Equal(t, BlobProgress{Offset: f.end, Fingerprint: stored.Fingerprint, LastModified: chunkLM, Sealed: true}, prog)
			requireBoundedReads(t, blob, 8, int64(len(f.content))-f.mid)
		})
	}
}

func TestPollingReceiver_finalizeAgedBlobs_ChunkedUnparseableResidueQuarantines(t *testing.T) {
	for _, c := range []struct {
		name      string
		tc        chunkCase
		content   string
		delivered []string
		offset    int
	}{
		{"records-json truncated record", chunkCases[0], `{"records":[{"k":"a"},{"k":"b"},{"k":"c`, []string{"a", "b"}, len(`{"records":[{"k":"a"},{"k":"b"}`)},
		{"records-json missing footer", chunkCases[0], `{"records":[{"k":"a"},{"k":"b"}`, []string{"a", "b"}, len(`{"records":[{"k":"a"},{"k":"b"}`)},
		{"json non-object final line", chunkCases[1], "{\"k\":\"a\"}\n{\"k\":\"b\"}\n42", []string{"a", "b"}, len("{\"k\":\"a\"}\n{\"k\":\"b\"}\n")},
		{"json truncated final line", chunkCases[1], "{\"k\":\"a\"}\n{\"k\":\"b\"}\n{\"k\":\"c", []string{"a", "b"}, len("{\"k\":\"a\"}\n{\"k\":\"b\"}\n")},
	} {
		t.Run(c.name, func(t *testing.T) {
			blob := &chunkedBlob{content: []byte(c.content)}
			cp := NewPollingCheckpoint()
			next := &flakyLogs{}
			r := chunkReceiver(c.tc, blob, cp, next, 8, minFingerprintSize)
			r.cfg.DeleteOnRead = true
			r.finalizeAgedBlobs(context.Background(), map[string]BlobProgress{"b.json": {LastModified: chunkLM}})
			require.Equal(t, c.delivered, next.delivered())
			prog, ok := cp.ProgressFor("b.json")
			require.True(t, ok, "the blob is kept")
			require.True(t, prog.Quarantined)
			require.Equal(t, int64(c.offset), prog.Offset)
			require.Empty(t, prog.LastReadError)
			mockOf(r).AssertNotCalled(t, "DeleteBlob", mock.Anything, mock.Anything, mock.Anything)
			requireBoundedReads(t, blob, 8, int64(len(c.content)))
		})
	}
}

func TestPollingReceiver_flushSealedBlob_StuckRecordsJSONStopsReading(t *testing.T) {
	// A non-object element can never be consumed, so the flush stops at it rather than buffering
	// the rest of the blob behind it.
	content := []byte(`{"records":[{"k":"a"},5,` + strings.Repeat(`{"k":"z"},`, 50) + `{"k":"z"}]}`)
	blob := &chunkedBlob{content: content}
	next := &flakyLogs{}
	r := chunkReceiver(chunkCases[0], blob, NewPollingCheckpoint(), next, 8, minFingerprintSize)
	off, _, err := r.flushSealedBlob(context.Background(), "b.json", BlobProgress{LastModified: chunkLM})
	require.ErrorIs(t, err, errSealedBlobUnparseable)
	require.Equal(t, []string{"a"}, next.delivered())
	require.Equal(t, int64(len(`{"records":[{"k":"a"}`)), off)
	requireBoundedReads(t, blob, 8, int64(len(content)))
	var read int64
	for _, rd := range blob.deltaReads(minFingerprintSize) {
		read += rd[1]
	}
	require.Less(t, read, int64(len(content))/2, "reading stops near the stuck element")
}

func TestPollingReceiver_flushSealedBlob_MidFlushReadOutcomes(t *testing.T) {
	tc := chunkCases[1]
	content := []byte("{\"k\":\"a\"}\n{\"k\":\"b\"}\n{\"k\":\"c\"}\n") // 10-byte lines
	blob := &chunkedBlob{content: content, failRead: map[int]error{2: blobNotFoundErr()}}
	next := &flakyLogs{}
	r := chunkReceiver(tc, blob, NewPollingCheckpoint(), next, 10, minFingerprintSize)
	off, fp, err := r.flushSealedBlob(context.Background(), "b.json", BlobProgress{LastModified: chunkLM})
	require.ErrorIs(t, err, errSealedBlobGone, "a blob deleted mid-flush has nothing left to flush")
	require.Equal(t, int64(10), off, "the chunk read before stays committed")
	require.Equal(t, content[:10], fp, "the fingerprint covers the consumed prefix")
	require.Equal(t, []string{"a"}, next.delivered())
}

func TestPollingReceiver_flushSealedBlob_FromStartSetsFingerprint(t *testing.T) {
	// A flush from offset 0 fingerprints the consumed prefix, so no saved entry has a nil
	// fingerprint at a nonzero offset.
	keys := keysOf(12)
	for _, tc := range chunkCases {
		t.Run(tc.name, func(t *testing.T) {
			f := sealFixtureFor(tc, keys)
			name := "b" + tc.ext
			blob := &chunkedBlob{content: f.content}
			cp := NewPollingCheckpoint()
			r := chunkReceiver(tc, blob, cp, &flakyLogs{}, 8, minFingerprintSize)
			var mu sync.Mutex
			var saved []BlobProgress
			blob.seen = func(_, _ int64) {
				r.mut.Lock()
				prog, ok := cp.ProgressFor(name)
				r.mut.Unlock()
				if ok {
					mu.Lock()
					saved = append(saved, prog)
					mu.Unlock()
				}
			}
			off, fp, err := r.flushSealedBlob(context.Background(), name, BlobProgress{LastModified: chunkLM})
			require.NoError(t, err)
			require.Equal(t, f.end, off)
			require.Equal(t, f.content[:minFingerprintSize], fp)
			mu.Lock()
			defer mu.Unlock()
			require.NotEmpty(t, saved, "the flush saves progress mid-read")
			for _, p := range saved {
				require.Equal(t, f.content[:min(p.Offset, int64(minFingerprintSize))], p.Fingerprint, "offset %d", p.Offset)
			}
		})
	}
}

func TestPollingReceiver_flushSealedBlob_BlobShrinksMidFlush(t *testing.T) {
	// A blob truncated or replaced between chunks is not spliced onto the old prefix; the flush
	// fails so finalize retries it and re-checks identity.
	tc := chunkCases[1]
	content := []byte("{\"k\":\"a\"}\n{\"k\":\"b\"}\n{\"k\":\"c\"}\n") // 10-byte lines
	for name, replacement := range map[string][]byte{
		"truncated below the read offset": []byte("{\"k\":\"n\"}"),
		"replaced by a shorter blob":      []byte("{\"k\":\"n\"}\n{\"k\":\"m\"}\n"),
	} {
		t.Run(name, func(t *testing.T) {
			blob := &chunkedBlob{content: content}
			blob.afterRead = func(n int, _ int64) {
				if n == 1 {
					blob.set(replacement)
				}
			}
			next := &flakyLogs{}
			r := chunkReceiver(tc, blob, NewPollingCheckpoint(), next, 10, minFingerprintSize)
			off, _, err := r.flushSealedBlob(context.Background(), "b.json", BlobProgress{LastModified: chunkLM})
			require.ErrorIs(t, err, errBlobChangedMidRead)
			require.Equal(t, int64(10), off, "the chunk read before stays committed")
			require.Equal(t, []string{"a"}, next.delivered(), "no bytes of the replacement are emitted")
		})
	}
}

func TestPollingReceiver_flushSealedBlob_ChunkedTextEndingInNewline(t *testing.T) {
	// A text tail that ends in a newline leaves no residue, so nothing extra is emitted.
	tc := chunkCases[2]
	keys := keysOf(6)
	content := []byte(tc.render(keys))
	next := &flakyLogs{}
	r := chunkReceiver(tc, &chunkedBlob{content: content}, NewPollingCheckpoint(), next, 8, minFingerprintSize)
	off, _, err := r.flushSealedBlob(context.Background(), "b.log", BlobProgress{LastModified: chunkLM})
	require.NoError(t, err)
	require.Equal(t, keys, next.delivered())
	require.Equal(t, int64(len(content)), off)
}

func TestChunkReadError(t *testing.T) {
	cause := errors.New("connection reset")
	err := error(&chunkReadError{err: cause})
	require.Equal(t, "connection reset", err.Error())
	require.ErrorIs(t, err, cause)
}
