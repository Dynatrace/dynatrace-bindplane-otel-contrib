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

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/azureblob"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/blobconsume"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer"
	"go.uber.org/zap"
)

// chunkedBlob serves ranged reads of a mutable blob and records each read. The mutex guards
// content and reads, which the test goroutine also inspects.
type chunkedBlob struct {
	mu        sync.Mutex
	content   []byte
	reads     [][2]int64             // offset, count of every DownloadBlobRange call
	failRead  map[int]error          // 1-based read index -> error returned instead of data
	afterRead func(n int, off int64) // called (unlocked) after serving read n
	hideTotal bool                   // report total -1, as some responses do
	seen      func(off, count int64) // called (unlocked) before serving, e.g. to snapshot progress
}

func (b *chunkedBlob) serve(_ context.Context, _, _ string, offset, count int64) ([]byte, int64, error) {
	if b.seen != nil {
		b.seen(offset, count)
	}
	b.mu.Lock()
	b.reads = append(b.reads, [2]int64{offset, count})
	n := len(b.reads)
	err := b.failRead[n]
	var data []byte
	var total int64
	if err == nil {
		data, total, err = rangeOf(b.content, offset, count)
		if b.hideTotal {
			total = -1
		}
	}
	b.mu.Unlock()
	if b.afterRead != nil {
		b.afterRead(n, offset)
	}
	return data, total, err
}

func (b *chunkedBlob) deltaReads(fpSize int64) [][2]int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out [][2]int64
	for _, rd := range b.reads {
		if rd[0] == 0 && rd[1] == fpSize && fpSize != 0 {
			continue // identity read
		}
		out = append(out, rd)
	}
	return out
}

func (b *chunkedBlob) set(content []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.content = content
}

type chunkCase struct {
	name    string
	format  BlobFormat
	ext     string
	perLine bool
	render  func(keys []string) string                    // the whole blob
	newCons func(consumer.Logs) blobconsume.BatchConsumer // consumer over next
}

var chunkCases = []chunkCase{
	{
		name: "records-json", format: BlobFormatRecordsJSON, ext: ".json",
		render: func(keys []string) string {
			var parts []string
			for _, k := range keys {
				parts = append(parts, fmt.Sprintf(`{"k":%q}`, k))
			}
			return `{"records":[` + strings.Join(parts, ",") + `]}`
		},
		newCons: func(n consumer.Logs) blobconsume.BatchConsumer {
			return blobconsume.NewRecordsJSONLogsConsumer(n, zap.NewNop())
		},
	},
	{
		name: "json", format: BlobFormatJSON, ext: ".json",
		render: func(keys []string) string {
			var b strings.Builder
			for _, k := range keys {
				fmt.Fprintf(&b, "{\"k\":%q}\n", k)
			}
			return b.String()
		},
		newCons: func(n consumer.Logs) blobconsume.BatchConsumer {
			return blobconsume.NewNDJSONLogsConsumer(n, zap.NewNop())
		},
	},
	{
		name: "text", format: BlobFormatText, ext: ".log", perLine: true,
		render: func(keys []string) string { return strings.Join(keys, "\n") + "\n" },
		newCons: func(n consumer.Logs) blobconsume.BatchConsumer {
			return blobconsume.NewLineTextLogsConsumer(n)
		},
	},
}

func chunkReceiver(tc chunkCase, blob *chunkedBlob, cp *PollingCheckPoint, next consumer.Logs, chunk int64, fpSize int) *pollingReceiver {
	mc := new(azureblob.MockBlobClient)
	mc.EXPECT().DownloadBlobRange(mock.Anything, "c", mock.Anything, mock.Anything, mock.Anything).RunAndReturn(blob.serve).Maybe()
	r := &pollingReceiver{
		logger: zap.NewNop(),
		cfg: &Config{Container: "c", BlobFormat: tc.format, EnableIncrementalRead: true,
			EnablePerLineText: tc.perLine, FingerprintSize: fpSize},
		azureClient: mc, checkpoint: cp,
		readChunkSize: chunk,
		mut:           &sync.Mutex{}, wg: &sync.WaitGroup{},
	}
	return r.withConsumer(tc.newCons(next))
}

// keysOf returns n record keys of varied length so records straddle chunk boundaries.
func keysOf(n int) []string {
	var keys []string
	for i := 0; i < n; i++ {
		keys = append(keys, fmt.Sprintf("r%d%s", i, strings.Repeat("x", i%5)))
	}
	return keys
}

var chunkLM = time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)

func TestPollingReceiver_processBlobIncremental_ChunkedMatchesUnchunked(t *testing.T) {
	// Every chunk size, including ones smaller than the envelope, a record, and the fingerprint,
	// delivers each record once and whole, and stores the same offset and fingerprint as one
	// unbounded read.
	keys := keysOf(20)
	for _, tc := range chunkCases {
		t.Run(tc.name, func(t *testing.T) {
			content := []byte(tc.render(keys))
			name := "b" + tc.ext
			run := func(chunk int64) (BlobProgress, []string, *chunkedBlob) {
				blob := &chunkedBlob{content: content}
				cp := NewPollingCheckpoint()
				next := &flakyLogs{}
				r := chunkReceiver(tc, blob, cp, next, chunk, minFingerprintSize)
				processed, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: name, Size: int64(len(content)), LastModified: chunkLM})
				require.NoError(t, err)
				require.True(t, processed)
				prog, _ := cp.ProgressFor(name)
				return prog, next.delivered(), blob
			}
			want, wantDelivered, _ := run(1 << 20)
			require.Equal(t, keys, wantDelivered)
			for _, chunk := range []int64{1, 5, 13, 16, 64} {
				prog, delivered, blob := run(chunk)
				require.Equal(t, keys, delivered, "chunk %d: each record once, whole, in order", chunk)
				require.Equal(t, want, prog, "chunk %d: same offset, fingerprint and mtime as one read", chunk)
				reads := blob.deltaReads(0)
				require.Greater(t, len(reads), 1, "chunk %d: the delta is read in several requests", chunk)
				for _, rd := range reads {
					require.Positive(t, rd[1], "chunk %d: no read is unbounded", chunk)
					require.LessOrEqual(t, rd[1], chunk, "chunk %d: every read is capped at the chunk size", chunk)
				}
			}
		})
	}
}

func TestPollingReceiver_processBlobIncremental_ResumedChunkedFingerprintMatches(t *testing.T) {
	// A resumed read whose stored fingerprint is still short grows it identically when chunked.
	keys := keysOf(12)
	tc := chunkCases[0]
	content := []byte(tc.render(keys))
	start := int64(strings.Index(string(content), `,{"k":"r2`))
	stored := BlobProgress{Offset: start, Fingerprint: blobconsume.Fingerprint(content[:start], defaultFingerprintSize), LastModified: chunkLM}
	run := func(chunk int64) BlobProgress {
		cp := NewPollingCheckpoint()
		cp.UpdateProgress("b.json", stored)
		r := chunkReceiver(tc, &chunkedBlob{content: content}, cp, &flakyLogs{}, chunk, 0)
		_, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: "b.json", Size: int64(len(content)), LastModified: chunkLM.Add(time.Minute)})
		require.NoError(t, err)
		prog, _ := cp.ProgressFor("b.json")
		return prog
	}
	want := run(1 << 20)
	require.Greater(t, len(want.Fingerprint), len(stored.Fingerprint), "the short fingerprint grows")
	for _, chunk := range []int64{1, 7, 32} {
		require.Equal(t, want, run(chunk), "chunk %d", chunk)
	}
}

func TestPollingReceiver_processBlobIncremental_SavesProgressPerChunk(t *testing.T) {
	keys := keysOf(10)
	tc := chunkCases[1]
	content := []byte(tc.render(keys))
	cp := NewPollingCheckpoint()
	var mu sync.Mutex
	var savedAtRead []int64
	blob := &chunkedBlob{content: content}
	r := chunkReceiver(tc, blob, cp, &flakyLogs{}, 16, 0)
	blob.seen = func(_, _ int64) {
		r.mut.Lock()
		prog, _ := cp.ProgressFor("b.json")
		r.mut.Unlock()
		mu.Lock()
		savedAtRead = append(savedAtRead, prog.Offset)
		mu.Unlock()
	}
	_, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: "b.json", Size: int64(len(content)), LastModified: chunkLM})
	require.NoError(t, err)

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, int64(0), savedAtRead[0])
	for i := 1; i < len(savedAtRead); i++ {
		require.GreaterOrEqual(t, savedAtRead[i], savedAtRead[i-1], "read %d: a saved offset never moves back", i)
		require.LessOrEqual(t, savedAtRead[i], int64(16*i), "read %d: a saved offset never passes the bytes read so far", i)
	}
	require.Greater(t, savedAtRead[len(savedAtRead)-1], int64(0), "progress is saved before the read finishes")
}

func TestPollingReceiver_processBlobIncremental_OversizedRecord(t *testing.T) {
	big := "big" + strings.Repeat("y", 200)
	for _, tc := range chunkCases {
		t.Run(tc.name, func(t *testing.T) {
			keys := []string{"a", big, "c"}
			content := []byte(tc.render(keys))
			blob := &chunkedBlob{content: content}
			cp := NewPollingCheckpoint()
			next := &flakyLogs{}
			r := chunkReceiver(tc, blob, cp, next, 16, 0)
			processed, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: "b" + tc.ext, Size: int64(len(content)), LastModified: chunkLM})
			require.NoError(t, err)
			require.True(t, processed)
			require.Equal(t, keys, next.delivered(), "a record larger than a chunk is read whole")
			prog, _ := cp.ProgressFor("b" + tc.ext)
			require.False(t, prog.Quarantined, "an oversized record is not mistaken for a stuck blob")
		})
	}
}

func TestPollingReceiver_processBlobIncremental_OversizedRecordStillBeingWritten(t *testing.T) {
	// A large record cut off at the blob end waits for its remaining bytes; it is neither
	// quarantined nor consumed.
	tc := chunkCases[0]
	content := []byte(`{"records":[{"k":"a"},{"k":"` + strings.Repeat("y", 100))
	cp := NewPollingCheckpoint()
	next := &flakyLogs{}
	r := chunkReceiver(tc, &chunkedBlob{content: content}, cp, next, 16, 0)
	_, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: "b.json", Size: int64(len(content)), LastModified: chunkLM})
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, next.delivered())
	prog, _ := cp.ProgressFor("b.json")
	require.Equal(t, BlobProgress{
		Offset:       int64(len(`{"records":[{"k":"a"}`)),
		Fingerprint:  blobconsume.Fingerprint([]byte(`{"records":[{"k":"a"}`), defaultFingerprintSize),
		LastModified: chunkLM,
	}, prog)
}

func TestPollingReceiver_processBlobIncremental_NonObjectElementMidBlobQuarantines(t *testing.T) {
	// The read that reaches the bad element quarantines the blob, unless its last chunk holds records
	// before that element; then the quarantine waits for the blob's next change.
	tc := chunkCases[0]
	content := []byte(`{"records":[{"k":"a"},{"k":"b"},5,{"k":"c"}]}`)
	wantOffset := int64(len(`{"records":[{"k":"a"},{"k":"b"}`))
	for _, c := range []struct {
		chunk    int64
		sameRead bool
	}{{8, true}, {16, true}, {24, false}, {32, true}} {
		t.Run(fmt.Sprintf("chunk=%d", c.chunk), func(t *testing.T) {
			cp := NewPollingCheckpoint()
			next := &flakyLogs{}
			r := chunkReceiver(tc, &chunkedBlob{content: content}, cp, next, c.chunk, 0)
			poll := func(i int) BlobProgress {
				_, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: "b.json", Size: int64(len(content)), LastModified: chunkLM.Add(time.Duration(i) * time.Minute)})
				require.NoError(t, err)
				prog, _ := cp.ProgressFor("b.json")
				return prog
			}
			prog := poll(0)
			require.Equal(t, []string{"a", "b"}, next.delivered())
			require.Equal(t, c.sameRead, prog.Quarantined, "quarantined by the first read")
			if !c.sameRead {
				prog = poll(1)
				require.True(t, prog.Quarantined, "quarantined on the blob's next change")
				require.Equal(t, []string{"a", "b"}, next.delivered(), "nothing re-sent")
			}
			require.Equal(t, wantOffset, prog.Offset, "the records before the bad element stay delivered")
		})
	}
}

func TestPollingReceiver_processBlobIncremental_StopsAtSizeSeenOnFirstRead(t *testing.T) {
	// Appends that land mid-read wait for the next poll, so one read cannot run unbounded.
	tc := chunkCases[1]
	first := []byte(tc.render([]string{"a", "b", "c"}))
	grown := []byte(tc.render([]string{"a", "b", "c", "d", "e"}))
	blob := &chunkedBlob{content: first}
	blob.afterRead = func(n int, _ int64) {
		if n == 1 {
			blob.set(grown)
		}
	}
	cp := NewPollingCheckpoint()
	next := &flakyLogs{}
	r := chunkReceiver(tc, blob, cp, next, 8, 0)
	_, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: "b.json", Size: int64(len(first)), LastModified: chunkLM})
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b", "c"}, next.delivered())
	prog, _ := cp.ProgressFor("b.json")
	require.Equal(t, int64(len(first)), prog.Offset)
}

func TestPollingReceiver_processBlobIncremental_ChunkEndsExactlyAtBlobEnd(t *testing.T) {
	// With no total reported, a full last chunk is followed by a read past the end; its 416 ends
	// the read cleanly.
	tc := chunkCases[1]
	content := []byte("{\"k\":\"a\"}\n{\"k\":\"b\"}\n") // 20 bytes
	blob := &chunkedBlob{content: content, hideTotal: true}
	cp := NewPollingCheckpoint()
	next := &flakyLogs{}
	r := chunkReceiver(tc, blob, cp, next, 10, 0)
	_, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: "b.json", Size: 20, LastModified: chunkLM})
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, next.delivered())
	prog, _ := cp.ProgressFor("b.json")
	require.Equal(t, BlobProgress{Offset: 20, Fingerprint: blobconsume.Fingerprint(content, defaultFingerprintSize), LastModified: chunkLM}, prog)
	require.Equal(t, [][2]int64{{0, 10}, {10, 10}, {20, 10}}, blob.deltaReads(0))
}

func TestPollingReceiver_processBlobIncremental_MidBlobFailureResumes(t *testing.T) {
	tc := chunkCases[1]
	keys := keysOf(8)
	content := []byte(tc.render(keys))
	for name, fail := range map[string]struct {
		read error
		next map[int]bool
	}{
		"download error":   {read: errors.New("connection reset")},
		"downstream error": {next: map[int]bool{3: true}},
	} {
		t.Run(name, func(t *testing.T) {
			blob := &chunkedBlob{content: content}
			if fail.read != nil {
				blob.failRead = map[int]error{3: fail.read}
			}
			cp := NewPollingCheckpoint()
			next := &flakyLogs{failOn: fail.next}
			r := chunkReceiver(tc, blob, cp, next, 16, 0)
			info := &azureblob.BlobInfo{Name: "b.json", Size: int64(len(content)), LastModified: chunkLM}

			_, err := r.processBlobIncremental(context.Background(), info)
			require.Error(t, err)
			prog, _ := cp.ProgressFor("b.json")
			require.Greater(t, prog.Offset, int64(0), "earlier chunks stay committed")
			require.Less(t, prog.Offset, int64(len(content)))
			require.True(t, prog.ReadInProgress || prog.LastReadError != "", "the entry is marked for a retry")
			require.True(t, r.shouldParseBlob(info, chunkLM), "the unchanged blob is retried")

			_, err = r.processBlobIncremental(context.Background(), info)
			require.NoError(t, err)
			require.Equal(t, keys, next.delivered(), "every record delivered exactly once across the retry")
			prog, _ = cp.ProgressFor("b.json")
			require.Equal(t, int64(len(content)), prog.Offset)
			require.Empty(t, prog.LastReadError)
			require.False(t, prog.ReadInProgress)
		})
	}
}

func TestPollingReceiver_processBlobIncremental_FailureWithNoProgressSavesListing(t *testing.T) {
	// A resumed read that fails before delivering anything still saves the listing's mtime,
	// so age-out measures from the latest write and not the last successful read.
	tc := chunkCases[1]
	content := []byte(tc.render(keysOf(8)))
	resumeAt := int64(len(tc.render(keysOf(4))))
	for name, fail := range map[string]struct {
		identity error
		read     error
		next     map[int]bool
	}{
		"identity read error": {identity: errors.New("server busy")},
		"download error":      {read: errors.New("connection reset")},
		"downstream error":    {next: map[int]bool{1: true}},
	} {
		t.Run(name, func(t *testing.T) {
			blob := &chunkedBlob{content: content, failRead: map[int]error{}}
			if fail.identity != nil {
				blob.failRead[1] = fail.identity // read 1 is the identity check
			}
			if fail.read != nil {
				blob.failRead[2] = fail.read
			}
			cp := NewPollingCheckpoint()
			fp := blobconsume.Fingerprint(content[:resumeAt], defaultFingerprintSize) // what the earlier read saved
			cp.UpdateProgress("b.json", BlobProgress{Offset: resumeAt, Fingerprint: fp, LastModified: chunkLM})
			next := &flakyLogs{failOn: fail.next}
			r := chunkReceiver(tc, blob, cp, next, 1024, 0)
			listed := chunkLM.Add(time.Hour)

			_, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: "b.json", Size: int64(len(content)), LastModified: listed})
			require.Error(t, err)
			require.Empty(t, next.delivered())
			prog, _ := cp.ProgressFor("b.json")
			require.Equal(t, resumeAt, prog.Offset, "the resume point is unchanged")
			require.Equal(t, fp, prog.Fingerprint)
			require.Equal(t, listed, prog.LastModified, "age-out measures from the latest write")
			require.NotEmpty(t, prog.LastReadError, "the failed read is marked for a retry")
		})
	}
}

func TestPollingReceiver_processBlobIncremental_MidBlobReadOutcomes(t *testing.T) {
	tc := chunkCases[1]
	content := []byte(tc.render(keysOf(8)))
	afterFirstChunk := func(cp *PollingCheckPoint) BlobProgress {
		prog, _ := cp.ProgressFor("b.json")
		return prog
	}

	t.Run("blob deleted mid-read drops its entry", func(t *testing.T) {
		blob := &chunkedBlob{content: content, failRead: map[int]error{2: blobNotFoundErr()}}
		cp := NewPollingCheckpoint()
		r := chunkReceiver(tc, blob, cp, &flakyLogs{}, 16, 0)
		processed, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: "b.json", Size: int64(len(content)), LastModified: chunkLM})
		require.NoError(t, err)
		require.True(t, processed, "records from the first chunk were emitted")
		_, ok := cp.ProgressFor("b.json")
		require.False(t, ok, "the blob is gone, so nothing is left to finalize")
	})

	t.Run("permanent error mid-read quarantines and keeps the offset", func(t *testing.T) {
		perm := &azcore.ResponseError{StatusCode: 403, ErrorCode: "AuthorizationFailure"}
		blob := &chunkedBlob{content: content, failRead: map[int]error{2: perm}}
		cp := NewPollingCheckpoint()
		r := chunkReceiver(tc, blob, cp, &flakyLogs{}, 16, 0)
		_, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: "b.json", Size: int64(len(content)), LastModified: chunkLM})
		require.NoError(t, err)
		prog := afterFirstChunk(cp)
		require.True(t, prog.Quarantined)
		require.Greater(t, prog.Offset, int64(0))
	})
}

func TestPollingReceiver_processBlobIncremental_BlobShrinksMidRead(t *testing.T) {
	// A blob replaced or truncated between chunks must not splice the new bytes onto the old
	// prefix: the read stops, and the next poll re-reads the replacement from the start.
	oldKeys := keysOf(12)
	newKeys := []string{"n0xxxxxxxxx", "n1xxxxxxxxx", "n2xxxxxxxxx"}
	for _, tc := range chunkCases {
		for name, v := range map[string]struct {
			afterRead int
			newKeys   []string
		}{
			"replaced by a shorter blob":      {afterRead: 2, newKeys: newKeys},
			"truncated below the read offset": {afterRead: 3, newKeys: []string{"n"}},
		} {
			t.Run(tc.name+" "+name, func(t *testing.T) {
				old := []byte(tc.render(oldKeys))
				replacement := []byte(tc.render(v.newKeys))
				blob := &chunkedBlob{content: old}
				blob.afterRead = func(n int, _ int64) {
					if n == v.afterRead {
						blob.set(replacement)
					}
				}
				cp := NewPollingCheckpoint()
				next := &flakyLogs{}
				// 64 covers past the records-json envelope, so the identity check tells the blobs apart.
				r := chunkReceiver(tc, blob, cp, next, 8, 64)
				name := "b" + tc.ext

				_, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: name, Size: int64(len(old)), LastModified: chunkLM})
				require.NoError(t, err)
				first := next.delivered()
				for i, k := range first {
					require.Equal(t, oldKeys[i], k, "only records of the original blob are delivered")
				}
				require.Len(t, blob.deltaReads(64), v.afterRead+1, "the read stops at the chunk that saw the change")
				prog, _ := cp.ProgressFor(name)
				require.True(t, prog.ReadInProgress, "the mtime gate re-fires to re-check identity")
				require.Empty(t, prog.LastReadError)

				_, err = r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: name, Size: int64(len(replacement)), LastModified: chunkLM.Add(time.Minute)})
				require.NoError(t, err)
				require.Equal(t, v.newKeys, next.delivered()[len(first):], "the replacement is read from the start")
			})
		}
	}
}

func TestPollingReceiver_readChunks_OversizedRecordDelivered(t *testing.T) {
	// A record spanning hundreds of chunks is delivered once and whole between its neighbors.
	big := "big" + strings.Repeat("y", 4000)
	for _, tc := range chunkCases {
		t.Run(tc.name, func(t *testing.T) {
			keys := []string{"a", big, "c"}
			content := []byte(tc.render(keys))
			next := &flakyLogs{}
			r := chunkReceiver(tc, &chunkedBlob{content: content}, NewPollingCheckpoint(), next, 16, 0)
			parses := 0
			r.onChunkParse = func() { parses++ }
			cr := chunkRead{}
			require.NoError(t, r.readChunks(context.Background(), "b"+tc.ext, &cr, func([]byte) {}, func() {}))
			require.Equal(t, keys, next.delivered())
			require.Greater(t, len(content)/16, 200, "the record spans hundreds of chunks")
			require.Less(t, parses, 30, "a stalled record is re-parsed once per doubling, not every chunk")
		})
	}
}

func TestReparseDue(t *testing.T) {
	// readChunks' parse gate; OversizedRecordDelivered checks the real loop's parse count.
	require.True(t, reparseDue(false, 0, 16), "a buffer that last parsed cleanly is parsed every chunk")
	require.True(t, reparseDue(true, 100, 101), "the blob end always parses")
	require.False(t, reparseDue(false, 100, 199), "a stalled record waits until its bytes double")
	require.True(t, reparseDue(false, 100, 200), "a stalled record re-parses once its bytes double")
}

func TestPollingReceiver_quarantineBlob_ClearsReadInProgress(t *testing.T) {
	// A quarantined entry is ignored while unchanged, so a mid-read mark must not keep re-firing the mtime gate.
	cp := NewPollingCheckpoint()
	cp.UpdateProgress("b.json", BlobProgress{Offset: 5, LastModified: chunkLM, ReadInProgress: true})
	r := &pollingReceiver{
		logger: zap.NewNop(), checkpoint: cp, mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
		cfg: &Config{Container: "c", BlobFormat: BlobFormatJSON, EnableIncrementalRead: true},
	}
	r.quarantineBlob("b.json", chunkLM, func() {})
	prog, _ := cp.ProgressFor("b.json")
	require.True(t, prog.Quarantined)
	require.False(t, prog.ReadInProgress)
	require.False(t, r.shouldParseBlob(&azureblob.BlobInfo{Name: "b.json", LastModified: chunkLM}, chunkLM))
}
