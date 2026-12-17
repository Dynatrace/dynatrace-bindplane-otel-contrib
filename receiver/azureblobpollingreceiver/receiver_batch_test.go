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
	"sync/atomic"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/azureblob"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/blobconsume"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/azureblobpollingreceiver/internal/metadatatest"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// flakyLogs records every delivered batch and fails the calls whose 1-based index is in failOn.
// The mutex guards against a receiver path that delivers from another goroutine.
type flakyLogs struct {
	mu     sync.Mutex
	failOn map[int]bool
	calls  int
	bodies []string // the "k" body value of every delivered record, in order
}

func (f *flakyLogs) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }

func (f *flakyLogs) ConsumeLogs(_ context.Context, ld plog.Logs) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.failOn[f.calls] {
		return errors.New("sending queue is full")
	}
	lrs := ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
	for i := 0; i < lrs.Len(); i++ {
		body := lrs.At(i).Body()
		if body.Type() == pcommon.ValueTypeMap {
			v, _ := body.Map().Get("k")
			f.bodies = append(f.bodies, v.AsString())
			continue
		}
		f.bodies = append(f.bodies, body.AsString())
	}
	return nil
}

func (f *flakyLogs) delivered() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.bodies...)
}

// batchRecords is blobconsume's per-call record cap (README "Bounded downstream batches"); the
// record after the first batchRecords opens a second downstream call a test can fail.
const batchRecords = 8192

// keysThen returns batchRecords copies of first followed by rest, so the first call carries only first.
func keysThen(first string, rest ...string) []string {
	keys := make([]string, batchRecords, batchRecords+len(rest))
	for i := range keys {
		keys[i] = first
	}
	return append(keys, rest...)
}

// renderRecords renders one record per key (its "k" body) in format and returns the content
// offset just past each record.
func renderRecords(format BlobFormat, keys []string) (string, []int) {
	var sb strings.Builder
	ends := make([]int, 0, len(keys))
	if format == BlobFormatRecordsJSON {
		sb.WriteString(`{"records":[`)
	}
	for i, k := range keys {
		switch format {
		case BlobFormatRecordsJSON:
			if i > 0 {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, `{"k":%q}`, k)
		case BlobFormatJSON:
			fmt.Fprintf(&sb, "{\"k\":%q}\n", k)
		default:
			sb.WriteString(k + "\n")
		}
		ends = append(ends, sb.Len())
	}
	if format == BlobFormatRecordsJSON {
		sb.WriteString(`]}`)
	}
	return sb.String(), ends
}

// newBatchingConsumer returns format's production consumer over next.
func newBatchingConsumer(format BlobFormat, next consumer.Logs) blobconsume.BatchConsumer {
	switch format {
	case BlobFormatRecordsJSON:
		return blobconsume.NewRecordsJSONLogsConsumer(next, zap.NewNop())
	case BlobFormatJSON:
		return blobconsume.NewNDJSONLogsConsumer(next, zap.NewNop())
	default:
		return blobconsume.NewLineTextLogsConsumer(next)
	}
}

func TestPollingReceiver_processBlobIncremental_PartialSendAdvancesToSentBoundary(t *testing.T) {
	lm := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		format   BlobFormat
		perLine  bool
		blobName string
	}{
		{format: BlobFormatRecordsJSON, blobName: "b.json"},
		{format: BlobFormatJSON, blobName: "b.json"},
		{format: BlobFormatText, blobName: "b.log", perLine: true},
	} {
		t.Run(string(tc.format), func(t *testing.T) {
			keys := keysThen("a", "b", "c")
			rendered, ends := renderRecords(tc.format, keys)
			content := []byte(rendered)
			afterA := content[:ends[batchRecords-1]] // through the first batch
			afterAll := content[:ends[len(ends)-1]]  // through the last record
			mc := new(azureblob.MockBlobClient)
			mc.EXPECT().DownloadBlobRange(mock.Anything, "c", tc.blobName, mock.Anything, mock.Anything).
				RunAndReturn(func(_ context.Context, _, _ string, offset, count int64) ([]byte, int64, error) {
					return rangeOf(content, offset, count)
				})
			next := &flakyLogs{failOn: map[int]bool{2: true}} // the batch holding "b" fails once
			cp := NewPollingCheckpoint()
			r := &pollingReceiver{
				logger: zap.NewNop(),
				cfg: &Config{Container: "c", BlobFormat: tc.format, EnableIncrementalRead: true,
					EnablePerLineText: tc.perLine},
				azureClient: mc, checkpoint: cp,
				mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
			}
			r.withConsumer(newBatchingConsumer(tc.format, next))
			blob := &azureblob.BlobInfo{Name: tc.blobName, Size: int64(len(content)), LastModified: lm}

			// Poll 1: the "a" batch is delivered, the "b" batch fails downstream.
			_, err := r.processBlobIncremental(context.Background(), blob)
			require.ErrorIs(t, err, blobconsume.ErrDownstream)
			prog, ok := cp.ProgressFor(tc.blobName)
			require.True(t, ok, "the delivered prefix is recorded")
			require.Equal(t, int64(len(afterA)), prog.Offset, "offset stops after the last delivered record")
			require.Equal(t, blobconsume.Fingerprint(afterA, defaultFingerprintSize), prog.Fingerprint)
			require.NotEmpty(t, prog.LastReadError, "the failed read is marked so the mtime gate retries it")
			require.True(t, r.shouldParseBlob(blob, lm), "an unchanged blob is re-read after a partial send")

			// Poll 2: same mtime, downstream healthy again; only the unsent records go out.
			processed, err := r.processBlobIncremental(context.Background(), blob)
			require.NoError(t, err)
			require.True(t, processed)
			require.Equal(t, keys, next.delivered(), "every record is delivered exactly once")
			prog, _ = cp.ProgressFor(tc.blobName)
			require.Equal(t, int64(len(afterAll)), prog.Offset)
			require.Empty(t, prog.LastReadError, "a successful read clears the retry marker")
			require.False(t, r.shouldParseBlob(blob, lm), "the mtime gate skips the blob once it is fully read")
		})
	}
}

func TestPollingReceiver_processBlobIncremental_PartialSendFromResumedOffset(t *testing.T) {
	// A partial send of a continuation delta advances from the stored offset.
	lm := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	rendered, ends := renderRecords(BlobFormatRecordsJSON, append([]string{"a"}, keysThen("b", "c")...))
	content := []byte(strings.TrimSuffix(rendered, "]}")) // still being written
	start := int64(ends[0])
	fp := blobconsume.Fingerprint(content[:start], defaultFingerprintSize)
	mc := new(azureblob.MockBlobClient)
	mc.EXPECT().DownloadBlobRange(mock.Anything, "c", "b.json", mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _, _ string, offset, count int64) ([]byte, int64, error) {
			return rangeOf(content, offset, count)
		})
	cp := NewPollingCheckpoint()
	cp.UpdateProgress("b.json", BlobProgress{Offset: start, Fingerprint: fp, LastModified: lm})
	next := &flakyLogs{failOn: map[int]bool{2: true}}
	r := &pollingReceiver{
		logger:      zap.NewNop(),
		cfg:         &Config{Container: "c", BlobFormat: BlobFormatRecordsJSON, EnableIncrementalRead: true},
		azureClient: mc, checkpoint: cp,
		mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
	}
	r.withConsumer(newBatchingConsumer(BlobFormatRecordsJSON, next))

	_, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: "b.json", Size: int64(len(content)), LastModified: lm.Add(time.Minute)})
	require.ErrorIs(t, err, blobconsume.ErrDownstream)
	prog, _ := cp.ProgressFor("b.json")
	require.Equal(t, int64(ends[batchRecords]), prog.Offset, "offset stops after the last delivered \"b\"")
	require.Equal(t, blobconsume.Fingerprint(content[:prog.Offset], defaultFingerprintSize), prog.Fingerprint,
		"a short fingerprint grows over the delivered prefix only")
	require.Equal(t, keysThen("b"), next.delivered())
}

func TestPollingReceiver_processBlobIncremental_NothingSentKeepsResumePoint(t *testing.T) {
	// A failure on the first batch delivers nothing: a resumed blob keeps its offset and
	// fingerprint (no offset is invented) and takes the listing's mtime with a retry marker.
	lm := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	content := []byte(`{"records":[{"k":"a"},{"k":"b"}`)
	start := int64(len(`{"records":[{"k":"a"}`))
	stored := BlobProgress{Offset: start, Fingerprint: blobconsume.Fingerprint(content[:start], defaultFingerprintSize), LastModified: lm}
	mc := new(azureblob.MockBlobClient)
	mc.EXPECT().DownloadBlobRange(mock.Anything, "c", "b.json", mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _, _ string, offset, count int64) ([]byte, int64, error) {
			return rangeOf(content, offset, count)
		})
	cp := NewPollingCheckpoint()
	cp.UpdateProgress("b.json", stored)
	r := &pollingReceiver{
		logger:      zap.NewNop(),
		cfg:         &Config{Container: "c", BlobFormat: BlobFormatRecordsJSON, EnableIncrementalRead: true},
		azureClient: mc, checkpoint: cp,
		mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
	}
	r.withConsumer(blobconsume.NewRecordsJSONLogsConsumer(&flakyLogs{failOn: map[int]bool{1: true}}, zap.NewNop()))

	_, err := r.processBlobIncremental(context.Background(), &azureblob.BlobInfo{Name: "b.json", Size: int64(len(content)), LastModified: lm.Add(time.Minute)})
	require.ErrorIs(t, err, blobconsume.ErrDownstream)
	prog, _ := cp.ProgressFor("b.json")
	require.NotEmpty(t, prog.LastReadError)
	stored.LastModified, stored.LastReadError = lm.Add(time.Minute), prog.LastReadError
	require.Equal(t, stored, prog)
}

func TestPollingReceiver_flushSealedBlob_PartialSendAdvancesToSentBoundary(t *testing.T) {
	const header = `{"records":[`
	for _, tc := range []struct {
		format  BlobFormat
		perLine bool
	}{
		{format: BlobFormatRecordsJSON},
		{format: BlobFormatJSON},
		{format: BlobFormatText, perLine: true},
	} {
		t.Run(string(tc.format), func(t *testing.T) {
			rendered, ends := renderRecords(tc.format, keysThen("a", "b"))
			tail, afterA := rendered, ends[batchRecords-1]
			switch tc.format {
			case BlobFormatRecordsJSON: // a continuation tail: no header, leading comma
				tail, afterA = ","+rendered[len(header):], afterA+1-len(header)
			case BlobFormatText: // an unterminated last line
				tail = strings.TrimSuffix(rendered, "\n")
			}
			mc := new(azureblob.MockBlobClient)
			mc.EXPECT().DownloadBlobRange(mock.Anything, "c", "b.json", int64(10), int64(defaultReadChunkSize)).Return([]byte(tail), -1, nil)
			next := &flakyLogs{failOn: map[int]bool{2: true}}
			r := &pollingReceiver{
				logger: zap.NewNop(),
				cfg: &Config{Container: "c", BlobFormat: tc.format, EnableIncrementalRead: true,
					EnablePerLineText: tc.perLine, AssumeAppendOnly: true},
				azureClient: mc,
				mut:         &sync.Mutex{}, wg: &sync.WaitGroup{},
			}
			r.withConsumer(newBatchingConsumer(tc.format, next))
			offset, _, err := r.flushSealedBlob(context.Background(), "b.json", BlobProgress{Offset: 10, Fingerprint: []byte("fp")})
			require.ErrorIs(t, err, blobconsume.ErrDownstream)
			require.Equal(t, int64(10+afterA), offset, "a retried flush resumes after the delivered batch")
			require.Equal(t, keysThen("a"), next.delivered())
		})
	}
}

func TestPollingReceiver_partialSendRecordsDeliveredCounts(t *testing.T) {
	// The delivered prefix of a partial send is never re-read, so its counts are recorded now;
	// with the retry's counts the totals equal the records, with no double count.
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })
	lm := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	keys := keysThen("a", "c")
	rendered, _ := renderRecords(BlobFormatJSON, keys)
	content := []byte("not json\n" + rendered)
	mc := new(azureblob.MockBlobClient)
	mc.EXPECT().DownloadBlobRange(mock.Anything, "c", "b.json", mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _, _ string, offset, count int64) ([]byte, int64, error) {
			return rangeOf(content, offset, count)
		})
	next := &flakyLogs{failOn: map[int]bool{2: true}} // the "a" batch is delivered; "c" fails once
	r := &pollingReceiver{
		logger:      zap.NewNop(),
		cfg:         &Config{Container: "c", BlobFormat: BlobFormatJSON, EnableIncrementalRead: true},
		azureClient: mc, checkpoint: NewPollingCheckpoint(),
		mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
	}
	r.withConsumer(newBatchingConsumer(BlobFormatJSON, next))
	require.NoError(t, r.initTelemetry(tt.NewTelemetrySettings()))
	blob := &azureblob.BlobInfo{Name: "b.json", Size: int64(len(content)), LastModified: lm}

	_, err := r.processBlobIncremental(context.Background(), blob)
	require.Error(t, err)
	jsonAttr := attribute.NewSet(attribute.String("blob_format", "json"))
	metadatatest.AssertEqualAzureblobpollingRecordsConsumed(t, tt,
		[]metricdata.DataPoint[int64]{{Value: batchRecords + 1, Attributes: jsonAttr}}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualAzureblobpollingRecordsEmitted(t, tt,
		[]metricdata.DataPoint[int64]{{Value: batchRecords, Attributes: jsonAttr}}, metricdatatest.IgnoreTimestamp())

	_, err = r.processBlobIncremental(context.Background(), blob)
	require.NoError(t, err)
	metadatatest.AssertEqualAzureblobpollingRecordsConsumed(t, tt,
		[]metricdata.DataPoint[int64]{{Value: batchRecords + 2, Attributes: jsonAttr}}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualAzureblobpollingRecordsEmitted(t, tt,
		[]metricdata.DataPoint[int64]{{Value: batchRecords + 1, Attributes: jsonAttr}}, metricdatatest.IgnoreTimestamp())
	require.Equal(t, keys, next.delivered())
}

func TestNewLogsReceiver_IncrementalConsumersBatch(t *testing.T) {
	// The incremental and whole-tracked paths send through batcher, so every incremental format's consumer
	// batches; otlp and whole-blob text don't.
	for _, format := range []BlobFormat{"", BlobFormatOTLP, BlobFormatJSON, BlobFormatText, BlobFormatRecordsJSON} {
		for _, perLine := range []bool{false, true} {
			cfg := &Config{
				ConnectionString: "DefaultEndpointsProtocol=https;AccountName=test;AccountKey=dGVzdA==;EndpointSuffix=core.windows.net",
				Container:        "c", PollInterval: time.Minute, BatchSize: 100, PageSize: 1000,
				BlobFormat: format, EnableIncrementalRead: true, EnablePerLineText: perLine,
			}
			r, err := newLogsReceiver(component.MustNewID("azureblobpolling"), zap.NewNop(), cfg, consumertest.NewNop())
			require.NoError(t, err)
			if r.isIncrementalFormat() {
				require.NotNil(t, r.batcher(), "format %q per-line %v", format, perLine)
				continue
			}
			require.Nil(t, r.batcher(), "format %q per-line %v", format, perLine)
			// A path that batches errors rather than panics on a format that doesn't.
			require.NotPanics(t, func() {
				_, err = r.consumeBatches(context.Background(), []byte("{}"), 0)
			})
			require.ErrorContains(t, err, "does not batch")
		}
	}
}

func TestPollingReceiver_finalizeAgedBlobs_ClearsPartialSendMarker(t *testing.T) {
	// A partial send's LastReadError must not survive finalize, or the mtime gate re-fires on
	// the sealed or re-tracked entry every poll and its re-save drops Sealed and FinalizeFailures.
	lm := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	stored := BlobProgress{Offset: 10, Fingerprint: []byte("fp"), LastModified: lm, LastReadError: "partial send"}
	tail, _ := renderRecords(BlobFormatJSON, keysThen("a", "b"))
	for name, failOn := range map[string]map[int]bool{"sealed": nil, "re-tracked": {2: true}} {
		t.Run(name, func(t *testing.T) {
			mc := new(azureblob.MockBlobClient)
			mc.EXPECT().DownloadBlobRange(mock.Anything, "c", "b.json", int64(10), int64(defaultReadChunkSize)).
				Return([]byte(tail), -1, nil)
			cp := NewPollingCheckpoint()
			r := &pollingReceiver{
				logger: zap.NewNop(),
				cfg: &Config{Container: "c", BlobFormat: BlobFormatJSON, EnableIncrementalRead: true,
					AssumeAppendOnly: true},
				azureClient: mc, checkpoint: cp,
				mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
			}
			r.withConsumer(newBatchingConsumer(BlobFormatJSON, &flakyLogs{failOn: failOn}))
			r.finalizeAgedBlobs(context.Background(), map[string]BlobProgress{"b.json": stored})
			prog, ok := cp.ProgressFor("b.json")
			require.True(t, ok)
			require.Empty(t, prog.LastReadError)
			require.False(t, r.shouldParseBlob(&azureblob.BlobInfo{Name: "b.json", LastModified: lm}, lm),
				"the mtime gate does not re-fire on the finalized entry")
		})
	}
}

func TestPollingReceiver_processBlobWholeTracked_PartialSendResumesUnchangedBlob(t *testing.T) {
	// A whole (gzip) read whose second batch fails resumes after the delivered batch only when the
	// blob's ETag proves it unchanged; size and mtime alone cannot, and a missing ETag re-sends all.
	lm := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	keys := keysThen("a", "b")
	for _, format := range []BlobFormat{BlobFormatRecordsJSON, BlobFormatJSON, BlobFormatText} {
		rendered, _ := renderRecords(format, keys)
		gz := gzipBytes(t, []byte(rendered))
		for name, tc := range map[string]struct {
			firstETag, retryETag string
			resumes              bool
		}{
			"unchanged etag":                      {"e1", "e1", true},
			"new etag at the same size and mtime": {"e1", "e2", false},
			"no etag":                             {"", "", false},
			"etag only on the retry":              {"", "e1", false},
		} {
			t.Run(string(format)+"/"+name, func(t *testing.T) {
				mc := new(azureblob.MockBlobClient)
				mc.EXPECT().DownloadBlobStream(mock.Anything, "c", "b.gz", mock.Anything).Return(gz, nil)
				next := &flakyLogs{failOn: map[int]bool{2: true}}
				cons := newBatchingConsumer(format, next)
				cp := NewPollingCheckpoint()
				r := &pollingReceiver{
					logger: zap.NewNop(),
					cfg: &Config{Container: "c", BlobFormat: format, EnableIncrementalRead: true,
						EnablePerLineText: true},
					azureClient: mc, checkpoint: cp,
					mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
				}
				r.withConsumer(cons)
				first := &azureblob.BlobInfo{Name: "b.gz", Size: int64(len(gz)), LastModified: lm, ETag: tc.firstETag}
				_, err := r.processBlobWholeTracked(context.Background(), first)
				require.ErrorIs(t, err, blobconsume.ErrDownstream)
				retry := *first
				retry.ETag = tc.retryETag
				require.True(t, r.shouldParseBlob(&retry, lm), "the partial read is retried")

				processed, err := r.processBlobWholeTracked(context.Background(), &retry)
				require.NoError(t, err)
				require.True(t, processed)
				want := keys
				if !tc.resumes {
					want = append(keysThen("a"), keys...) // an unproven blob may hold different records, so all are re-sent
				}
				require.Equal(t, len(want), len(next.delivered()), "records delivered across both reads")
				require.Equal(t, want, next.delivered())
				prog, _ := cp.ProgressFor("b.gz")
				require.Equal(t, BlobProgress{Offset: retry.Size, LastModified: retry.LastModified}, prog,
					"a complete read clears the partial-send marker")
			})
		}
	}
}

func TestPollingReceiver_processBlobWholeTracked_RewrittenBlobPartialSendResumes(t *testing.T) {
	// A blob read whole before, then rewritten and sent only in part, resumes after the delivered batch
	// while its ETag is unchanged. The failure starts a fresh entry for the rewrite, retried each poll.
	oldLM := time.Date(2026, 12, 1, 13, 0, 0, 0, time.UTC)
	lm := oldLM.Add(time.Hour)
	keys := keysThen("a", "b")
	rendered, _ := renderRecords(BlobFormatJSON, keys)
	gz := gzipBytes(t, []byte(rendered))
	mc := new(azureblob.MockBlobClient)
	mc.EXPECT().DownloadBlobStream(mock.Anything, "c", "b.gz", mock.Anything).Return(gz, nil)
	next := &flakyLogs{failOn: map[int]bool{2: true}}
	cp := NewPollingCheckpoint()
	prior := BlobProgress{Offset: 100, LastModified: oldLM}
	cp.UpdateProgress("b.gz", prior)
	r := &pollingReceiver{
		logger:      zap.NewNop(),
		cfg:         &Config{Container: "c", BlobFormat: BlobFormatJSON, EnableIncrementalRead: true},
		azureClient: mc, checkpoint: cp,
		mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
	}
	r.withConsumer(newBatchingConsumer(BlobFormatJSON, next))
	blob := &azureblob.BlobInfo{Name: "b.gz", Size: int64(len(gz)), LastModified: lm, ETag: "e1"}
	_, err := r.processBlobWholeTracked(context.Background(), blob)
	require.ErrorIs(t, err, blobconsume.ErrDownstream)
	prog, _ := cp.ProgressFor("b.gz")
	require.Zero(t, prog.Offset, "the earlier read's offset says nothing about the rewrite")
	require.Equal(t, lm, prog.LastModified, "it ages from the undelivered rewrite")
	require.NotEmpty(t, prog.LastReadError)
	require.Equal(t, "e1", prog.WholeETag)
	require.True(t, r.shouldParseBlob(blob, lm), "the failed read is retried")

	_, err = r.processBlobWholeTracked(context.Background(), blob)
	require.NoError(t, err)
	require.Equal(t, keys, next.delivered(), "the delivered batch is not re-sent")
	prog, _ = cp.ProgressFor("b.gz")
	require.Equal(t, BlobProgress{Offset: blob.Size, LastModified: lm}, prog)
}

func TestPollingReceiver_processBlobWholeTracked_RewrittenBlobUnresumableClearsMarker(t *testing.T) {
	// A failed read that delivered nothing (or has no ETag) leaves no resume point on the earlier entry.
	oldLM := time.Date(2026, 12, 1, 13, 0, 0, 0, time.UTC)
	mc := new(azureblob.MockBlobClient)
	mc.EXPECT().DownloadBlobStream(mock.Anything, "c", "b.gz", mock.Anything).Return(nil, errors.New("boom"))
	cp := NewPollingCheckpoint()
	cp.UpdateProgress("b.gz", BlobProgress{Offset: 100, LastModified: oldLM, WholeSent: 7, WholeETag: "e0"})
	r := &pollingReceiver{
		logger:      zap.NewNop(),
		cfg:         &Config{Container: "c", BlobFormat: BlobFormatJSON, EnableIncrementalRead: true},
		azureClient: mc, checkpoint: cp, consumer: newBatchingConsumer(BlobFormatJSON, consumertest.NewNop()),
		mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
	}
	blob := &azureblob.BlobInfo{Name: "b.gz", Size: 10, LastModified: oldLM.Add(time.Hour), ETag: "e1"}
	_, err := r.processBlobWholeTracked(context.Background(), blob)
	require.ErrorIs(t, err, errBlobDownloadTransient)
	prog, _ := cp.ProgressFor("b.gz")
	require.Equal(t, BlobProgress{LastModified: blob.LastModified, LastReadError: "blob download failed: boom"}, prog,
		"a stale resume point for another ETag is dropped")
}

func TestPollingReceiver_processBlobWholeTracked_RewriteAfterListingIsNotResumed(t *testing.T) {
	// A blob rewritten between the listing and the read must not have its new content resumed after the
	// old content's delivered batch: the read is conditional on the listed ETag, fails, and the next poll
	// reads the new content in full under its new ETag.
	lm := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	oldKeys, newKeys := keysThen("a", "b"), keysThen("x", "y")
	oldRendered, _ := renderRecords(BlobFormatJSON, oldKeys)
	newRendered, _ := renderRecords(BlobFormatJSON, newKeys)
	var mu sync.Mutex
	content, etag := gzipBytes(t, []byte(oldRendered)), "e1"
	mc := new(azureblob.MockBlobClient)
	mc.EXPECT().DownloadBlobStream(mock.Anything, "c", "b.gz", mock.Anything).
		RunAndReturn(func(_ context.Context, _, _, ifMatch string) ([]byte, error) {
			mu.Lock()
			defer mu.Unlock()
			if ifMatch != "" && ifMatch != etag {
				return nil, fmt.Errorf("download stream: %w", azureblob.ErrBlobChanged)
			}
			return content, nil
		})
	next := &flakyLogs{failOn: map[int]bool{2: true}}
	cp := NewPollingCheckpoint()
	now := lm.Add(48 * time.Hour)
	r := &pollingReceiver{
		logger:      zap.NewNop(),
		cfg:         &Config{Container: "c", BlobFormat: BlobFormatJSON, EnableIncrementalRead: true},
		azureClient: mc, checkpoint: cp,
		mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
		nowFn: func() time.Time { return now },
	}
	r.withConsumer(newBatchingConsumer(BlobFormatJSON, next))
	listed := &azureblob.BlobInfo{Name: "b.gz", Size: int64(len(content)), LastModified: lm, ETag: "e1"}
	_, err := r.processBlobWholeTracked(context.Background(), listed)
	require.ErrorIs(t, err, blobconsume.ErrDownstream)
	require.Equal(t, keysThen("a"), next.delivered())

	mu.Lock()
	content, etag = gzipBytes(t, []byte(newRendered)), "e2"
	mu.Unlock()
	stale := &azureblob.BlobInfo{Name: "b.gz", Size: int64(len(content)), LastModified: lm.Add(time.Hour), ETag: "e1"}
	_, err = r.processBlobWholeTracked(context.Background(), stale) // still the old ETag
	require.ErrorIs(t, err, azureblob.ErrBlobChanged)
	require.Equal(t, keysThen("a"), next.delivered(), "nothing of the new content is sent under the old identity")
	prog, _ := cp.ProgressFor("b.gz")
	require.Equal(t, now, prog.LastModified, "dated now, since the rewrite is newer than the listing")
	require.Zero(t, prog.WholeSent, "the new content has nothing to resume from")
	require.NotEmpty(t, prog.LastReadError)
	aged, _ := cp.AgedOutProgress(lm.Add(24*time.Hour), time.Time{}, time.Time{})
	require.Empty(t, aged, "the stale listed mtime can't age it out before the next poll")
	require.True(t, r.shouldParseBlob(listed, lm), "the next poll re-reads it")

	relisted := &azureblob.BlobInfo{Name: "b.gz", Size: int64(len(content)), LastModified: lm, ETag: "e2"}
	processed, err := r.processBlobWholeTracked(context.Background(), relisted)
	require.NoError(t, err)
	require.True(t, processed)
	require.Equal(t, append(keysThen("a"), newKeys...), next.delivered(), "the rewrite is delivered in full")
}

func TestPollingReceiver_processBlob_LegacyPartialSendCountsDelivered(t *testing.T) {
	// With enable_incremental_read off there is no per-blob progress, so a retry re-sends the delivered
	// batch; every send is counted, so consumed and emitted open no false gap.
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })
	keys := keysThen("a", "c")
	rendered, _ := renderRecords(BlobFormatJSON, keys)
	mc := new(azureblob.MockBlobClient)
	mc.EXPECT().DownloadBlobStream(mock.Anything, "c", "b.json", mock.Anything).Return([]byte(rendered), nil)
	next := &flakyLogs{failOn: map[int]bool{2: true}}
	r := &pollingReceiver{
		logger:      zap.NewNop(),
		cfg:         &Config{Container: "c", BlobFormat: BlobFormatJSON},
		azureClient: mc, checkpoint: NewPollingCheckpoint(),
		mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
	}
	r.withConsumer(newBatchingConsumer(BlobFormatJSON, next))
	require.NoError(t, r.initTelemetry(tt.NewTelemetrySettings()))
	blob := &azureblob.BlobInfo{Name: "b.json", Size: int64(len(rendered))}
	jsonAttr := attribute.NewSet(attribute.String("blob_format", "json"))

	_, err := r.processBlob(context.Background(), blob)
	require.ErrorIs(t, err, blobconsume.ErrDownstream)
	metadatatest.AssertEqualAzureblobpollingRecordsConsumed(t, tt,
		[]metricdata.DataPoint[int64]{{Value: batchRecords, Attributes: jsonAttr}}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualAzureblobpollingRecordsEmitted(t, tt,
		[]metricdata.DataPoint[int64]{{Value: batchRecords, Attributes: jsonAttr}}, metricdatatest.IgnoreTimestamp())

	emitted, err := r.processBlob(context.Background(), blob)
	require.NoError(t, err)
	require.Equal(t, len(keys), emitted)
	require.Equal(t, append(keysThen("a"), keys...), next.delivered(), "the retry re-sends the delivered batch")
	metadatatest.AssertEqualAzureblobpollingRecordsConsumed(t, tt,
		[]metricdata.DataPoint[int64]{{Value: 2*batchRecords + 1, Attributes: jsonAttr}}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualAzureblobpollingRecordsEmitted(t, tt,
		[]metricdata.DataPoint[int64]{{Value: 2*batchRecords + 1, Attributes: jsonAttr}}, metricdatatest.IgnoreTimestamp())
}

func TestPollingReceiver_wholeReadIsConditionalOnlyWhenResuming(t *testing.T) {
	// If-Match only guards a resume: a fresh read takes the blob's current content, so a rewrite
	// between listing and reading can't fail it every poll.
	gz := gzipBytes(t, []byte("{\"a\":1}\n"))
	for name, tc := range map[string]struct {
		prior BlobProgress
		etag  string
	}{
		"fresh":         {etag: ""},
		"resumable":     {prior: BlobProgress{Offset: 100, WholeSent: 1, WholeETag: "e1"}, etag: "e1"},
		"other content": {prior: BlobProgress{Offset: 100, WholeSent: 1, WholeETag: "e0"}, etag: ""},
	} {
		t.Run(name, func(t *testing.T) {
			lm := time.Date(2026, 12, 1, 13, 0, 0, 0, time.UTC)
			cp := NewPollingCheckpoint()
			if tc.prior.Offset > 0 {
				tc.prior.LastModified = lm
				cp.UpdateProgress("b.gz", tc.prior)
			}
			mc := new(azureblob.MockBlobClient)
			mc.EXPECT().DownloadBlobStream(mock.Anything, "c", "b.gz", tc.etag).Return(gz, nil).Once()
			r := &pollingReceiver{
				logger:      zap.NewNop(),
				cfg:         &Config{Container: "c", BlobFormat: BlobFormatJSON, EnableIncrementalRead: true},
				azureClient: mc, checkpoint: cp,
				mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
			}
			r.withConsumer(newBatchingConsumer(BlobFormatJSON, consumertest.NewNop()))
			_, err := r.processBlobWholeTracked(context.Background(), &azureblob.BlobInfo{Name: "b.gz", Size: int64(len(gz)), LastModified: lm.Add(time.Hour), ETag: "e1"})
			require.NoError(t, err)
			mc.AssertExpectations(t)
		})
	}
}

// withConsumer sets c as r's consumer, as newLogsReceiver does for a batching format.
func (r *pollingReceiver) withConsumer(c blobconsume.BatchConsumer) *pollingReceiver {
	r.consumer = c
	return r
}

func TestPollingReceiver_processBlobGoRoutine_BlobChangedLogsWarn(t *testing.T) {
	// A blob rewritten after listing is re-read next poll, so it is a warning, not an error.
	mc := new(azureblob.MockBlobClient)
	mc.EXPECT().DownloadBlobStream(mock.Anything, "c", "b.gz", "e1").
		Return(nil, fmt.Errorf("download stream: %w", azureblob.ErrBlobChanged))
	core, logs := observer.New(zap.WarnLevel)
	cp := NewPollingCheckpoint() // resumable entries, so the reads are conditional on the ETag
	cp.UpdateProgress("b.gz", BlobProgress{Offset: 100, LastModified: time.Now(), WholeSent: 1, WholeETag: "e1"})
	cp.UpdateProgress("c.gz", BlobProgress{Offset: 100, LastModified: time.Now(), WholeSent: 1, WholeETag: "e1"})
	r := &pollingReceiver{
		logger:      zap.New(core),
		cfg:         &Config{Container: "c", BlobFormat: BlobFormatJSON, EnableIncrementalRead: true},
		azureClient: mc, checkpoint: cp,
		mut: &sync.Mutex{}, wg: &sync.WaitGroup{},
	}
	r.withConsumer(newBatchingConsumer(BlobFormatJSON, consumertest.NewNop()))
	blob := &azureblob.BlobInfo{Name: "b.gz", Size: 10, LastModified: time.Now(), ETag: "e1"}
	var count atomic.Int64
	r.wg.Add(1)
	r.processBlobGoRoutine(context.Background(), blob, &blob.LastModified, &count)
	require.Equal(t, 1, logs.Len())
	require.Equal(t, zap.WarnLevel, logs.All()[0].Level)

	// A shutdown cancellation is not logged at all.
	mc.EXPECT().DownloadBlobStream(mock.Anything, "c", "c.gz", "e1").Return(nil, context.Canceled)
	r.wg.Add(1)
	cancelled := &azureblob.BlobInfo{Name: "c.gz", Size: 10, LastModified: blob.LastModified, ETag: "e1"}
	r.processBlobGoRoutine(context.Background(), cancelled, &cancelled.LastModified, &count)
	require.Equal(t, 1, logs.Len())
}
