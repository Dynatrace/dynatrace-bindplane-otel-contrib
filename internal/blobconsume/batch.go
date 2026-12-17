// Copyright Dynatrace LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package blobconsume //import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/blobconsume"

import (
	"bytes"
	"context"
	"fmt"

	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/plog"
)

// batchLimits caps each downstream ConsumeLogs call at maxRecords records and maxBytes input bytes;
// a single record larger than maxBytes is sent alone.
type batchLimits struct {
	maxRecords int
	maxBytes   int
}

// defaultBatchLimits: 8192 matches the batch processor's send_batch_size; 4 MiB of source bytes stays
// far below the persistent queue's 4 GB per-item limit.
func defaultBatchLimits() batchLimits {
	return batchLimits{maxRecords: 8192, maxBytes: 4 << 20}
}

// BatchResult describes the delivered prefix of the input: on error it covers only the batches
// sent before the failure, so a caller can resume at Sent without loss or re-sending.
type BatchResult struct {
	// Consumed is the records parsed in the prefix, sent or dropped as malformed.
	Consumed int
	// Emitted is the records sent downstream.
	Emitted int
	// Sent is the input byte length of the prefix; len(input) when everything was handled.
	Sent int
}

// BatchConsumer is a Consumer that sends its input downstream in bounded batches.
type BatchConsumer interface {
	Consumer
	// ConsumeBatchesFrom is ConsumeCounted reporting the delivered prefix, even on error, and resuming
	// after an earlier call's (its Sent): records ending at or before from are neither sent nor counted again.
	ConsumeBatchesFrom(ctx context.Context, content []byte, from int) (BatchResult, error)
}

// consumeWhole is c's ConsumeBatchesFrom from the start, reporting only the record counts.
func consumeWhole(ctx context.Context, c BatchConsumer, content []byte) (int, int, error) {
	res, err := c.ConsumeBatchesFrom(ctx, content, 0)
	return res.Consumed, res.Emitted, err
}

// logBatcher accumulates log records into capped batches and tracks the delivered input prefix.
// It is used by one goroutine per ConsumeBatchesFrom call.
type logBatcher struct {
	next   consumer.Logs
	limits batchLimits
	label  string

	logs    plog.Logs
	records plog.LogRecordSlice
	bytes   int

	pendingConsumed int // records handled since the last delivery
	pendingEnd      int // input offset just past the last handled record
	res             BatchResult
}

// newLogBatcher starts the delivered prefix at from, the end of an earlier call's delivered records.
func newLogBatcher(next consumer.Logs, limits batchLimits, label string, from int) *logBatcher {
	b := &logBatcher{next: next, limits: limits, label: label, pendingEnd: from, res: BatchResult{Sent: from}}
	b.reset()
	return b
}

func (b *logBatcher) reset() {
	b.logs = plog.NewLogs()
	b.records = b.logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	b.bytes = 0
}

// add appends a record of size input bytes ending at input offset end, sending the current
// batch first when the record would push it past a cap.
func (b *logBatcher) add(ctx context.Context, size, end int) (plog.LogRecord, error) {
	if n := b.records.Len(); n > 0 && (n >= b.limits.maxRecords || b.bytes+size > b.limits.maxBytes) {
		if err := b.flush(ctx); err != nil {
			return plog.LogRecord{}, err
		}
	}
	b.bytes += size
	b.pendingConsumed++
	b.pendingEnd = end
	return b.records.AppendEmpty(), nil
}

// skip records a malformed record ending at end: consumed, never emitted.
func (b *logBatcher) skip(end int) {
	b.pendingConsumed++
	b.pendingEnd = end
}

// flush sends the pending batch (if any) and, on success, extends the delivered prefix over it.
func (b *logBatcher) flush(ctx context.Context) error {
	if n := b.records.Len(); n > 0 {
		if err := b.next.ConsumeLogs(ctx, b.logs); err != nil {
			return fmt.Errorf("%s consume: %w: %w", b.label, ErrDownstream, err)
		}
		b.res.Emitted += n
		b.reset()
	}
	b.res.Consumed += b.pendingConsumed
	b.res.Sent = b.pendingEnd
	b.pendingConsumed = 0
	return nil
}

// finish sends the last batch; on success the whole input of length total is delivered.
func (b *logBatcher) finish(ctx context.Context, total int) (BatchResult, error) {
	if err := b.flush(ctx); err != nil {
		return b.res, err
	}
	b.res.Sent = total
	return b.res, nil
}

// ReframedToDeltaOffset converts sent, a byte offset into reframed, to an offset into the delta reframed was
// built from. SplitRecordsJSONDelta copies the delta's record bytes verbatim into reframed, then appends a
// 2-byte "]}" footer; consumed is how much of the delta those records cover. Sending nothing maps to 0, and
// sending everything maps to consumed.
func ReframedToDeltaOffset(reframed []byte, consumed, sent int) int {
	if sent <= 0 {
		return 0
	}
	unsent := len(reframed) - len(recordsFooter) - sent
	if unsent <= 0 {
		return consumed
	}
	return consumed - unsent
}

// forEachLine calls fn for each "\n"-separated line of content (without its newline) with its
// index and the content offset just past it, stopping at fn's first error.
func forEachLine(content []byte, fn func(i int, line []byte, end int) error) error {
	start := 0
	for i := 0; start < len(content); i++ {
		end := len(content)
		lineEnd := end
		if idx := bytes.IndexByte(content[start:], '\n'); idx >= 0 {
			lineEnd = start + idx
			end = lineEnd + 1
		}
		if err := fn(i, content[start:lineEnd], end); err != nil {
			return err
		}
		start = end
	}
	return nil
}
