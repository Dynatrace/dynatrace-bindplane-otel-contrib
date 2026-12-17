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
	"time"

	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// LineTextLogsConsumer consumes raw text content and creates one log record per
// non-empty line, with the line's text as the record body. It is the per-line
// counterpart to RawTextLogsConsumer (which emits the whole content as a single
// record) and mirrors NDJSON's line splitting without the JSON parsing.
type LineTextLogsConsumer struct {
	nextConsumer consumer.Logs
	limits       batchLimits
}

// NewLineTextLogsConsumer creates a new line-oriented text logs consumer.
func NewLineTextLogsConsumer(nextConsumer consumer.Logs) *LineTextLogsConsumer {
	return &LineTextLogsConsumer{
		nextConsumer: nextConsumer,
		limits:       defaultBatchLimits(),
	}
}

// Consume implements Consumer; it discards ConsumeCounted's record counts.
func (r *LineTextLogsConsumer) Consume(ctx context.Context, entityContent []byte) error {
	_, _, err := consumeWhole(ctx, r, entityContent)
	return err
}

// ConsumeCounted is ConsumeBatchesFrom from the start, reporting only the record counts.
func (r *LineTextLogsConsumer) ConsumeCounted(ctx context.Context, entityContent []byte) (int, int, error) {
	return consumeWhole(ctx, r, entityContent)
}

// ConsumeBatchesFrom implements BatchConsumer: it splits entityContent on newlines and emits one log record
// per non-empty line in capped batches. Empty or whitespace-only lines are skipped and are not records.
func (r *LineTextLogsConsumer) ConsumeBatchesFrom(ctx context.Context, entityContent []byte, from int) (BatchResult, error) {
	b := newLogBatcher(r.nextConsumer, r.limits, "line text", from)
	now := pcommon.NewTimestampFromTime(time.Now())

	// Every non-empty line becomes a record, so there is no malformed-drop on this path.
	err := forEachLine(entityContent, func(_ int, line []byte, end int) error {
		line = bytes.TrimSuffix(line, []byte("\r"))         // drop the CR of a CRLF line ending
		if end <= from || len(bytes.TrimSpace(line)) == 0 { // delivered by an earlier call, or blank
			return nil
		}
		lr, err := b.add(ctx, len(line), end)
		if err != nil {
			return err
		}
		lr.SetObservedTimestamp(now)
		lr.Body().SetStr(string(line))
		return nil
	})
	if err != nil {
		return b.res, err
	}
	return b.finish(ctx, len(entityContent))
}
