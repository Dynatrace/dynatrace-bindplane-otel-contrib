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
	"encoding/json"
	"time"

	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.uber.org/zap"
)

// NDJSONLogsConsumer consumes newline-delimited JSON content and converts each line into a log
// record, sent in capped batches.
type NDJSONLogsConsumer struct {
	nextConsumer consumer.Logs
	logger       *zap.Logger
	limits       batchLimits
}

// NewNDJSONLogsConsumer creates a new NDJSON logs consumer
func NewNDJSONLogsConsumer(nextConsumer consumer.Logs, logger *zap.Logger) *NDJSONLogsConsumer {
	return &NDJSONLogsConsumer{
		nextConsumer: nextConsumer,
		logger:       logger,
		limits:       defaultBatchLimits(),
	}
}

// Consume implements Consumer; it discards ConsumeCounted's record counts.
func (n *NDJSONLogsConsumer) Consume(ctx context.Context, entityContent []byte) error {
	_, _, err := consumeWhole(ctx, n, entityContent)
	return err
}

// ConsumeCounted is ConsumeBatchesFrom from the start, reporting only the record counts.
func (n *NDJSONLogsConsumer) ConsumeCounted(ctx context.Context, entityContent []byte) (int, int, error) {
	return consumeWhole(ctx, n, entityContent)
}

// ConsumeBatchesFrom implements BatchConsumer: it parses each non-empty line of entityContent as JSON and
// sends the resulting log records in capped batches. Malformed lines are skipped and counted as consumed.
func (n *NDJSONLogsConsumer) ConsumeBatchesFrom(ctx context.Context, entityContent []byte, from int) (BatchResult, error) {
	b := newLogBatcher(n.nextConsumer, n.limits, "ndjson", from)
	now := pcommon.NewTimestampFromTime(time.Now())
	skipped := 0

	err := forEachLine(entityContent, func(i int, line []byte, end int) error {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || end <= from { // blank, or delivered by an earlier call
			return nil
		}

		var parsed map[string]any
		if err := json.Unmarshal(line, &parsed); err != nil {
			// line_number counts from the start of entityContent: on a chunked or incremental read
			// that is the read offset, not the blob start.
			n.logger.Warn("Skipping malformed JSON line",
				zap.Int("line_number", i+1),
				zap.Error(err))
			skipped++
			b.skip(end)
			return nil
		}

		record, err := b.add(ctx, len(line), end)
		if err != nil {
			return err
		}
		record.SetObservedTimestamp(now)
		_ = record.Body().SetEmptyMap().FromRaw(parsed) // json.Unmarshal yields only types FromRaw accepts
		return nil
	})

	if skipped > 0 {
		n.logger.Warn("Skipped malformed lines during NDJSON parsing", zap.Int("skipped_count", skipped))
	}
	if err != nil {
		return b.res, err
	}
	return b.finish(ctx, len(entityContent))
}
