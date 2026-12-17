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
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.uber.org/zap"
)

// RecordsJSONLogsConsumer consumes a single JSON document containing a
// top-level "records" array (the format used by Azure NSG flow logs and
// several Azure diagnostic-settings exports) and emits one log record per
// element, in capped batches.
type RecordsJSONLogsConsumer struct {
	nextConsumer consumer.Logs
	logger       *zap.Logger
	limits       batchLimits
}

// NewRecordsJSONLogsConsumer creates a new records-json logs consumer.
func NewRecordsJSONLogsConsumer(nextConsumer consumer.Logs, logger *zap.Logger) *RecordsJSONLogsConsumer {
	return &RecordsJSONLogsConsumer{
		nextConsumer: nextConsumer,
		logger:       logger,
		limits:       defaultBatchLimits(),
	}
}

// Consume implements Consumer; it discards ConsumeCounted's record counts.
func (r *RecordsJSONLogsConsumer) Consume(ctx context.Context, entityContent []byte) error {
	_, _, err := consumeWhole(ctx, r, entityContent)
	return err
}

// ConsumeCounted is ConsumeBatchesFrom from the start, reporting only the record counts.
func (r *RecordsJSONLogsConsumer) ConsumeCounted(ctx context.Context, entityContent []byte) (int, int, error) {
	return consumeWhole(ctx, r, entityContent)
}

// ConsumeBatchesFrom implements BatchConsumer: it parses entityContent as a JSON object with a "records"
// array and emits one log record per element in capped batches. The document is validated before anything
// is sent, so a content error sends nothing; elements are then streamed so the whole array is never held decoded.
func (r *RecordsJSONLogsConsumer) ConsumeBatchesFrom(ctx context.Context, entityContent []byte, from int) (BatchResult, error) {
	if !json.Valid(entityContent) {
		var probe struct{} // Unmarshal names the syntax error json.Valid found
		return BatchResult{}, fmt.Errorf("records-json consume: unmarshal: %w", json.Unmarshal(entityContent, &probe))
	}
	// Pass 1 checks the structure and finds the "records" key json.Unmarshal would use (the last match).
	keys, elements, err := walkRecordsJSON(entityContent, -1, nil)
	if err != nil {
		return BatchResult{}, fmt.Errorf("records-json consume: unmarshal: %w", err)
	}
	if elements == 0 {
		r.logger.Debug("records-json blob contained no records")
		return BatchResult{Sent: len(entityContent)}, nil
	}

	b := newLogBatcher(r.nextConsumer, r.limits, "records-json", from)
	now := pcommon.NewTimestampFromTime(time.Now())
	skipped := 0
	var sendErr error
	// Pass 1 validated the document, so this walk can only stop early via fn.
	_, _, _ = walkRecordsJSON(entityContent, keys-1, func(i int, raw []byte, end int) bool {
		if end <= from {
			return true // delivered by an earlier call
		}
		var rec map[string]any
		if uerr := json.Unmarshal(raw, &rec); uerr != nil {
			// record_index counts from the start of entityContent: on a chunked or incremental read that
			// is the read offset, not the blob start.
			r.logger.Warn("Skipping record, failed to decode", zap.Int("record_index", i), zap.Error(uerr))
			skipped++
			b.skip(end)
			return true
		}
		record, aerr := b.add(ctx, len(raw), end)
		if aerr != nil {
			sendErr = aerr
			return false
		}
		record.SetObservedTimestamp(now)
		_ = record.Body().SetEmptyMap().FromRaw(rec) // json.Unmarshal yields only types FromRaw accepts
		return true
	})
	if skipped > 0 {
		r.logger.Warn("Skipped malformed records during records-json parsing", zap.Int("skipped_count", skipped))
	}
	if sendErr != nil {
		return b.res, sendErr
	}
	return b.finish(ctx, len(entityContent))
}

// walkRecordsJSON scans doc (already json.Valid) without decoding, rejecting shapes that json.Unmarshal into
// struct{Records []map[string]any} rejects. It returns the "records" key count and the last key's element
// count, calling fn per element of key number target (0-based, -1 for none) until fn returns false.
// Deliberate divergence: with duplicate keys it does not merge earlier keys' maps into the last's as Unmarshal does.
func walkRecordsJSON(doc []byte, target int, fn func(i int, raw []byte, end int) bool) (keys, elements int, err error) {
	i := skipJSONSpace(doc, 0)
	switch doc[i] {
	case 'n':
		return 0, 0, nil // a top-level null unmarshals to zero records
	case '{':
	default:
		return 0, 0, errors.New("top-level value is not an object")
	}
	for i = skipJSONSpace(doc, i+1); doc[i] != '}'; i = skipJSONSeparator(doc, i) {
		keyEnd := skipJSONString(doc, i)
		match := isRecordsKey(doc[i:keyEnd])
		i = skipJSONSeparator(doc, keyEnd) // past the ':'
		if !match {
			i = skipJSONValue(doc, i)
			continue
		}
		visit := fn
		if keys != target {
			visit = nil
		}
		keys++
		n, stopped := 0, false
		if i, n, stopped, err = walkRecordsArray(doc, i, visit); err != nil || stopped {
			return keys, n, err
		}
		elements = n
	}
	return keys, elements, nil
}

// walkRecordsArray walks the "records" value at doc[i], calling fn (when non-nil) per element. It
// returns the offset past the value, the element count, and whether fn stopped the walk.
func walkRecordsArray(doc []byte, i int, fn func(i int, raw []byte, end int) bool) (int, int, bool, error) {
	switch doc[i] {
	case 'n':
		return i + len("null"), 0, false, nil // "records": null is zero records
	case '[':
	default:
		return 0, 0, false, errors.New(`"records" is not an array`)
	}
	n := 0
	for i = skipJSONSpace(doc, i+1); doc[i] != ']'; i = skipJSONSeparator(doc, i) {
		if doc[i] != '{' && doc[i] != 'n' { // valid JSON starting with 'n' is null
			return 0, 0, false, fmt.Errorf("records element %d is not an object", n)
		}
		end := skipJSONValue(doc, i)
		if fn != nil && !fn(n, doc[i:end], end) {
			return 0, n, true, nil
		}
		n++
		i = end
	}
	return i + 1, n, false, nil
}

// isRecordsKey reports whether the quoted key matches "records" as json.Unmarshal matches field names.
func isRecordsKey(quoted []byte) bool {
	if bytes.IndexByte(quoted, '\\') < 0 {
		return bytes.EqualFold(quoted[1:len(quoted)-1], []byte("records"))
	}
	var key string
	_ = json.Unmarshal(quoted, &key) // quoted is a valid JSON string
	return strings.EqualFold(key, "records")
}

// skipJSONSpace returns the offset of the first non-whitespace byte at or after i.
func skipJSONSpace(doc []byte, i int) int {
	for i < len(doc) && (doc[i] == ' ' || doc[i] == '\t' || doc[i] == '\r' || doc[i] == '\n') {
		i++
	}
	return i
}

// skipJSONSeparator skips whitespace, one ',' or ':' if present, and whitespace again.
func skipJSONSeparator(doc []byte, i int) int {
	if i = skipJSONSpace(doc, i); doc[i] == ',' || doc[i] == ':' {
		i = skipJSONSpace(doc, i+1)
	}
	return i
}

// skipJSONString returns the offset just past the valid JSON string opening at doc[i].
func skipJSONString(doc []byte, i int) int {
	for i++; ; i++ {
		i += bytes.IndexAny(doc[i:], `"\\`)
		if doc[i] == '"' {
			return i + 1
		}
		i++ // skip the escaped byte
	}
}

// skipJSONValue returns the offset just past the valid JSON value starting at doc[i].
func skipJSONValue(doc []byte, i int) int {
	switch doc[i] {
	case '"':
		return skipJSONString(doc, i)
	case '{', '[':
		for depth := 0; ; {
			switch doc[i] {
			case '"':
				i = skipJSONString(doc, i)
				continue
			case '{', '[':
				depth++
			case '}', ']':
				if depth--; depth == 0 {
					return i + 1
				}
			}
			i++
		}
	}
	for i < len(doc) && strings.IndexByte(" \t\r\n,]}", doc[i]) < 0 {
		i++
	}
	return i
}
