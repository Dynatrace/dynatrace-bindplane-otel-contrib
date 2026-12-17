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
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"
)

// failOnCall forwards to sink but fails its failAt-th ConsumeLogs call (1-based). Calls arrive
// on the test goroutine only, so it needs no lock.
type failOnCall struct {
	consumertest.LogsSink
	failAt int
	calls  int
}

func (f *failOnCall) ConsumeLogs(ctx context.Context, ld plog.Logs) error {
	f.calls++
	if f.calls == f.failAt {
		return errors.New("queue full")
	}
	return f.LogsSink.ConsumeLogs(ctx, ld)
}

func (f *failOnCall) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }

// batchSizes returns the record count of each ConsumeLogs call the sink received.
func batchSizes(sink *consumertest.LogsSink) []int {
	var sizes []int
	for _, l := range sink.AllLogs() {
		sizes = append(sizes, l.LogRecordCount())
	}
	return sizes
}

// newBatchConsumers builds each batching format's consumer over next with limits.
func newBatchConsumers(next consumer.Logs, limits batchLimits) map[string]BatchConsumer {
	rj := NewRecordsJSONLogsConsumer(next, zap.NewNop())
	nd := NewNDJSONLogsConsumer(next, zap.NewNop())
	lt := NewLineTextLogsConsumer(next)
	rj.limits, nd.limits, lt.limits = limits, limits, limits
	return map[string]BatchConsumer{"records-json": rj, "ndjson": nd, "line-text": lt}
}

// formatInput renders the same records in each format; records are {"n":<i>} objects.
func formatInput(format string, n int) []byte {
	var parts []string
	for i := 0; i < n; i++ {
		parts = append(parts, fmt.Sprintf(`{"n":%d}`, i))
	}
	if format == "records-json" {
		return []byte(`{"records":[` + strings.Join(parts, ",") + `]}`)
	}
	return []byte(strings.Join(parts, "\n") + "\n")
}

func TestBatchConsumers_RecordCap(t *testing.T) {
	for _, format := range []string{"records-json", "ndjson", "line-text"} {
		t.Run(format, func(t *testing.T) {
			sink := new(consumertest.LogsSink)
			con := newBatchConsumers(sink, batchLimits{maxRecords: 2, maxBytes: 1 << 20})[format]
			input := formatInput(format, 5)

			res, err := con.ConsumeBatchesFrom(context.Background(), input, 0)
			require.NoError(t, err)
			require.Equal(t, []int{2, 2, 1}, batchSizes(sink), "five records go out as batches of at most two")
			require.Equal(t, BatchResult{Consumed: 5, Emitted: 5, Sent: len(input)}, res)
		})
	}
}

func TestBatchConsumers_ByteCap(t *testing.T) {
	for _, format := range []string{"records-json", "ndjson", "line-text"} {
		t.Run(format, func(t *testing.T) {
			sink := new(consumertest.LogsSink)
			// Each {"n":<i>} record is 7 bytes, so a 15-byte cap fits two per batch.
			con := newBatchConsumers(sink, batchLimits{maxRecords: 100, maxBytes: 15})[format]

			_, err := con.ConsumeBatchesFrom(context.Background(), formatInput(format, 5), 0)
			require.NoError(t, err)
			require.Equal(t, []int{2, 2, 1}, batchSizes(sink))
		})
	}
}

func TestBatchConsumers_OversizedRecordIsItsOwnBatch(t *testing.T) {
	for _, format := range []string{"records-json", "ndjson", "line-text"} {
		t.Run(format, func(t *testing.T) {
			sink := new(consumertest.LogsSink)
			con := newBatchConsumers(sink, batchLimits{maxRecords: 100, maxBytes: 3})[format]

			_, err := con.ConsumeBatchesFrom(context.Background(), formatInput(format, 3), 0)
			require.NoError(t, err)
			require.Equal(t, []int{1, 1, 1}, batchSizes(sink), "a record above the byte cap still goes out, alone")
		})
	}
}

func TestBatchConsumers_PartialFailureReportsSentPrefix(t *testing.T) {
	for _, format := range []string{"records-json", "ndjson", "line-text"} {
		t.Run(format, func(t *testing.T) {
			next := &failOnCall{failAt: 2}
			con := newBatchConsumers(next, batchLimits{maxRecords: 2, maxBytes: 1 << 20})[format]
			input := formatInput(format, 5)

			res, err := con.ConsumeBatchesFrom(context.Background(), input, 0)
			require.ErrorIs(t, err, ErrDownstream)
			require.Equal(t, 2, next.LogRecordCount(), "only the first batch was delivered")
			require.Equal(t, 2, res.Consumed)
			require.Equal(t, 2, res.Emitted)

			// The sent prefix ends just after record 1, the last record of the delivered batch.
			end := strings.Index(string(input), `{"n":1}`) + len(`{"n":1}`)
			if format != "records-json" {
				end++ // a line's newline belongs to it
			}
			require.Equal(t, end, res.Sent)
		})
	}
}

func TestBatchConsumers_FirstBatchFailureSendsNothing(t *testing.T) {
	for _, format := range []string{"records-json", "ndjson", "line-text"} {
		t.Run(format, func(t *testing.T) {
			next := &failOnCall{failAt: 1}
			con := newBatchConsumers(next, batchLimits{maxRecords: 2, maxBytes: 1 << 20})[format]

			res, err := con.ConsumeBatchesFrom(context.Background(), formatInput(format, 5), 0)
			require.ErrorIs(t, err, ErrDownstream)
			require.Equal(t, BatchResult{}, res)
		})
	}
}

func TestBatchConsumers_ResumeSkipsDeliveredPrefix(t *testing.T) {
	for _, format := range []string{"records-json", "ndjson", "line-text"} {
		t.Run(format, func(t *testing.T) {
			next := &failOnCall{failAt: 2}
			con := newBatchConsumers(next, batchLimits{maxRecords: 2, maxBytes: 1 << 20})[format]
			input := formatInput(format, 5)
			first, err := con.ConsumeBatchesFrom(context.Background(), input, 0)
			require.ErrorIs(t, err, ErrDownstream)

			// Resuming at the delivered prefix sends and counts only the rest.
			res, err := con.ConsumeBatchesFrom(context.Background(), input, first.Sent)
			require.NoError(t, err)
			require.Equal(t, BatchResult{Consumed: 3, Emitted: 3, Sent: len(input)}, res)
			require.Equal(t, 5, next.LogRecordCount(), "no record is sent twice")

			// A resume that sends nothing more still reports the earlier prefix as delivered.
			failing := newBatchConsumers(&failOnCall{failAt: 1}, batchLimits{maxRecords: 2, maxBytes: 1 << 20})[format]
			res, err = failing.ConsumeBatchesFrom(context.Background(), input, first.Sent)
			require.ErrorIs(t, err, ErrDownstream)
			require.Equal(t, BatchResult{Sent: first.Sent}, res)
		})
	}
}

func TestBatchConsumers_DefaultLimits(t *testing.T) {
	want := batchLimits{maxRecords: 8192, maxBytes: 4 << 20}
	require.Equal(t, want, NewRecordsJSONLogsConsumer(nil, zap.NewNop()).limits)
	require.Equal(t, want, NewNDJSONLogsConsumer(nil, zap.NewNop()).limits)
	require.Equal(t, want, NewLineTextLogsConsumer(nil).limits)
}

func TestNDJSONConsumer_MalformedLinesCountTowardSentPrefix(t *testing.T) {
	next := &failOnCall{failAt: 2}
	con := newBatchConsumers(next, batchLimits{maxRecords: 1, maxBytes: 1 << 20})["ndjson"]
	input := []byte("{\"a\":1}\nnot json\n{\"b\":2}\n")

	res, err := con.ConsumeBatchesFrom(context.Background(), input, 0)
	require.ErrorIs(t, err, ErrDownstream)
	// The malformed line is handled before the failed batch starts, so the sent prefix covers it.
	require.Equal(t, BatchResult{Consumed: 2, Emitted: 1, Sent: len("{\"a\":1}\nnot json\n")}, res)
}

func TestNDJSONConsumer_TrailingMalformedLinesAreSent(t *testing.T) {
	sink := new(consumertest.LogsSink)
	con := newBatchConsumers(sink, batchLimits{maxRecords: 1, maxBytes: 1 << 20})["ndjson"]
	input := []byte("{\"a\":1}\nnot json\n")

	res, err := con.ConsumeBatchesFrom(context.Background(), input, 0)
	require.NoError(t, err)
	require.Equal(t, BatchResult{Consumed: 2, Emitted: 1, Sent: len(input)}, res)
}

func TestRecordsJSONConsumer_ContentErrorSendsNothing(t *testing.T) {
	// A bad element after valid ones must fail before any batch goes out, so a whole-blob
	// re-read does not re-send the leading batches on every poll.
	for name, input := range recordsJSONContentErrors {
		t.Run(name, func(t *testing.T) {
			sink := new(consumertest.LogsSink)
			con := newBatchConsumers(sink, batchLimits{maxRecords: 1, maxBytes: 1 << 20})["records-json"]
			res, err := con.ConsumeBatchesFrom(context.Background(), []byte(input), 0)
			require.Error(t, err)
			require.NotErrorIs(t, err, ErrDownstream)
			require.Equal(t, BatchResult{}, res)
			require.Zero(t, sink.LogRecordCount())
		})
	}
}

func TestRecordsJSONConsumer_MatchesUnmarshalFraming(t *testing.T) {
	// The streaming parser keeps json.Unmarshal's document framing; undecodable element values differ (see below).
	for name, tc := range recordsJSONFramingCases {
		t.Run(name, func(t *testing.T) {
			sink := new(consumertest.LogsSink)
			con := NewRecordsJSONLogsConsumer(sink, zap.NewNop())
			consumed, emitted, err := con.ConsumeCounted(context.Background(), []byte(tc.input))
			require.NoError(t, err)
			require.Equal(t, tc.records, consumed)
			require.Equal(t, tc.records, emitted)
			require.Equal(t, tc.records, sink.LogRecordCount())
		})
	}
}

func TestRecordsJSONConsumer_UnrepresentableElementSkipped(t *testing.T) {
	// 1e400 overflows float64: the element is skipped as a gap, where a whole-document Unmarshal failed the blob.
	sink := new(consumertest.LogsSink)
	con := NewRecordsJSONLogsConsumer(sink, zap.NewNop())
	consumed, emitted, err := con.ConsumeCounted(context.Background(), []byte(`{"records":[{"a":1e400},{"b":2}]}`))
	require.NoError(t, err)
	require.Equal(t, 2, consumed)
	require.Equal(t, 1, emitted)
}

func TestReframedToDeltaOffset(t *testing.T) {
	delta := []byte(`{"records":[{"a":1}, {"b":2},{"c":3}`)
	reframed, consumed := SplitRecordsJSONDelta(delta, true)
	sentAfterB := strings.Index(string(reframed), `{"b":2}`) + len(`{"b":2}`)

	require.Equal(t, strings.Index(string(delta), `{"b":2}`)+len(`{"b":2}`), ReframedToDeltaOffset(reframed, consumed, sentAfterB))
	require.Equal(t, consumed, ReframedToDeltaOffset(reframed, consumed, len(reframed)), "a fully sent document maps to consumed")
	require.Zero(t, ReframedToDeltaOffset(reframed, consumed, 0), "nothing sent maps to nothing consumed")

	cont := []byte(`,{"d":4} ,{"e":5}`)
	reframed, consumed = SplitRecordsJSONDelta(cont, false)
	sentAfterD := strings.Index(string(reframed), `{"d":4}`) + len(`{"d":4}`)
	require.Equal(t, len(`,{"d":4}`), ReframedToDeltaOffset(reframed, consumed, sentAfterD))
}

// recordsJSONContentErrors are documents the records-json consumer rejects as content errors.
var recordsJSONContentErrors = map[string]string{
	"non-object element":       `{"records":[{"a":1},{"b":2},5]}`,
	"syntax error late":        `{"records":[{"a":1},{"b":2}],}`,
	"records not an array":     `{"records":{"a":1}}`,
	"top level array":          `[{"a":1}]`,
	"trailing garbage":         `{"records":[{"a":1}]} x`,
	"truncated document":       `{"records":[{"a":1},{"b":2}`,
	"later records bad type":   `{"records":[{"a":1}],"records":5}`,
	"bad non-records value":    `{"a":x,"records":[{"a":1}]}`,
	"truncated after array":    `{"records":[{"a":1}]`,
	"truncated at value":       `{"records":`,
	"bad element syntax":       `{"records":[{"a":1},{"b":}]}`,
	"second document":          `{"records":[{"a":1}]} {}`,
	"earlier records bad type": `{"records":5,"records":[{"a":1}]}`,
	"earlier records bad elem": `{"records":[5],"records":[{"a":1}]}`,
	"empty input":              ``,
}

// recordsJSONFramingCases are documents json.Unmarshal accepts, with their record counts.
var recordsJSONFramingCases = map[string]struct {
	input   string
	records int
}{
	"last records key wins":     {`{"records":[{"a":1}],"records":[{"b":2},{"c":3}]}`, 2},
	"case-insensitive key":      {`{"Records":[{"a":1}]}`, 1},
	"null records":              {`{"records":null}`, 0},
	"top-level null":            {`null`, 0},
	"null element is empty":     {`{"records":[null,{"a":1}]}`, 2},
	"other keys are skipped":    {`{"time":"t","tags":["x"],"records":[{"a":1}],"after":{"k":1}}`, 1},
	"whitespace around values":  {" {\n \"records\" : [ {\"a\":1} ,\n {\"b\":2} ] }\n", 2},
	"escaped key":               {`{"rec\u006frds":[{"a":1}]}`, 1},
	"brackets inside strings":   {`{"x":"]}","records":[{"a":"}]\"{["},{"b":"\\"}]}`, 2},
	"scalar values are skipped": {`{"n":-1.5e3,"ok":true,"z":null,"records":[{"a":1}],"m":0}`, 1},
}
