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

package dtedgeprocessingreceiver

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"
)

// expectedTraceID mirrors extractTraceID's little-endian layout so the test
// asserts against an independently computed value rather than the code path
// under test.
func expectedTraceID(hi, lo uint64) pcommon.TraceID {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint64(b, hi)
	binary.LittleEndian.PutUint64(b[8:], lo)
	return pcommon.TraceID(b)
}

// expectedSpanID mirrors extractSpanID's little-endian layout.
func expectedSpanID(v uint64) pcommon.SpanID {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, v)
	return pcommon.SpanID(b)
}

// newScopeLogs returns a fresh, empty ScopeLogs to append records into.
func newScopeLogs() plog.ScopeLogs {
	return plog.NewLogs().ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
}

// newPayloadRef serializes a single object and returns the *nobex.NxRef the
// deserializer yields for it. The 8-byte NobeX envelope written by Serialize is
// stripped, matching how convertLogsBatch reads bare values.
func newPayloadRef(t *testing.T, v nobex.ObjectValue) *nobex.NxRef {
	t.Helper()

	out, err := nobex.Serialize(nobex.DefaultVersion(), v)
	require.NoError(t, err)

	deserializer := nobex.NewNxRefDeserializer(out[8:])
	require.True(t, deserializer.HasNext())

	ref, err := deserializer.Next()
	require.NoError(t, err)
	return ref
}

func TestCreateLogRecord_PopulatesRecord(t *testing.T) {
	const tsNanos = int64(1_719_878_400_000_000_000)
	const traceHi, traceLo = uint64(789524), uint64(8468487551)
	const spanVal = uint64(42)

	// Metadata is copied verbatim under the dt.system.metadata attribute.
	metadata := pcommon.NewMap()
	metadata.PutStr(birb.MetadataKeyTenant, "acme")

	// The payload carries trace/span ids, log level, content and an extra
	// field so we can assert non-content payload fields survive as attributes.
	payload := newPayloadRef(t, nobex.ObjectValue{Fields: []nobex.Field{
		{Key: TraceID, Value: nobex.ID128Value{Hi: traceHi, Lo: traceLo}},
		{Key: SpanID, Value: nobex.ID64Value{V: spanVal}},
		{Key: Loglevel, Value: nobex.StringValue{V: "ERROR"}},
		{Key: Content, Value: nobex.StringValue{V: "boom"}},
		{Key: "host", Value: nobex.StringValue{V: "node-1"}},
	}})

	scopeLogs := newScopeLogs()
	timestamp := pcommon.Timestamp(tsNanos)
	observedTime := pcommon.NewTimestampFromTime(time.Now())
	content := "boom"

	createLogRecord(scopeLogs, timestamp, content, observedTime, &metadata, payload)

	require.Equal(t, 1, scopeLogs.LogRecords().Len())
	rec := scopeLogs.LogRecords().At(0)

	// Timestamps.
	require.Equal(t, timestamp, rec.Timestamp())
	require.Equal(t, observedTime, rec.ObservedTimestamp())

	// Trace and span ids are read from the payload.
	require.Equal(t, expectedTraceID(traceHi, traceLo), rec.TraceID())
	require.Equal(t, expectedSpanID(spanVal), rec.SpanID())

	// Severity is derived from the payload's log level.
	require.Equal(t, "ERROR", rec.SeverityText())
	require.Equal(t, plog.SeverityNumberError, rec.SeverityNumber())

	// Content becomes the body and is preserved under log.record.original.
	require.Equal(t, pcommon.ValueTypeStr, rec.Body().Type())
	require.Equal(t, content, rec.Body().Str())

	original, ok := rec.Attributes().Get(LogRecordOriginal)
	require.True(t, ok)
	require.Equal(t, content, original.Str())

	// The Content field itself is removed from the attributes.
	_, ok = rec.Attributes().Get(Content)
	require.False(t, ok)

	// Other payload fields survive as attributes.
	host, ok := rec.Attributes().Get("host")
	require.True(t, ok)
	require.Equal(t, "node-1", host.Str())

	// Metadata lands under the dt.system.metadata attribute.
	dtMeta, ok := rec.Attributes().Get(DtSystemRecordMetadata)
	require.True(t, ok)
	tenant, ok := dtMeta.Map().Get(birb.MetadataKeyTenant)
	require.True(t, ok)
	require.Equal(t, "acme", tenant.Str())
}

// validMeta builds an ingest-record metadata object with the fields
// convertLogsBatch requires (timestamp, trace id, span id).
func validMeta(traceHi, traceLo, span uint64) nobex.ObjectValue {
	return nobex.ObjectValue{Fields: []nobex.Field{
		{Key: TraceID, Value: nobex.ID128Value{Hi: traceHi, Lo: traceLo}},
		{Key: SpanID, Value: nobex.ID64Value{V: span}},
	}}
}

// validPayload builds an ingest-record payload object with a log level and
// content field.
func validPayload(level, content string) nobex.ObjectValue {
	return nobex.ObjectValue{Fields: []nobex.Field{
		{Key: Loglevel, Value: nobex.StringValue{V: level}},
		{Key: Content, Value: nobex.StringValue{V: content}},
		{Key: Timestamp, Value: nobex.LongValue{V: 200}},
	}}
}

// newRecordDeserializer serializes the given objects back-to-back and returns
// a deserializer positioned at the first value. convertLogsBatch reads values
// directly (the envelope is consumed by the caller in production), so the
// 8-byte NobeX envelope written by Serialize is stripped from each value.
func newRecordDeserializer(t *testing.T, values ...nobex.ObjectValue) *birb.IRBReader {
	t.Helper()
	return newIRBReader(serializeRecords(t, values...))
}

// serializeRecords serializes the given objects back-to-back without the
// 8-byte NobeX envelope, the layout convertLogsBatch reads.
func serializeRecords(tb testing.TB, values ...nobex.ObjectValue) []byte {
	tb.Helper()

	var buf []byte
	for _, v := range values {
		out, err := nobex.Serialize(nobex.DefaultVersion(), v)
		require.NoError(tb, err)
		buf = append(buf, out[8:]...)
	}
	return buf
}

// newIRBReader wraps serialized records in an IRBReader with fixed test
// metadata and header.
func newIRBReader(buf []byte) *birb.IRBReader {
	deserializer := nobex.NewNxRefDeserializer(buf)

	dtTenant, _ := tenant.New("amy12345")
	metadata := birb.IngestRecordBatchMetadata{
		RecordType:      birb.IngestDomainTypeLogsGeneric,
		IngestSource:    "my-source",
		BatchProperties: make(map[string]birb.BatchProperty),
		BatchUUID:       uuid.New(),
		Tenant:          dtTenant,
	}

	header := birb.IngestRecordBatchHeaderV2{
		Version:                     1,
		OriginTimestamp:             time.Now().UnixNano(),
		PreviousCheckpoint:          1,
		PreviousCheckpointTimestamp: time.Now().UnixNano(),
	}

	reader := birb.IRBReader{
		Header:            header,
		Metadata:          metadata,
		NxRefDeserializer: deserializer,
	}

	return &reader
}

func TestConvertLogs_PopulatesResourceAndRecords(t *testing.T) {
	// Given
	deserializer := newRecordDeserializer(t,
		validMeta(1, 2, 3),
		validPayload("ERROR", "first"),
		validMeta(4, 5, 6),
		validPayload("INFO", "second"),
	)

	// When
	logs, err := convertLogsBatch(2, deserializer, zap.NewNop())

	// Then
	require.NoError(t, err)
	require.NotNil(t, logs)
	require.Equal(t, 1, logs.ResourceLogs().Len())

	resourceLogs := logs.ResourceLogs().At(0)

	scopeLogs := resourceLogs.ScopeLogs()
	require.Equal(t, 1, scopeLogs.Len())

	// ---- batch header
	batchHeader, ok := scopeLogs.At(0).Scope().Attributes().Get(DtSystemBatchHeader)
	require.True(t, ok)

	recordCount, ok := batchHeader.Map().Get(BatchRecords)
	require.True(t, ok)
	require.Equal(t, int64(2), recordCount.Int())

	batchVersion, ok := batchHeader.Map().Get(BatchVersion)
	require.True(t, ok)
	require.Equal(t, int64(1), batchVersion.Int())

	originTimestamp, ok := batchHeader.Map().Get(BatchOriginTimestamp)
	require.True(t, ok)
	require.GreaterOrEqual(t, originTimestamp.Int(), int64(0))

	previousCheckpoint, ok := batchHeader.Map().Get(BatchPreviousCheckpoint)
	require.True(t, ok)
	require.Equal(t, int64(1), previousCheckpoint.Int())

	previousCheckpointTimestamp, ok := batchHeader.Map().Get(BatchPreviousCheckpointTimestamp)
	require.True(t, ok)
	require.GreaterOrEqual(t, previousCheckpointTimestamp.Int(), int64(0))

	// ---- batch metadata

	batchMetadata, ok := scopeLogs.At(0).Scope().Attributes().Get(DtSystemBatchMetadata)
	require.True(t, ok)

	src, ok := batchMetadata.Map().Get(birb.MetadataKeyIngestSource)
	require.True(t, ok)
	require.Equal(t, "my-source", src.Str())

	tenant, ok := batchMetadata.Map().Get(birb.MetadataKeyTenant)
	require.True(t, ok)
	require.Equal(t, "amy12345", tenant.Str())

	records := scopeLogs.At(0).LogRecords()
	require.Equal(t, 2, records.Len())
	require.Equal(t, int64(200), records.At(0).Timestamp().AsTime().UnixNano())
	require.Equal(t, "ERROR", records.At(0).SeverityText())
	require.Equal(t, plog.SeverityNumberError, records.At(0).SeverityNumber())
	require.Equal(t, int64(200), records.At(1).Timestamp().AsTime().UnixNano())
	require.Equal(t, plog.SeverityNumberInfo, records.At(1).SeverityNumber())
}

func TestConvertLogs_SkipsRecordWhenMandatoryFieldsMissing(t *testing.T) {
	tests := []struct {
		name       string
		badPayload nobex.ObjectValue
	}{
		{
			name: "missing timestamp",
			badPayload: nobex.ObjectValue{Fields: []nobex.Field{
				{Key: Loglevel, Value: nobex.StringValue{V: "INFO"}},
				{Key: Content, Value: nobex.StringValue{V: "abc"}},
				// no timestamp
			}},
		},
		{
			name: "missing content",
			badPayload: nobex.ObjectValue{Fields: []nobex.Field{
				{Key: Loglevel, Value: nobex.StringValue{V: "INFO"}},
				{Key: Timestamp, Value: nobex.TimestampValue{V: time.Now()}},
				// no Content
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deserializer := newRecordDeserializer(t,
				validMeta(1, 2, 3),
				tt.badPayload,
			)

			// A record whose timestamp cannot be extracted leaves the parser in
			// an inconsistent state, so the whole batch is aborted.
			logs, err := convertLogsBatch(1, deserializer, zap.NewNop())
			require.NoError(t, err)
			require.Equal(t, 0, logs.LogRecordCount())
		})
	}
}

func TestConvertLogs_AcceptsRecordForNonMandatoryFields(t *testing.T) {
	tests := []struct {
		name    string
		badMeta nobex.ObjectValue
	}{
		{
			name: "missing trace id",
			badMeta: nobex.ObjectValue{Fields: []nobex.Field{
				{Key: SpanID, Value: nobex.ID64Value{V: 6}},
			}},
		},
		{
			name: "missing span id",
			badMeta: nobex.ObjectValue{Fields: []nobex.Field{
				{Key: TraceID, Value: nobex.ID128Value{Hi: 4, Lo: 5}},
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deserializer := newRecordDeserializer(t,
				validMeta(1, 2, 3),
				validPayload("WARN", "kept"),
				tt.badMeta,
				validPayload("INFO", "dropped"),
			)

			logs, err := convertLogsBatch(2, deserializer, zap.NewNop())
			require.NoError(t, err)

			records := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
			require.Equal(t, 2, records.Len())
			require.Equal(t, int64(200), records.At(0).Timestamp().AsTime().UnixNano())
		})
	}
}

func TestConvertLogs_NoRecordsUsesDefaultIngestSource(t *testing.T) {
	// Give
	deserializer := newRecordDeserializer(t)

	// When
	logs, err := convertLogsBatch(0, deserializer, zap.NewNop())

	// Then
	require.NoError(t, err)

	scopeLogs := logs.ResourceLogs().At(0).ScopeLogs().At(0)
	require.Equal(t, 0, scopeLogs.LogRecords().Len())

	batchMetadata, ok := scopeLogs.Scope().Attributes().Get(DtSystemBatchMetadata)
	require.True(t, ok)

	src, ok := batchMetadata.Map().Get(birb.MetadataKeyIngestSource)
	require.True(t, ok)
	require.Equal(t, "my-source", src.Str())
}

// BenchmarkConvertLogsBatch measures the per-batch conversion cost for
// records shaped like ingest log records: a handful of metadata fields and a
// payload with the mandatory fields, scalar attributes and a nested object.
func BenchmarkConvertLogsBatch(b *testing.B) {
	const numRecords = 100
	values := make([]nobex.ObjectValue, 0, 2*numRecords)
	for i := range numRecords {
		values = append(values,
			nobex.ObjectValue{Fields: []nobex.Field{
				{Key: birb.MetadataKeyTenant, Value: nobex.StringValue{V: "amy12345"}},
				{Key: "dt.ingest.source", Value: nobex.StringValue{V: "/api/v2/logs/ingest"}},
				{Key: "dt.ingest.size", Value: nobex.LongValue{V: 512}},
				{Key: "dt.security_context", Value: nobex.StringValue{V: "default"}},
			}},
			nobex.ObjectValue{Fields: []nobex.Field{
				{Key: Timestamp, Value: nobex.LongValue{V: int64(1_719_878_400_000_000_000 + i)}},
				{Key: Content, Value: nobex.StringValue{V: "GET /checkout 200 12ms user=42 cart=17"}},
				{Key: Loglevel, Value: nobex.StringValue{V: "INFO"}},
				{Key: TraceID, Value: nobex.ID128Value{Hi: 1, Lo: uint64(i)}},
				{Key: SpanID, Value: nobex.ID64Value{V: uint64(i)}},
				{Key: "host.name", Value: nobex.StringValue{V: "node-1"}},
				{Key: "log.source", Value: nobex.StringValue{V: "/var/log/app.log"}},
				{Key: "k8s.namespace.name", Value: nobex.StringValue{V: "shop"}},
				{Key: "k8s.pod.name", Value: nobex.StringValue{V: "checkout-7d9f"}},
				{Key: "http.status_code", Value: nobex.LongValue{V: 200}},
				{Key: "process", Value: nobex.ObjectValue{Fields: []nobex.Field{
					{Key: "pid", Value: nobex.LongValue{V: 1234}},
					{Key: "executable", Value: nobex.StringValue{V: "checkout"}},
				}}},
			}},
		)
	}
	buf := serializeRecords(b, values...)
	logger := zap.NewNop()

	b.ReportAllocs()
	for b.Loop() {
		logs, err := convertLogsBatch(numRecords, newIRBReader(buf), logger)
		if err != nil {
			b.Fatal(err)
		}
		if n := logs.LogRecordCount(); n != numRecords {
			b.Fatalf("got %d records, want %d", n, numRecords)
		}
	}
}
