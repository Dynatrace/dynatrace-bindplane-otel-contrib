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

package dtedgeprocessingexporter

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
)

// nxStringField returns the string value of obj's named field, failing the
// test if the field is absent or not a string.
func nxStringField(t *testing.T, obj *nobex.NxRef, key string) string {
	t.Helper()
	ref, ok := obj.Get(key)
	require.Truef(t, ok, "field %q not found", key)
	require.Equalf(t, nobex.TypeString, ref.Type(), "field %q not a string", key)
	return ref.Str()
}

// payloadStrField returns the string value of a named field in a nobex payload,
// and whether the field was present.
func payloadStrField(t *testing.T, fields []nobex.Field, key string) (string, bool) {
	t.Helper()
	for _, f := range fields {
		if f.Key == key {
			sv, ok := f.Value.(nobex.StringValue)
			require.True(t, ok, "field %q is not a StringValue", key)
			return sv.V, true
		}
	}
	return "", false
}

func TestScopeLogsToBatches_RoundTrip(t *testing.T) {
	ts := time.Date(2026, 7, 29, 10, 0, 0, 123, time.UTC)
	traceID := pcommon.TraceID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10}
	spanID := pcommon.SpanID{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18}

	logs := plog.NewLogs()

	sl := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	sl.Scope().Attributes().PutEmptyMap(DtSystemBatchMetadata).PutStr(birb.MetadataKeyIngestSource, "abc")

	lr := sl.LogRecords().AppendEmpty()
	lr.Body().SetStr("hello world")
	lr.SetTimestamp(pcommon.NewTimestampFromTime(ts))
	lr.SetSeverityText("INFO")
	lr.SetTraceID(traceID)
	lr.SetSpanID(spanID)
	lr.Attributes().PutStr("http.request.method", "GET")
	lr.Attributes().PutInt("http.response.status_code", 200)
	lr.Attributes().PutEmptyMap(DtSystemRecordMetadata).PutStr("dt.system.sender", "AGENT")

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)

	batches, err := createLogIRB(newWriter(t), dtTenant, sl, nil, resourceDimensions{})
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Equal(t, 1, batches[0].NumberOfRecords)
	require.Equal(t, "syn00001", batches[0].Tenant.UUID())
	require.Equal(t, birb.IngestDomainTypeLogsGeneric, batches[0].IngestDomainType)

	irbReader, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = irbReader.Close() })

	require.Equal(t, "syn00001", irbReader.Metadata.Tenant.UUID())
	require.Equal(t, "abc", irbReader.Metadata.IngestSource)
	require.Equal(t, birb.IngestDomainTypeLogsGeneric, irbReader.Metadata.RecordType)

	// Record metadata object — must be fully asserted before advancing to the
	// payload, since the deserializer reuses one ref per depth.
	require.True(t, irbReader.HasNext())
	metaRef, err := irbReader.Next()
	require.NoError(t, err)
	require.Equal(t, "AGENT", nxStringField(t, metaRef, "dt.system.sender"))

	// Payload object.
	payloadRef, err := irbReader.Next()
	require.NoError(t, err)
	require.Equal(t, "hello world", nxStringField(t, payloadRef, keyContent))
	require.Equal(t, "INFO", nxStringField(t, payloadRef, keyLoglevel))
	require.Equal(t, "GET", nxStringField(t, payloadRef, "http.request.method"))

	statusRef, ok := payloadRef.Get("http.response.status_code")
	require.True(t, ok)
	require.Equal(t, int64(200), statusRef.Long())

	tsRef, ok := payloadRef.Get(keyTimestamp)
	require.True(t, ok)
	require.Equal(t, nobex.TypeTimestamp, tsRef.Type())
	require.Equal(t, ts.UnixNano(), tsRef.Timestamp().UnixNano())

	traceRef, ok := payloadRef.Get(keyTraceID)
	require.True(t, ok)
	hi, lo := traceRef.ID128()
	gotTrace := make([]byte, 16)
	binary.LittleEndian.PutUint64(gotTrace[0:8], hi)
	binary.LittleEndian.PutUint64(gotTrace[8:16], lo)
	require.Equal(t, traceID[:], gotTrace)

	spanRef, ok := payloadRef.Get(keySpanID)
	require.True(t, ok)
	gotSpan := make([]byte, 8)
	binary.LittleEndian.PutUint64(gotSpan, spanRef.ID64())
	require.Equal(t, spanID[:], gotSpan)
}

func TestScopeLogsToBatches_MultipleRecords(t *testing.T) {
	logs := plog.NewLogs()
	sl := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()

	for range 4 {
		lr := sl.LogRecords().AppendEmpty()
		lr.Body().SetStr("line")
		lr.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	}

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)

	batches, err := createLogIRB(newWriter(t), dtTenant, sl, nil, resourceDimensions{})
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Equal(t, 4, batches[0].NumberOfRecords)
}

func TestScopeLogsToBatches_EmptyScopeYieldsNoBatches(t *testing.T) {
	logs := plog.NewLogs()
	sl := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)

	batches, err := createLogIRB(newWriter(t), dtTenant, sl, nil, resourceDimensions{})
	require.NoError(t, err)
	require.Empty(t, batches)
}

func TestCreateLogIRB_StampsBindplaneBatchProperties(t *testing.T) {
	logs := plog.NewLogs()
	sl := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	sl.LogRecords().AppendEmpty().Body().SetStr("hello")

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)

	// bp_metadata may carry many keys from the template; only fleet.name,
	// configuration.name, project.id and instance.id are forwarded, under
	// renamed keys.
	bpMetadata := map[string]string{
		"fleet.name":         "fleet-1",
		"configuration.name": "config-1",
		"project.id":         "project-1",
		"instance.id":        "instance-1",
		"gateway":            "gateway-1", // must be ignored
	}
	batches, err := createLogIRB(newWriter(t), dtTenant, sl, bpMetadata, resourceDimensions{})
	require.NoError(t, err)
	require.Len(t, batches, 1)

	r, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })

	wantProps := map[string]string{
		"dt.bindplane.fleet":         "fleet-1",
		"dt.bindplane.configuration": "config-1",
		"dt.bindplane.project":       "project-1",
		"dt.bindplane.instance.id":   "instance-1",
	}
	require.Len(t, r.Metadata.BatchProperties, len(wantProps))
	for k, want := range wantProps {
		got, ok := r.Metadata.BatchProperties[k]
		require.Truef(t, ok, "batch property %q missing from IRB", k)
		require.Equalf(t, birb.BatchPropertyKindString, got.Kind, "batch property %q wrong kind", k)
		require.Equalf(t, want, got.Str, "batch property %q value mismatch", k)
	}
}

func TestNxRecordFromLogRecord_EmptyMetadataWhenAbsent(t *testing.T) {
	logs := plog.NewLogs()
	sl := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	lr := sl.LogRecords().AppendEmpty()
	lr.Body().SetStr("no-meta")

	metadata, payload := nxRecordFromLogRecord(lr, resourceDimensions{})
	require.Empty(t, metadata.Fields, "metadata object should be empty when the record has no dt.system.record_metadata")
	// timestamp + content are always present.
	require.GreaterOrEqual(t, len(payload.Fields), 2)
}

// TestNxRecordFromLogRecord_SeverityBranches covers the three-way switch in
// nxRecordFromLogRecord:
//  1. SeverityText set → used raw as loglevel, no status field emitted
//  2. SeverityText empty, SeverityNumber set → normalized via number, status added
//  3. Both empty → normalized from attribute map, status added
func TestNxRecordFromLogRecord_SeverityBranches(t *testing.T) {
	tests := []struct {
		name           string
		severityText   string
		severityNumber plog.SeverityNumber
		attrs          map[string]string
		wantLoglevel   string
		wantStatus     string
	}{
		{
			name:         "SeverityText set → normalized loglevel and status",
			severityText: "warning",
			wantLoglevel: logLevelWarn,
			wantStatus:   logLevelWarn,
		},
		{
			name:           "SeverityNumber set → normalized loglevel and status",
			severityNumber: plog.SeverityNumberError,
			wantLoglevel:   logLevelError,
			wantStatus:     logLevelError,
		},
		{
			name:         "attribute fallback → normalized loglevel and status",
			attrs:        map[string]string{keyLoglevel: "warning"},
			wantLoglevel: logLevelWarn,
			wantStatus:   logLevelWarn,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lr := plog.NewLogRecord()
			lr.Body().SetStr("test body")
			if tt.severityText != "" {
				lr.SetSeverityText(tt.severityText)
			}
			if tt.severityNumber != plog.SeverityNumberUnspecified {
				lr.SetSeverityNumber(tt.severityNumber)
			}
			for k, v := range tt.attrs {
				lr.Attributes().PutStr(k, v)
			}

			_, payload := nxRecordFromLogRecord(lr, resourceDimensions{})

			loglevel, ok := payloadStrField(t, payload.Fields, keyLoglevel)
			require.True(t, ok, "loglevel field missing")
			require.Equal(t, tt.wantLoglevel, loglevel)

			status, ok := payloadStrField(t, payload.Fields, keyStatus)
			require.True(t, ok, "status field missing")
			require.Equal(t, tt.wantStatus, status)
		})
	}
}

// TestNxRecordFromLogRecord_TimestampFallback covers logRecordTime: Timestamp,
// then ObservedTimestamp, then the export time when both are unset.
func TestNxRecordFromLogRecord_TimestampFallback(t *testing.T) {
	eventTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	observedTime := time.Date(2026, 12, 1, 10, 0, 5, 0, time.UTC)
	exportTime := time.Date(2026, 12, 1, 10, 0, 9, 0, time.UTC)

	origNow := now
	now = func() time.Time { return exportTime }
	t.Cleanup(func() { now = origNow })

	tests := []struct {
		name      string
		timestamp time.Time
		observed  time.Time
		want      time.Time
	}{
		{name: "Timestamp set wins", timestamp: eventTime, observed: observedTime, want: eventTime},
		{name: "Timestamp unset falls back to ObservedTimestamp", observed: observedTime, want: observedTime},
		{name: "both unset fall back to export time", want: exportTime},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lr := plog.NewLogRecord()
			lr.Body().SetStr("test body")
			if !tt.timestamp.IsZero() {
				lr.SetTimestamp(pcommon.NewTimestampFromTime(tt.timestamp))
			}
			if !tt.observed.IsZero() {
				lr.SetObservedTimestamp(pcommon.NewTimestampFromTime(tt.observed))
			}

			_, payload := nxRecordFromLogRecord(lr, resourceDimensions{})

			var got nobex.TimestampValue
			for _, f := range payload.Fields {
				if f.Key == keyTimestamp {
					var ok bool
					got, ok = f.Value.(nobex.TimestampValue)
					require.True(t, ok, "timestamp field is not a TimestampValue")
				}
			}
			require.True(t, tt.want.Equal(got.V), "timestamp = %v, want %v", got.V, tt.want)
		})
	}
}

func newWriter(t *testing.T) *birb.IRBWriter {
	dtTenant, err := tenant.New("tst12345")
	require.NoError(t, err)

	writer, err := birb.NewIRBWriter(birb.IngestRecordBatchMetadata{
		Tenant:          dtTenant,
		RecordType:      birb.IngestDomainTypeLogsGeneric,
		IngestSource:    "test",
		BatchUUID:       uuid.New(),
		BatchProperties: make(map[string]birb.BatchProperty),
	})
	require.NoError(t, err)

	return writer
}

// TestNxRecordFromLogRecord_DropsLogRecordOriginal covers reservedPayloadKeys:
// the log line is exported as content only, never twice.
func TestNxRecordFromLogRecord_DropsLogRecordOriginal(t *testing.T) {
	const line = "hello world"

	logs := plog.NewLogs()
	sl := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	lr := sl.LogRecords().AppendEmpty()
	lr.Body().SetStr(line)
	lr.Attributes().PutStr(keyLogRecordOriginal, line)
	lr.Attributes().PutStr("host", "node-1")

	_, payload := nxRecordFromLogRecord(lr, resourceDimensions{})

	content, ok := payloadStrField(t, payload.Fields, keyContent)
	require.True(t, ok, "content field missing")
	require.Equal(t, line, content)

	_, ok = payloadStrField(t, payload.Fields, keyLogRecordOriginal)
	require.False(t, ok, "%s must not reach the payload", keyLogRecordOriginal)

	// Unrelated attributes still ride along.
	host, ok := payloadStrField(t, payload.Fields, "host")
	require.True(t, ok)
	require.Equal(t, "node-1", host)
}
