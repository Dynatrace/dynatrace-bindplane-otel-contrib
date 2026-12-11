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
	"fmt"
	"strings"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

// ingestSource is the originating source stamped on every IRB this exporter produces. In case the pdata object does
// not provide the ingest source we use this as fallback
const fallbackIngestSourceLogs = "/api/v2/otlp/v1/logs"

// Record field keys. These are the NobeX field names the receiver reads back
// out of a record's payload and metadata objects; keeping them identical makes
// the exporter the write-side inverse of the receiver.
const (
	// keyTimestamp holds the record's event time.
	keyTimestamp = "timestamp"
	// keyContent holds the log body/message.
	keyContent = "content"
	// keyLoglevel holds the severity text.
	keyLoglevel = "loglevel"
	// keyTraceID holds the 128-bit trace identifier.
	keyTraceID = "trace_id"
	// keySpanID holds the 64-bit span identifier.
	keySpanID = "span_id"
	// keyLogRecordOriginal duplicates the body, so it is dropped.
	keyLogRecordOriginal = "log.record.original"
)

const (
	keyStatus         = "status"
	keyLevel          = "level"
	keySeverity       = "severity"
	keySyslogSeverity = "syslog.severity"
)

// reservedPayloadKeys are attribute keys skipped when the remaining
// attributes are folded into the payload object: either a first-class
// LogRecord field already represents them, or they are dropped outright.
var reservedPayloadKeys = map[string]struct{}{
	DtSystemRecordMetadata: {},
	keyTimestamp:           {},
	keyContent:             {},
	keyLoglevel:            {},
	keyStatus:              {},
	keyTraceID:             {},
	keySpanID:              {},
	keyLogRecordOriginal:   {},
}

// isReservedLogResourceKey reports whether a resource attribute key must not be
// copied into a log record: it is represented by a first-class field or dropped
// outright (reservedPayloadKeys), or it lives in a reserved namespace.
//
// It is applied to resource attributes only.
func isReservedLogResourceKey(key string) bool {
	if _, reserved := reservedPayloadKeys[key]; reserved {
		return true
	}
	return strings.HasPrefix(key, dtSystemPrefix) || strings.HasPrefix(key, dtTempPrefix)
}

// createLogIRB converts one plog.ScopeLogs into IRB regions for the given
// tenant. Every log record becomes one ingest record (a metadata/payload
// object pair) in a batch whose metadata declares the logs::generic domain.
func createLogIRB(
	writer *birb.IRBWriter,
	dtTenant tenant.Tenant,
	scopeLogs plog.ScopeLogs,
	bpMetadata map[string]string,
	resDims resourceDimensions,
) ([]birb.CompressedBatch, error) {
	md, header := buildIRBMetadataForScope(
		birb.IngestDomainTypeLogsGeneric,
		dtTenant,
		scopeLogs.Scope().Attributes(),
		fallbackIngestSourceLogs,
		bpMetadata,
	)
	if err := writer.Reset(md, birb.WithIRBWriterHeader(header)); err != nil {
		return nil, fmt.Errorf("reset IRB writer for log scope: %w", err)
	}

	records := scopeLogs.LogRecords()
	for i := 0; i < records.Len(); i++ {
		metadata, payload := nxRecordFromLogRecord(records.At(i), resDims)
		if err := writer.AddRecord(metadata, payload); err != nil {
			return nil, fmt.Errorf("add log record %d: %w", i, err)
		}
	}

	batches, err := writer.Finish()
	if err != nil {
		return nil, fmt.Errorf("finish IRB: %w", err)
	}
	return batches, nil
}

// now is the clock used for the last-resort record timestamp. Tests replace it.
var now = time.Now

// logRecordTime returns the record's event time. Following the OTel log data
// model, an unset Timestamp falls back to ObservedTimestamp; when both are
// unset the export time is used, approximating the ingest time. Without the
// fallback an unset time is exported as 1970-01-01 and dropped downstream by
// the timestamp age validation.
func logRecordTime(logRecord plog.LogRecord) time.Time {
	if ts := logRecord.Timestamp(); ts != 0 {
		return ts.AsTime()
	}
	if ts := logRecord.ObservedTimestamp(); ts != 0 {
		return ts.AsTime()
	}
	return now().UTC()
}

// nxRecordFromLogRecord splits one plog.LogRecord into the (metadata, payload)
// NobeX object pair expected by the IRB writer.
//
// The metadata object is the record's dt.system.record_metadata attribute (an
// empty object when absent). The payload object carries the record body,
// timestamp, severity and trace/span ids as first-class fields, followed by
// every remaining attribute.
func nxRecordFromLogRecord(logRecord plog.LogRecord, resDims resourceDimensions) (metadata, payload nobex.ObjectValue) {
	attrs := logRecord.Attributes()

	if rm, ok := attrs.Get(DtSystemRecordMetadata); ok && rm.Type() == pcommon.ValueTypeMap {
		metadata = nxObjectFromPMap(rm.Map())
	}

	fields := make([]nobex.Field, 0, attrs.Len()+len(reservedPayloadKeys))
	fields = append(fields,
		nobex.Field{Key: keyTimestamp, Value: nobex.TimestampValue{V: logRecordTime(logRecord)}},
		nobex.Field{Key: keyContent, Value: nobex.StringValue{V: logRecord.Body().AsString()}},
	)
	// loglevel priority (see: https://docs.dynatrace.com/docs/shortlink/otel-getstarted-logs-ingest#log-level):
	//   1. SeverityText  - normalized to a canonical level string
	//   2. SeverityNumber - mapped to the canonical level for its range
	//   3. Attribute fallback - searches loglevel/status/severity/level/syslog.severity in order
	// status is always derived from the resulting loglevel.
	var loglevel, status string
	if severity := logRecord.SeverityText(); severity != "" {
		loglevel = normalizeSeverityText(severity)
	} else if severityNumber := logRecord.SeverityNumber(); severityNumber != plog.SeverityNumberUnspecified {
		loglevel = normalizeSeverityNumber(severityNumber)
	} else {
		loglevel = normalizeLogLevelField(attrs)
	}
	status = normalizeStatusField(loglevel)
	fields = append(fields,
		nobex.Field{Key: keyLoglevel, Value: nobex.StringValue{V: loglevel}},
		nobex.Field{Key: keyStatus, Value: nobex.StringValue{V: status}},
	)
	if traceID := logRecord.TraceID(); !traceID.IsEmpty() {
		fields = append(fields, nobex.Field{Key: keyTraceID, Value: nxID128FromTraceID(traceID)})
	}
	if spanID := logRecord.SpanID(); !spanID.IsEmpty() {
		fields = append(fields, nobex.Field{Key: keySpanID, Value: nxID64FromSpanID(spanID)})
	}

	for k, v := range attrs.All() {
		if _, reserved := reservedPayloadKeys[k]; reserved {
			continue
		}
		fields = append(fields, nobex.Field{Key: k, Value: nxValueFromPValue(v)})
	}
	// Resource attributes (when enabled) come last and never override the record's own.
	fields = resDims.appendMissing(fields, attrs)

	payload = nobex.ObjectValue{Fields: fields}
	return metadata, payload
}

// nxID128FromTraceID packs a 16-byte pcommon.TraceID into a NobeX 128-bit id as
// two little-endian halves (Hi then Lo), inverting the receiver's extractTraceID.
func nxID128FromTraceID(traceID pcommon.TraceID) nobex.ID128Value {
	return nobex.ID128Value{
		Hi: binary.LittleEndian.Uint64(traceID[0:8]),
		Lo: binary.LittleEndian.Uint64(traceID[8:16]),
	}
}

// nxID64FromSpanID packs an 8-byte pcommon.SpanID into a NobeX 64-bit id
// (little-endian), inverting the receiver's extractSpanID.
func nxID64FromSpanID(spanID pcommon.SpanID) nobex.ID64Value {
	return nobex.ID64Value{V: binary.LittleEndian.Uint64(spanID[0:8])}
}
