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
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"
)

// convertLogsBatch converts the records of one decompressed IRB into plog.Logs.
//
// The batch metadata becomes the resource attributes (plus a RecordCount and
// the ingest source); every record thereafter is read as a (metadata, payload)
// object pair from the deserializer. Each record's metadata becomes the log
// record's attributes and its payload becomes the body map. Records missing a
// mandatory field (timestamp, trace id, span id) are logged and skipped; a
// structural read error that leaves the parser inconsistent aborts the batch
// and returns an error.
//
// Records are materialized into pdata before advancing the deserializer, since
// NxRefDeserializer reuses one ref per depth and the next read invalidates the
// previous ref.
func convertLogsBatch(numberOfRecords int, irbReader *birb.IRBReader, logger *zap.Logger) (*plog.Logs, error) {
	logs := plog.NewLogs()
	resourceLogs := logs.ResourceLogs().AppendEmpty()

	// scope level
	scopeLogs := resourceLogs.ScopeLogs().AppendEmpty()
	populateBatchScopeAttributes(scopeLogs.Scope().Attributes(), numberOfRecords, irbReader)

	observedTime := pcommon.NewTimestampFromTime(time.Now())

	for irbReader.HasNext() {
		recordMetadata, err := readRecordMetadata(irbReader)
		if err != nil {
			logger.Debug("Failed to read next metadata object", zap.Error(err))
			return nil, err // inconsistent state -> so we abort
		}

		payloadNxRef, err := irbReader.Next() // record payload
		if err != nil {
			logger.Debug("Failed to read next payload object", zap.Error(err))
			return nil, err // inconsistent state -> so we abort
		}

		timestamp, err := extractTimestamp(payloadNxRef)
		if err != nil {
			logger.Debug("Failed to extract timestamp", zap.Error(err))
			continue // skip this record, but keep processing the rest
		}

		content, err := extractContent(payloadNxRef)
		if err != nil {
			logger.Debug("Failed to extract content", zap.Error(err))
			continue // skip this record, but keep processing the rest
		}

		createLogRecord(scopeLogs, *timestamp, content, observedTime, recordMetadata, payloadNxRef)
	}

	return &logs, nil
}

// createLogRecord appends one log record to scopeLogs. It sets the event and
// observed timestamps, derives severity from the payload's log level, copies
// the trace and span ids from the payload, and uses the payload's Content field
// as the body (preserved under log.record.original). All remaining payload
// fields become record attributes, and the record metadata is nested under the
// dt.system.metadata attribute. recordMetadata is moved into the record and is
// empty afterwards.
func createLogRecord(scopeLogs plog.ScopeLogs, timestamp pcommon.Timestamp, content string, observedTime pcommon.Timestamp, recordMetadata *pcommon.Map, payloadNxRef *nobex.NxRef) {
	recordPayload := ConvertObjectValue(payloadNxRef)

	logRecord := scopeLogs.LogRecords().AppendEmpty()

	// timestamps
	logRecord.SetTimestamp(timestamp)
	logRecord.SetObservedTimestamp(observedTime)

	// log level
	logLevel := extractLogLevel(payloadNxRef)
	logRecord.SetSeverityText(logLevel)
	logRecord.SetSeverityNumber(toSeverityNumber(logLevel))

	// set trace and span ids
	if traceID := extractTraceID(payloadNxRef); traceID != nil {
		logRecord.SetTraceID(*traceID)
	}

	if spanID := extractSpanID(payloadNxRef); spanID != nil {
		logRecord.SetSpanID(*spanID)
	}

	// remove fields that we don't want to have duplicated. Removing before
	// adding frees capacity in the payload map, so the two attributes added
	// below don't force it to grow.
	recordPayload.Remove(Content)   // no need to put it onto the attributes again when it's already in the body
	recordPayload.Remove(Timestamp) // already part of the plog.LogRecord itself
	recordPayload.Remove(TraceID)   // already part of the plog.LogRecord itself
	recordPayload.Remove(SpanID)    // already part of the plog.LogRecord itself
	recordPayload.Remove(Loglevel)  // already part of the plog.LogRecord itself

	// handle the actual log line
	recordPayload.PutStr(LogRecordOriginal, content)
	logRecord.Body().SetStr(content)

	// Move all other record payload fields to the attributes. Both maps are
	// built for this record only, so moving avoids a deep copy.
	recordPayload.MoveTo(logRecord.Attributes())

	// Move record metadata fields
	metadataMap := logRecord.Attributes().PutEmptyMap(DtSystemRecordMetadata)
	recordMetadata.MoveTo(metadataMap)
}

// readRecordMetadata reads the next value as a record's metadata object and
// materializes it into a pcommon.Map. The map is converted before the caller
// advances the deserializer, since NxRefDeserializer reuses one ref per depth
// and the next read would overwrite it.
func readRecordMetadata(irbReader *birb.IRBReader) (*pcommon.Map, error) {
	nxRef, err := irbReader.Next() // record metadata
	if err != nil {
		return nil, err
	}

	// Extract mandatory fields and convert the full metadata map BEFORE
	// the next Next() call, which reuses refs[0] and would overwrite metaRef.
	recordMetadata := ConvertObjectValue(nxRef)
	return &recordMetadata, nil
}
