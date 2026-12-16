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
	"errors"
	"fmt"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

const (
	// DtSystemBatchHeader container for all header fields inside log scope attributes
	DtSystemBatchHeader = "dt.system.batch_header"
	// DtSystemBatchMetadata container for all metadata fields inside log scope attributes
	DtSystemBatchMetadata = "dt.system.batch_metadata"
	// DtSystemRecordMetadata container for all metadata fields inside log record attributes
	DtSystemRecordMetadata = "dt.system.record_metadata"
)

// Batch header keys
const (
	// BatchVersion key for the IRB version byte of the IRB header
	BatchVersion = "version"
	// BatchRecords key for the total number of records in the input IRB
	BatchRecords = "records"
	// BatchOriginTimestamp key for the origin timestamp of the IRB header
	BatchOriginTimestamp = "origin_timestamp"
	// BatchPreviousCheckpoint key for the previous checkpoint of the IRB header
	BatchPreviousCheckpoint = "previous_checkpoint"
	// BatchPreviousCheckpointTimestamp key for the previous checkpoint timestamp of the IRB header
	BatchPreviousCheckpointTimestamp = "previous_checkpoint_timestamp"
)

// Common record keys are the NobeX field names read from a record's metadata and payload objects.
const (
	// Timestamp is the record's event time (nanoseconds or a NobeX timestamp).
	Timestamp = "timestamp"
	// TraceID is the 128-bit trace identifier in the metadata object.
	TraceID = "trace_id"
	// SpanID is the 64-bit span identifier in the metadata object.
	SpanID = "span_id"
)

// extractTimestamp resolves the record timestamp from the given NxRef object.
// Returns (nil, nil) when the Timestamp field is absent.
// Returns (*pcommon.Timestamp, nil) on success.
// Returns (nil, error) when the field exists but carries an unsupported type.
func extractTimestamp(r *nobex.NxRef) (*pcommon.Timestamp, error) {
	ref, found := r.Get(Timestamp)
	if !found {
		return nil, errors.New("timestamp not found")
	}

	var ts pcommon.Timestamp
	switch ref.Type() {
	case nobex.TypeLong:
		ts = pcommon.Timestamp(ref.Long())
	case nobex.TypeTimestamp:
		ts = pcommon.NewTimestampFromTime(ref.Timestamp())
	default:
		return nil, fmt.Errorf("invalid timestamp type %d", ref.Type())
	}
	return &ts, nil
}

// extractTraceID reads the metadata's TraceID field and assembles a 16-byte
// pcommon.TraceID from the nobex 128-bit id (Hi and Lo halves written
// little-endian). It returns an error when the field is missing.
func extractTraceID(metadata *nobex.NxRef) *pcommon.TraceID {
	ref, found := metadata.Get(TraceID)
	if !found {
		return nil
	}

	hi, lo := ref.ID128()
	traceID := make([]byte, 16)
	binary.LittleEndian.PutUint64(traceID, hi)
	binary.LittleEndian.PutUint64(traceID[8:], lo)

	pcommonTraceID := pcommon.TraceID(traceID)
	return &pcommonTraceID
}

// extractSpanID reads the metadata's SpanID field and assembles an 8-byte
// pcommon.SpanID from the nobex 64-bit id (written little-endian). It returns
// an error when the field is missing.
func extractSpanID(metadata *nobex.NxRef) *pcommon.SpanID {
	ref, found := metadata.Get(SpanID)
	if !found {
		return nil
	}

	spanID := make([]byte, 8)
	binary.LittleEndian.PutUint64(spanID, ref.ID64())

	pcommonSpanID := pcommon.SpanID(spanID)
	return &pcommonSpanID
}
