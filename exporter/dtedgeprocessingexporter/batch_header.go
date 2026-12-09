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
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// DtSystemBatchHeader container for all header fields inside log scope attributes
const DtSystemBatchHeader = "dt.system.batch_header"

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

// convertToIngestRecordBatchHeaderV2 extracts batch header fields from the
// dt.system.batch_header scope attribute map and returns a populated
// IngestRecordBatchHeaderV2. Missing fields default to -1 (unknown).
func convertToIngestRecordBatchHeaderV2(scopeAttributes pcommon.Map) birb.IngestRecordBatchHeaderV2 {
	batchHeaderMap := getMap(scopeAttributes, DtSystemBatchHeader)
	return birb.IngestRecordBatchHeaderV2{
		Version:                     2,
		PreviousCheckpoint:          getPreviousCheckpoint(batchHeaderMap),
		OriginTimestamp:             getBatchOriginTimestamp(batchHeaderMap),
		PreviousCheckpointTimestamp: getBatchPreviousCheckpointTimestamp(batchHeaderMap),
	}
}

// getBatchOriginTimestamp returns the origin_timestamp field from a batch
// header map, or -1 if the key is absent.
func getBatchOriginTimestamp(m pcommon.Map) int64 {
	value, found := m.Get(BatchOriginTimestamp)
	if !found {
		return -1
	}
	return value.Int()
}

// getPreviousCheckpoint returns the previous_checkpoint field from a batch
// header map as int16, or -1 if the key is absent.
func getPreviousCheckpoint(m pcommon.Map) int16 {
	value, found := m.Get(BatchPreviousCheckpoint)
	if !found {
		return -1
	}
	return int16(value.Int())
}

// getBatchPreviousCheckpointTimestamp returns the previous_checkpoint_timestamp
// field from a batch header map, or -1 if the key is absent.
func getBatchPreviousCheckpointTimestamp(m pcommon.Map) int64 {
	value, found := m.Get(BatchPreviousCheckpointTimestamp)
	if !found {
		return -1
	}
	return value.Int()
}
