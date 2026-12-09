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
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// DtBatchUUID key for IRB metadata in the dt.system.metadata attributes map
const DtBatchUUID = "dt.batch.uuid"

// populateBatchScopeAttributes stamps the two sub-maps that describe the
// source IRB — dt.system.batch_header and dt.system.batch_metadata — onto
// the given scope's attribute map.
func populateBatchScopeAttributes(scopeAttrs pcommon.Map, numberOfRecords int, irbReader *birb.IRBReader) {
	headerV2 := irbReader.HeaderV2()

	batchHeaderMap := scopeAttrs.PutEmptyMap(DtSystemBatchHeader)
	batchHeaderMap.PutInt(BatchRecords, int64(numberOfRecords))
	batchHeaderMap.PutInt(BatchVersion, int64(irbReader.Header.BatchVersion()))
	batchHeaderMap.PutInt(BatchOriginTimestamp, headerV2.OriginTimestamp)
	batchHeaderMap.PutInt(BatchPreviousCheckpoint, int64(headerV2.PreviousCheckpoint))
	batchHeaderMap.PutInt(BatchPreviousCheckpointTimestamp, headerV2.PreviousCheckpointTimestamp)

	batchMetadataMap := scopeAttrs.PutEmptyMap(DtSystemBatchMetadata)
	copyBatchMetadata(&irbReader.Metadata, batchMetadataMap)
}

// copyBatchMetadata copies the IRB batch metadata (tenant, ingest source, domain
// type, batch UUID and batch properties) into the destination pcommon.Map.
func copyBatchMetadata(batchMetadata *birb.IngestRecordBatchMetadata, destination pcommon.Map) {
	destination.PutStr(birb.MetadataKeyTenant, batchMetadata.Tenant.UUID())
	destination.PutStr(birb.MetadataKeyIngestSource, batchMetadata.IngestSource)
	destination.PutInt(birb.MetadataKeyIngestDomainType, int64(batchMetadata.RecordType))
	destination.PutEmptyBytes(DtBatchUUID).FromRaw(batchMetadata.BatchUUID[:])

	propertiesMap := destination.PutEmptyMap(birb.MetadataKeyBatchProperties)
	for key, value := range batchMetadata.BatchProperties {
		switch value.Kind {
		case birb.BatchPropertyKindString:
			propertiesMap.PutStr(key, value.Str)
		case birb.BatchPropertyKindInt:
			propertiesMap.PutInt(key, int64(value.Int))
		}
	}
}
