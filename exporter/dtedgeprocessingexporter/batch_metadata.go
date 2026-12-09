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
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// DtSystemBatchMetadata container for all metadata fields inside log scope attributes
const DtSystemBatchMetadata = "dt.system.batch_metadata"

// DtBatchUUID key for IRB metadata in the dt.system.metadata attributes map
const DtBatchUUID = "dt.batch.uuid"

// Bindplane-supplied keys in the exporter's bp_metadata config map. The
// template that populates bp_metadata may set many more keys; only these are
// forwarded to the IRB.
const (
	bindplaneFleetNameKey         = "fleet.name"
	bindplaneConfigurationNameKey = "configuration.name"
	bindplaneProjectIDKey         = "project.id"
	bindplaneInstanceIDKey        = "instance.id"
)

// On-wire batch-property keys the ingest side uses to route/attribute a batch
// to the Bindplane fleet, configuration, project, and collector instance that
// produced it.
const (
	bindplaneFleetBatchProperty         = "dt.bindplane.fleet"
	bindplaneConfigurationBatchProperty = "dt.bindplane.configuration"
	bindplaneProjectBatchProperty       = "dt.bindplane.project"
	bindplaneInstanceIDBatchProperty    = "dt.bindplane.instance.id"
)

// bindplaneKeyMappings is the fixed src → dst lookup used by
// extractBindplaneBatchProperties.
var bindplaneKeyMappings = [...]struct {
	srcKey, dstProperty string
}{
	{bindplaneFleetNameKey, bindplaneFleetBatchProperty},
	{bindplaneConfigurationNameKey, bindplaneConfigurationBatchProperty},
	{bindplaneProjectIDKey, bindplaneProjectBatchProperty},
	{bindplaneInstanceIDKey, bindplaneInstanceIDBatchProperty},
}

// getBatchMetadata extracts the dt.system.batch_metadata sub-map from the
// given attributes, returning an empty map if the key is absent.
func getBatchMetadata(attributes pcommon.Map) pcommon.Map {
	return getMap(attributes, DtSystemBatchMetadata)
}

// getIngestSource returns the ingest source from the batch metadata map, or
// fallbackIngestSource when the key is absent.
func getIngestSource(batchMetadataMap pcommon.Map, fallbackIngestSource string) string {
	ingestSourceVal, found := batchMetadataMap.Get(birb.MetadataKeyIngestSource)
	if found {
		return ingestSourceVal.AsString()
	}
	return fallbackIngestSource
}

// getBatchUUID returns the dt.batch.uuid from the batch metadata map as a
// [16]byte, or a freshly generated random UUID when the key is absent.
func getBatchUUID(batchMetadataMap pcommon.Map) [16]byte {
	uuidBytes, found := batchMetadataMap.Get(DtBatchUUID)
	if found {
		return [16]byte(uuidBytes.Bytes().AsRaw())
	}
	return birb.RandomUUID()
}

// extractBindplaneBatchProperties selects the Bindplane collector-identity
// entries (fleet.name, configuration.name, project.id, instance.id) from the
// exporter's bp_metadata config map and returns them under their on-wire
// batch-property keys (dt.bindplane.fleet, dt.bindplane.configuration,
// dt.bindplane.project, dt.bindplane.instance.id). Any other keys in bpMetadata are ignored; empty
// values are skipped. Returns nil when no Bindplane keys were present.
func extractBindplaneBatchProperties(bpMetadata map[string]string) map[string]birb.BatchProperty {
	if len(bpMetadata) == 0 {
		return nil
	}
	var props map[string]birb.BatchProperty
	for _, m := range bindplaneKeyMappings {
		v, ok := bpMetadata[m.srcKey]
		if !ok || v == "" {
			continue
		}
		if props == nil {
			props = make(map[string]birb.BatchProperty, len(bindplaneKeyMappings))
		}
		props[m.dstProperty] = birb.BatchProperty{Kind: birb.BatchPropertyKindString, Str: v}
	}
	return props
}

// buildIRBMetadataForScope composes the metadata + header the IRB writer needs
// for one scope, from the scope's own attributes (dt.system.batch_header /
// dt.system.batch_metadata) plus the Bindplane collector-identity properties
// extracted from the exporter-config-provided bpMetadata map.
func buildIRBMetadataForScope(
	recordType birb.IngestDomainType,
	dtTenant tenant.Tenant,
	scopeAttrs pcommon.Map,
	fallbackIngestSource string,
	bpMetadata map[string]string,
) (birb.IngestRecordBatchMetadata, birb.IngestRecordBatchHeader) {
	batchMetadata := getBatchMetadata(scopeAttrs)
	return birb.IngestRecordBatchMetadata{
			RecordType:      recordType,
			Tenant:          dtTenant,
			IngestSource:    getIngestSource(batchMetadata, fallbackIngestSource),
			BatchUUID:       getBatchUUID(batchMetadata),
			BatchProperties: extractBindplaneBatchProperties(bpMetadata),
		},
		convertToIngestRecordBatchHeaderV2(scopeAttrs)
}
