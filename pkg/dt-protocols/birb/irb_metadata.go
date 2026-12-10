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

package birb

import (
	"fmt"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"go.uber.org/zap"
)

// irb_metadata.go implements the read side of batch metadata deserializer.
//
// Wire-level field keys:
//
//	"idt"     int32   — encoded IngestDomainType (table | subtype<<8)
//	"tenant"  string  — environment ID (e.g. "syn00003")
//	"src"     string  — ingest source name (e.g. "oneagent")
//	"bp"      object  — optional batch-properties sub-object with
//	                    scalar string / integer entries

// Metadata field keys carried on the first NobeX object of an IRB
// payload.
const (
	// MetadataKeyIngestDomainType is the key holding the encoded
	// [IngestDomainType] (int32).
	MetadataKeyIngestDomainType = "idt"
	// MetadataKeyTenant is the key holding the environment ID string.
	MetadataKeyTenant = "tenant"
	// MetadataKeyIngestSource is the key holding the ingest source
	// name string.
	MetadataKeyIngestSource = "src"
	// MetadataKeyBatchProperties is the key holding the optional
	// batch-properties sub-object.
	MetadataKeyBatchProperties = "bp"
)

// IngestRecordBatchMetadata carries the batch-wide metadata read
// from the first NobeX object in the decompressed IRB payload.
//
// BatchUUID is NOT serialized into the metadata object — it is carried
// in the BIRB TOC entry and set by [BulkOfIngestRecordBatch.OpenIRBEntry],
// not by [buildMetadata].
type IngestRecordBatchMetadata struct {
	// RecordType is the encoded (table, subtype) int32 carried on `idt`.
	RecordType IngestDomainType

	// Tenant is the validated ID of the Dynatrace environment. Constructing
	// or reading an IngestRecordBatchMetadata always yields an environment
	// ID whose string form is well-formed.
	Tenant tenant.Tenant

	// IngestSource is the originating source of the batch
	IngestSource string

	// BatchProperties holds the optional `bp` sub-object's scalar
	// fields. Only string and integer properties are exposed here.
	BatchProperties map[string]BatchProperty

	// BatchUUID is the 16-byte UUID that uniquely identifies this batch
	// within the BIRB bulk. It is NOT carried in the NobeX metadata
	// object.
	BatchUUID [16]byte
}

// BatchPropertyKind discriminates the scalar variants of [BatchProperty].
type BatchPropertyKind uint8

const (
	// BatchPropertyKindString is a UTF-8 string property
	BatchPropertyKindString BatchPropertyKind = iota + 1
	// BatchPropertyKindInt is an int32 property
	BatchPropertyKindInt
)

// BatchProperty is one entry inside [IngestRecordBatchMetadata.BatchProperties].
type BatchProperty struct {
	Kind BatchPropertyKind
	// Str is populated when Kind == BatchPropertyKindString.
	Str string
	// Int is populated when Kind == BatchPropertyKindInt.
	Int int32
}

// buildMetadata walks the metadata NxRef (the first NobeX object in the
// decompressed IRB payload) and extracts the four well-known fields
// into a typed Go struct. Unknown fields and non-scalar values are
// silently ignored.
func buildMetadata(r *nobex.NxRef, logger *zap.Logger) (IngestRecordBatchMetadata, error) {
	md := IngestRecordBatchMetadata{}
	if r.Type() != nobex.TypeObject {
		return md, fmt.Errorf("birb: batch metadata is not an object (got %v)", r.Type())
	}
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			return md, fmt.Errorf("birb: read batch metadata field: %w", err)
		}
		v := it.Value()
		switch it.KeyUnsafe() {
		case MetadataKeyIngestDomainType:
			if v.Type() == nobex.TypeInt {
				md.RecordType = IngestDomainType(v.Int())
			}
		case MetadataKeyTenant:
			if v.Type() == nobex.TypeString {
				t, err := tenant.New(v.Str())
				if err != nil {
					logger.Warn(
						"birb: ignoring invalid tenant UUID on batch metadata",
						zap.String("uuid", v.Str()),
						zap.Error(err),
					)
				} else {
					md.Tenant = t
				}
			}
		case MetadataKeyIngestSource:
			if v.Type() == nobex.TypeString {
				md.IngestSource = v.Str()
			}
		case MetadataKeyBatchProperties:
			if v.Type() == nobex.TypeObject {
				md.BatchProperties = readBatchProperties(v, logger)
			}
		}
	}
	return md, nil
}

// readBatchProperties walks the `bp` sub-object's scalar entries.
func readBatchProperties(r *nobex.NxRef, logger *zap.Logger) map[string]BatchProperty {
	props := map[string]BatchProperty{}
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			return props
		}
		key := it.Key()
		v := it.Value()
		switch v.Type() {
		case nobex.TypeString:
			props[key] = BatchProperty{Kind: BatchPropertyKindString, Str: v.Str()}
		case nobex.TypeInt:
			props[key] = BatchProperty{Kind: BatchPropertyKindInt, Int: v.Int()}
		default:
			logger.Warn("birb: ignoring batch property with unsupported value type",
				zap.String("key", key),
				zap.Uint8("nobex_type", uint8(v.Type())),
			)
		}
	}
	return props
}

// writeBatchMetadataObject writes the fixed batch metadata as one NobeX
// object into sser. Field order on the wire is: tenant, idt, src, bp.
func writeBatchMetadataObject(sser *nobex.NxStreamingSerializer, md IngestRecordBatchMetadata) error {
	if err := sser.StartObject(); err != nil {
		return err
	}

	if err := sser.FieldName(MetadataKeyTenant); err != nil {
		return err
	}
	if err := sser.WriteString(md.Tenant.UUID()); err != nil {
		return err
	}

	if err := sser.FieldName(MetadataKeyIngestDomainType); err != nil {
		return err
	}
	if err := sser.WriteInt(int32(md.RecordType)); err != nil {
		return err
	}

	if md.IngestSource == "" {
		return fmt.Errorf("birb: batch metadata missing ingest source")
	}
	if err := sser.FieldName(MetadataKeyIngestSource); err != nil {
		return err
	}
	if err := sser.WriteString(md.IngestSource); err != nil {
		return err
	}

	// bp is always emitted, even when empty.
	if err := sser.FieldName(MetadataKeyBatchProperties); err != nil {
		return err
	}
	if err := writeBatchProperties(sser, md.BatchProperties); err != nil {
		return err
	}

	return sser.EndContainer()
}

// writeBatchProperties emits the `bp` sub-object.
func writeBatchProperties(sser *nobex.NxStreamingSerializer, props map[string]BatchProperty) error {
	if err := sser.StartObject(); err != nil {
		return err
	}
	for k, p := range props {
		if err := sser.FieldName(k); err != nil {
			return err
		}
		switch p.Kind {
		case BatchPropertyKindString:
			if err := sser.WriteString(p.Str); err != nil {
				return err
			}
		case BatchPropertyKindInt:
			if err := sser.WriteInt(p.Int); err != nil {
				return err
			}
		default:
			return fmt.Errorf("birb: batch property %q has unsupported kind %d", k, p.Kind)
		}
	}
	return sser.EndContainer()
}
