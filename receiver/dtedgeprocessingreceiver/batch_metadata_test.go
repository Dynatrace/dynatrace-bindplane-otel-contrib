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
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

func TestCopyBatchMetadata_CopiesFields(t *testing.T) {
	// Given
	dtTenant, _ := tenant.New("acme")
	batchMetadata := birb.IngestRecordBatchMetadata{
		RecordType:      birb.IngestDomainTypeLogsGeneric,
		Tenant:          dtTenant,
		IngestSource:    "my-source",
		BatchProperties: nil,
		BatchUUID:       [16]byte{},
	}

	dest := pcommon.NewMap()

	// When
	copyBatchMetadata(&batchMetadata, dest)

	// Then
	tenant, ok := dest.Get(birb.MetadataKeyTenant)
	require.True(t, ok)
	require.Equal(t, "acme", tenant.Str())

	src, ok := dest.Get(birb.MetadataKeyIngestSource)
	require.True(t, ok)
	require.Equal(t, "my-source", src.Str())

	idt, ok := dest.Get(birb.MetadataKeyIngestDomainType)
	require.True(t, ok)
	require.Equal(t, int64(birb.IngestDomainTypeLogsGeneric), idt.Int())
}
