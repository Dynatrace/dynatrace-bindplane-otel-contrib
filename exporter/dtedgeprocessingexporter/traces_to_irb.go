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
	"errors"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// ingestSource is the originating source stamped on every IRB this exporter produces. In case the pdata object does
// not provide the ingest source we use this as fallback
const fallbackIngestSourceTraces = "/api/v2/otlp/v1/traces"

// createSpansIRB converts one ptrace.ScopeSpans into IRB regions for the
// given tenant. Traces conversion is not yet implemented.
func createSpansIRB(_ *birb.IRBWriter, _ tenant.Tenant, _ ptrace.ScopeSpans) ([]birb.CompressedBatch, error) {
	return nil, errors.New("traces exporter not yet implemented")
}
