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
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// getMap retrieves the sub-map stored at key inside p, returning an empty
// pcommon.Map when the key is absent or holds a non-map value.
func getMap(p pcommon.Map, key string) pcommon.Map {
	value, found := p.Get(key)
	if !found {
		return pcommon.NewMap()
	}
	return value.Map()
}

// ingestDomainKV returns the configuration dimension describing an IRB's ingest
// domain type (e.g. configuration="logs"). It mirrors the receiver's dimensions
// so both ends of the pipeline can be compared on the same axes.
func ingestDomainKV(idt birb.IngestDomainType) attribute.KeyValue {
	return attribute.String("configuration", idt.Table())
}

// ingestDomainAttrs wraps ingestDomainKV as a metric measurement option.
func ingestDomainAttrs(idt birb.IngestDomainType) metric.MeasurementOption {
	return metric.WithAttributes(ingestDomainKV(idt))
}
