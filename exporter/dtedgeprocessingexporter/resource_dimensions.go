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
	"slices"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// resourceDimensions holds the attributes of one pdata resource that are copied
// into every record converted from that resource. The BIRB format has no
// resource level, so this is the only way the identity of the source
// (service.name, service.instance.id, ...) can reach Dynatrace.
//
// It is built once per resource, not per record. The zero value means the
// resource has nothing eligible to copy, and every method is a no-op on it.
// It is passed by value: copying it duplicates only the two slice headers, not
// the fields they point to.
//
// For metrics, [resourceDimensions.withScope] layers the instrumentation
// scope's name, version and attributes on top, once per scope.
//
// Rules, shared by all signals:
//   - a key the record already carries is never overwritten: the record's own
//     attribute wins;
//   - reserved keys are never copied (see [newResourceDimensions]).
type resourceDimensions struct {
	// fields keep the attributes' original types and values. Logs and both
	// metric paths use them as they are.
	fields []nobex.Field
}

// newResourceDimensions selects the attributes of attrs that may become record
// dimensions. reserved reports the keys a record payload reserves for itself
// (first-class fields and the dt.system.* / dt.temp.* namespaces); those are
// skipped. It returns the zero value when nothing is eligible.
func newResourceDimensions(attrs pcommon.Map, reserved func(key string) bool) resourceDimensions {
	if attrs.Len() == 0 {
		return resourceDimensions{}
	}
	var d resourceDimensions
	for k, v := range attrs.All() {
		if reserved(k) {
			continue
		}
		d.fields = append(d.fields, nobex.Field{Key: k, Value: nxValueFromPValue(v)})

	}
	if len(d.fields) == 0 {
		return resourceDimensions{}
	}
	return d
}

// Dimension keys for the instrumentation scope's name and version.
const (
	otelScopeNameKey    = "otel.scope.name"
	otelScopeVersionKey = "otel.scope.version"
)

// withScope returns d extended by the instrumentation scope, so records can be
// told apart by the library that produced them:
//   - the scope's name and version as otel.scope.name and otel.scope.version
//     string dimensions (empty values are not added);
//   - the scope's attributes, selected like resource attributes (reserved
//     keys, including the dt.system.batch_* attributes the receiver puts on
//     the scope, are skipped). A scope attribute wins over the name/version
//     dimension with the same key.
//
// A scope dimension replaces a resource attribute with the same key, and the
// record's own attribute still wins over both, giving the precedence
// data point > scope > resource. d itself is not modified.
func (d resourceDimensions) withScope(scope pcommon.InstrumentationScope) resourceDimensions {
	var builtins resourceDimensions
	for _, s := range [...]struct{ key, value string }{
		{otelScopeNameKey, scope.Name()},
		{otelScopeVersionKey, scope.Version()},
	} {
		if s.value == "" {
			continue
		}
		builtins.fields = append(builtins.fields, nobex.Field{Key: s.key, Value: nobex.StringValue{V: s.value}})
	}
	attrs := newResourceDimensions(scope.Attributes(), isReservedMetricPayloadKey)
	return d.overlay(builtins.overlay(attrs))
}

// overlay returns d with top's fields appended, after removing d's fields
// whose key top also carries. d is not modified.
func (d resourceDimensions) overlay(top resourceDimensions) resourceDimensions {
	if len(top.fields) == 0 {
		return d
	}
	return resourceDimensions{fields: overlayFields(d.fields, top.fields)}
}

func overlayFields(base, top []nobex.Field) []nobex.Field {
	out := make([]nobex.Field, 0, len(base)+len(top))
	for _, f := range base {
		if !slices.ContainsFunc(top, func(t nobex.Field) bool { return t.Key == f.Key }) {
			out = append(out, f)
		}
	}
	return append(out, top...)
}

// appendMissing appends the resource attributes to dst, typed, except those whose
// key the record already carries in record.
func (d resourceDimensions) appendMissing(dst []nobex.Field, record pcommon.Map) []nobex.Field {
	return appendFieldsMissingFrom(dst, d.fields, record)
}

func appendFieldsMissingFrom(dst, src []nobex.Field, record pcommon.Map) []nobex.Field {
	for _, f := range src {
		if _, present := record.Get(f.Key); present {
			continue
		}
		dst = append(dst, f)
	}
	return dst
}
