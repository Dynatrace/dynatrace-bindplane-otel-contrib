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
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// nxValueFromPValue maps a pcommon.Value onto its closest nobex.Value. It is the
// write-side inverse of the receiver's convertValue.
//
// The receiver flattens the richer nobex scalar types (timestamp, duration,
// ipv4/6, ids, …) onto the handful of native OTel attribute kinds, so that
// detail is already gone by the time a value reaches the exporter. The reverse
// mapping therefore only has to cover the native kinds; each is emitted as the
// plainest nobex type that carries it losslessly.
func nxValueFromPValue(v pcommon.Value) nobex.Value {
	switch v.Type() {
	case pcommon.ValueTypeEmpty:
		return nobex.NullValue{}
	case pcommon.ValueTypeStr:
		return nobex.StringValue{V: v.Str()}
	case pcommon.ValueTypeBool:
		return nobex.BoolValue{V: v.Bool()}
	case pcommon.ValueTypeInt:
		return nobex.LongValue{V: v.Int()}
	case pcommon.ValueTypeDouble:
		return nobex.DoubleValue{V: v.Double()}
	case pcommon.ValueTypeBytes:
		return nobex.BlobValue{V: v.Bytes().AsRaw()}
	case pcommon.ValueTypeMap:
		return nxObjectFromPMap(v.Map())
	case pcommon.ValueTypeSlice:
		return nxArrayFromPSlice(v.Slice())
	default:
		return nobex.NullValue{}
	}
}

// nxObjectFromPMap converts a pcommon.Map into a nobex object, preserving
// insertion order.
func nxObjectFromPMap(m pcommon.Map) nobex.ObjectValue {
	fields := make([]nobex.Field, 0, m.Len())
	for k, v := range m.All() {
		fields = append(fields, nobex.Field{Key: k, Value: nxValueFromPValue(v)})
	}
	return nobex.ObjectValue{Fields: fields}
}

// nxArrayFromPSlice converts a pcommon.Slice into a nobex array, preserving
// element order.
func nxArrayFromPSlice(s pcommon.Slice) nobex.ArrayValue {
	elements := make([]nobex.Value, 0, s.Len())
	for i := 0; i < s.Len(); i++ {
		elements = append(elements, nxValueFromPValue(s.At(i)))
	}
	return nobex.ArrayValue{Elements: elements}
}
