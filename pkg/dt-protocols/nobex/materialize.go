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

package nobex

import "strings"

// Materialize returns a deep copy of v that holds no references to any
// parsed source buffer. After materializing, the []byte passed to [NewNxDeserializer]
// can be discarded or reused.
//
// Scalars (NullValue, BoolValue, IntValue, LongValue, DoubleValue, etc.)
// are value types and are returned unchanged. Lazy containers
// ([ArrayValue], [ObjectValue], [MapValue] returned by [NxDeserializer.Next]) are
// decoded eagerly into their slice-backed form. Zero-copy strings, blobs,
// and SmartscapeIDs are duplicated so the result is fully independent.
func Materialize(v Value) Value {
	switch val := v.(type) {
	case StringValue:
		return StringValue{V: strings.Clone(val.V)}
	case BlobValue:
		if len(val.V) == 0 {
			return BlobValue{V: []byte{}}
		}
		b := make([]byte, len(val.V))
		copy(b, val.V)
		return BlobValue{V: b}
	case SmartscapeIDValue:
		if len(val.V) == 0 {
			return SmartscapeIDValue{V: []byte{}}
		}
		b := make([]byte, len(val.V))
		copy(b, val.V)
		return SmartscapeIDValue{V: b}
	case ArrayValue:
		elems := make([]Value, 0, val.capacityHint())
		for elem := range val.All() {
			elems = append(elems, Materialize(elem))
		}
		return ArrayValue{Elements: elems}
	case ObjectValue:
		fields := make([]Field, 0, val.capacityHint())
		for k, fv := range val.All() {
			fields = append(fields, Field{Key: strings.Clone(k), Value: Materialize(fv)})
		}
		return ObjectValue{Fields: fields}
	case MapValue:
		entries := make([]MapEntry, 0, val.capacityHint())
		for k, mv := range val.All() {
			entries = append(entries, MapEntry{Key: Materialize(k), Value: Materialize(mv)})
		}
		return MapValue{Entries: entries, KeyType: val.KeyType}
	case PairValue:
		return PairValue{Left: Materialize(val.Left), Right: Materialize(val.Right)}
	default:
		// NullValue, BoolValue, IntValue, LongValue, DoubleValue,
		// TimestampValue, DurationValue, TimeframeValue, GeopointValue,
		// IPv4Value, IPv6Value, SummaryStatsValue, ID64Value, ID128Value,
		// IntArrayValue — all value types, no buffer references.
		return v
	}
}

// lazyCapacityHint returns how many elements to reserve room for when
// materializing a container. The element count of a lazy container comes from
// the wire and cannot be trusted: a few bytes can claim millions of elements.
// A container never holds more elements than it has bytes, so its body length
// is the ceiling; the slice grows normally past the hint if the data is real.
func lazyCapacityHint(count, bodyBytes int) int {
	if bodyBytes < 0 {
		return 0
	}
	return min(count, bodyBytes)
}

func (a ArrayValue) capacityHint() int {
	if a.buf == nil {
		return len(a.Elements)
	}
	return lazyCapacityHint(a.count, a.end-a.start)
}

func (o ObjectValue) capacityHint() int {
	if o.buf == nil {
		return len(o.Fields)
	}
	return lazyCapacityHint(o.count, o.end-o.start)
}

func (m MapValue) capacityHint() int {
	if m.buf == nil {
		return len(m.Entries)
	}
	return lazyCapacityHint(m.count, m.end-m.start)
}
