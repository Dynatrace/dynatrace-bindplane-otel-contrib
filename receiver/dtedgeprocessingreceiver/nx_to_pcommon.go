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
	"encoding/binary"
	"fmt"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// convertValue maps any nobex.NxRef onto its pcommon.Value equivalent. See
// [convertValueInto] for the mapping; prefer that when a destination value
// already exists, since it avoids building a standalone value and copying it.
func convertValue(r *nobex.NxRef) pcommon.Value {
	val := pcommon.NewValueEmpty()
	convertValueInto(r, val)
	return val
}

// convertValueInto maps any nobex.NxRef onto its pcommon.Value equivalent and
// writes it into dst, which is expected to be empty (e.g. from Map.PutEmpty
// or Slice.AppendEmpty).
//
// OTel attribute values only have a handful of native kinds (string, int,
// double, bool, bytes, map, slice), so nobex types with no direct counterpart
// are rendered onto the closest self-describing shape:
//   - temporal, address and identifier scalars become strings,
//   - composite scalars (timeframe, geopoint, summary stats, smartscape id)
//     become maps keyed by their components,
//   - a pair becomes a two-element slice.
//
// Unknown or null values leave dst empty.
func convertValueInto(r *nobex.NxRef, dst pcommon.Value) {
	switch r.Type() {
	case nobex.TypeNull:
		// leave dst empty
	case nobex.TypeBool:
		dst.SetBool(r.Bool())
	case nobex.TypeInt:
		dst.SetInt(int64(r.Int()))
	case nobex.TypeLong:
		dst.SetInt(r.Long())
	case nobex.TypeDouble:
		dst.SetDouble(r.Double())
	case nobex.TypeTimestamp:
		dst.SetInt(r.Timestamp().UnixNano())
	case nobex.TypeDuration:
		dst.SetInt(r.Duration().Nanoseconds())
	case nobex.TypeTimeframe:
		convertTimeframeValue(r).CopyTo(dst)
	case nobex.TypeGeopoint:
		convertGeopointValue(r).CopyTo(dst)
	case nobex.TypeIPv4:
		dst.SetStr(r.IPv4().String())
	case nobex.TypeIPv6:
		dst.SetStr(r.IPv6().String())
	case nobex.TypeSummaryStats:
		convertSummaryStatsValue(r).CopyTo(dst)
	case nobex.TypeID64:
		dst.SetStr(fmt.Sprintf("%016x", r.ID64()))
	case nobex.TypeID128:
		hi, lo := r.ID128()
		dst.SetStr(fmt.Sprintf("%016x%016x", hi, lo))
	case nobex.TypeString:
		dst.SetStr(r.Str())
	case nobex.TypeBlob:
		convertBlobValue(r).CopyTo(dst)
	case nobex.TypeIntArray:
		convertIntArrayToValue(r).CopyTo(dst)
	case nobex.TypeSmartscapeID:
		convertSmartscapeIDValue(r).CopyTo(dst)
	case nobex.TypeArray:
		convertArrayInto(r, dst.SetEmptySlice())
	case nobex.TypeObject:
		convertObjectInto(r, dst.SetEmptyMap())
	case nobex.TypeMap:
		convertMapInto(r, dst.SetEmptyMap())
	case nobex.TypePair:
		convertPairValue(r).CopyTo(dst)
	default:
		// leave dst empty
	}
}

// ConvertObjectValue converts a nobex object ref into a pcommon.Map, recursively
// converting each field value. Insertion order is preserved.
func ConvertObjectValue(r *nobex.NxRef) pcommon.Map {
	m := pcommon.NewMap()
	convertObjectInto(r, m)
	return m
}

// convertObjectInto converts a nobex object ref into m, recursively converting
// each field value directly into its map slot. Insertion order is preserved.
func convertObjectInto(r *nobex.NxRef, m pcommon.Map) {
	m.EnsureCapacity(r.Count())
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			break
		}

		key := it.Key()
		convertValueInto(it.Value(), m.PutEmpty(key))
	}
}

// convertMapValue converts a nobex map ref into a pcommon.Map. See
// [convertMapInto].
func convertMapValue(r *nobex.NxRef) pcommon.Map {
	m := pcommon.NewMap()
	convertMapInto(r, m)
	return m
}

// convertMapInto converts a nobex map ref into m. Because pcommon map keys
// must be strings, each nobex key is rendered via its string representation.
//
// The key ref is converted before the value ref to avoid depth-slot conflicts:
// the key lives at depth+1 and the value at depth+2; iterating a container key
// would overwrite the value's ref slot.
func convertMapInto(r *nobex.NxRef, m pcommon.Map) {
	m.EnsureCapacity(r.Count())
	for it := r.Map(); it.HasNext(); {
		if err := it.Next(); err != nil {
			break
		}
		keyAsString := convertValue(it.Key()).AsString()
		convertValueInto(it.Value(), m.PutEmpty(keyAsString))
	}
}

// convertArrayValue converts a nobex array ref into a pcommon.Slice. See
// [convertArrayInto].
func convertArrayValue(r *nobex.NxRef) pcommon.Slice {
	slice := pcommon.NewSlice()
	convertArrayInto(r, slice)
	return slice
}

// convertArrayInto converts a nobex array ref into slice, recursively
// converting each element in order.
func convertArrayInto(r *nobex.NxRef, slice pcommon.Slice) {
	slice.EnsureCapacity(r.Count())
	for it := r.Array(); it.HasNext(); {
		if err := it.Next(); err != nil {
			break
		}
		convertValueInto(it.Value(), slice.AppendEmpty())
	}
}

// convertIntArrayToValue converts a nobex int array ref into a pcommon.Value of
// slice type, since pcommon.Value has no dedicated int-slice kind.
func convertIntArrayToValue(r *nobex.NxRef) pcommon.Value {
	arr := r.IntArray()
	val := pcommon.NewValueSlice()
	slice := val.Slice()
	slice.EnsureCapacity(len(arr))
	for _, i := range arr {
		slice.AppendEmpty().SetInt(int64(i))
	}
	return val
}

// convertBlobValue converts a nobex blob ref into a pcommon.Value of bytes type.
func convertBlobValue(r *nobex.NxRef) pcommon.Value {
	val := pcommon.NewValueBytes()
	val.Bytes().FromRaw(r.Bytes())
	return val
}

// convertTimeframeValue converts a nobex timeframe ref into a map with "start"
// and "end" RFC 3339 timestamps.
func convertTimeframeValue(r *nobex.NxRef) pcommon.Value {
	start, end := r.Timeframe()
	val := pcommon.NewValueMap()
	m := val.Map()
	m.PutStr("type", "timeframe")
	m.PutStr("start", start.Format(time.RFC3339Nano))
	m.PutStr("end", end.Format(time.RFC3339Nano))
	return val
}

// convertGeopointValue converts a nobex geopoint ref into a map with "lat" and
// "lon" doubles.
func convertGeopointValue(r *nobex.NxRef) pcommon.Value {
	lat, lon := r.Geopoint()
	val := pcommon.NewValueMap()
	m := val.Map()
	m.PutStr("type", "geopoint")
	m.PutDouble("lat", lat)
	m.PutDouble("lon", lon)
	return val
}

// convertSummaryStatsValue converts a nobex summary-stats ref into a map
// with "min", "max", "sum" and "count" entries.
func convertSummaryStatsValue(r *nobex.NxRef) pcommon.Value {
	minVal, maxVal, sum, count := r.SummaryStats()
	val := pcommon.NewValueMap()
	m := val.Map()
	m.PutStr("type", "summary_stats")
	m.PutDouble("min", minVal)
	m.PutDouble("max", maxVal)
	m.PutDouble("sum", sum)
	m.PutInt("count", count)
	return val
}

// convertSmartscapeIDValue converts a nobex smartscape id ref into a map holding
// its "numeric" and "string" components. The wire layout stores the numeric
// identifier as a little-endian int64 in the last 8 bytes; the string part
// fills everything before it.
func convertSmartscapeIDValue(r *nobex.NxRef) pcommon.Value {
	b := r.SmartscapeID()
	var numeric int64
	var stringPart string
	if len(b) >= 8 {
		numeric = int64(binary.LittleEndian.Uint64(b[len(b)-8:]))
		stringPart = string(b[:len(b)-8])
	}
	val := pcommon.NewValueMap()
	m := val.Map()
	m.PutStr("type", "smartscape_id")
	m.PutInt("numeric", numeric)
	m.PutStr("string", stringPart)
	return val
}

// convertPairValue converts a nobex pair ref into a two-element slice holding
// the converted left and right values.
//
// The pair is read twice: first to convert the left value (which may consume
// the right ref slot if left is a container), then again to restore the right
// ref before converting it.
func convertPairValue(r *nobex.NxRef) pcommon.Value {
	val := pcommon.NewValueSlice()
	slice := val.Slice()
	slice.EnsureCapacity(2)

	left, _, err := r.Pair()
	if err != nil {
		return pcommon.NewValueEmpty()
	}
	leftVal := convertValue(left)

	// Re-read the pair: if left was a container type, iterating it consumed
	// the right ref slot (depth+2). Calling Pair() again restores it.
	_, right, err := r.Pair()
	if err != nil {
		return pcommon.NewValueEmpty()
	}

	leftVal.CopyTo(slice.AppendEmpty())
	convertValue(right).CopyTo(slice.AppendEmpty())
	return val
}
