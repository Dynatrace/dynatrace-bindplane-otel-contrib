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
	"net/netip"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

func TestConvertValue(t *testing.T) {
	ts := time.Date(2024, 3, 14, 15, 9, 26, 535000000, time.UTC)
	duration := nobex.DurationValue{V: 90 * time.Minute}

	tests := []struct {
		name     string
		input    nobex.Value
		wantType pcommon.ValueType
		wantRaw  any
	}{
		{"null", nobex.NullValue{}, pcommon.ValueTypeEmpty, nil},
		{"bool", nobex.BoolValue{V: true}, pcommon.ValueTypeBool, true},
		{"int", nobex.IntValue{V: 5}, pcommon.ValueTypeInt, int64(5)},
		{"long", nobex.LongValue{V: 9}, pcommon.ValueTypeInt, int64(9)},
		{"double", nobex.DoubleValue{V: 3.5}, pcommon.ValueTypeDouble, 3.5},
		{"timestamp", nobex.TimestampValue{V: ts}, pcommon.ValueTypeInt, ts.UnixNano()},
		{"duration", duration, pcommon.ValueTypeInt, duration.V.Nanoseconds()},
		{"ipv4", nobex.IPv4Value{V: netip.MustParseAddr("1.2.3.4")}, pcommon.ValueTypeStr, "1.2.3.4"},
		{"ipv6", nobex.IPv6Value{V: netip.MustParseAddr("2001:db8::1")}, pcommon.ValueTypeStr, "2001:db8::1"},
		{"id64", nobex.ID64Value{V: 1}, pcommon.ValueTypeStr, "0000000000000001"},
		{"id128", nobex.ID128Value{Hi: 1, Lo: 2}, pcommon.ValueTypeStr, "00000000000000010000000000000002"},
		{"string", nobex.StringValue{V: "hi"}, pcommon.ValueTypeStr, "hi"},
		{"blob", nobex.BlobValue{V: []byte{1, 2, 3}}, pcommon.ValueTypeBytes, []byte{1, 2, 3}},
		{"int array", nobex.IntArrayValue{V: []int32{1, 2, 3}}, pcommon.ValueTypeSlice, []any{int64(1), int64(2), int64(3)}},
		{
			"timeframe",
			nobex.TimeframeValue{Start: ts, End: ts.Add(time.Hour)},
			pcommon.ValueTypeMap,
			map[string]any{"type": "timeframe", "start": "2024-03-14T15:09:26.535Z", "end": "2024-03-14T16:09:26.535Z"},
		},
		{
			"geopoint",
			nobex.GeopointValue{Lat: 48.2, Lon: 16.3},
			pcommon.ValueTypeMap,
			map[string]any{"type": "geopoint", "lat": 48.2, "lon": 16.3},
		},
		{
			"summary stats",
			nobex.SummaryStatsValue{Min: 1, Max: 10, Sum: 22, Count: 4},
			pcommon.ValueTypeMap,
			map[string]any{"type": "summary_stats", "min": 1.0, "max": 10.0, "sum": 22.0, "count": int64(4)},
		},
		{
			"smartscape id",
			nobex.NewSmartscapeID(42, "host"),
			pcommon.ValueTypeMap,
			map[string]any{"type": "smartscape_id", "numeric": int64(42), "string": "host"},
		},
		{
			"array",
			nobex.ArrayValue{Elements: []nobex.Value{nobex.StringValue{V: "x"}, nobex.BoolValue{V: true}}},
			pcommon.ValueTypeSlice,
			[]any{"x", true},
		},
		{
			"object",
			nobex.ObjectValue{Fields: []nobex.Field{{Key: "k", Value: nobex.IntValue{V: 5}}}},
			pcommon.ValueTypeMap,
			map[string]any{"k": int64(5)},
		},
		{
			"map",
			nobex.MapValue{Entries: []nobex.MapEntry{{Key: nobex.StringValue{V: "k"}, Value: nobex.StringValue{V: "v"}}}},
			pcommon.ValueTypeMap,
			map[string]any{"k": "v"},
		},
		{
			"pair",
			nobex.PairValue{Left: nobex.StringValue{V: "a"}, Right: nobex.IntValue{V: 7}},
			pcommon.ValueTypeSlice,
			[]any{"a", int64(7)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := convertValue(RefFromValue(t, tt.input))
			require.Equal(t, tt.wantType, got.Type())
			require.Equal(t, tt.wantRaw, got.AsRaw())
		})
	}
}

func TestConvertObjectValue_PreservesOrderAndRecurses(t *testing.T) {
	obj := nobex.ObjectValue{Fields: []nobex.Field{
		{Key: "name", Value: nobex.StringValue{V: "svc"}},
		{Key: "count", Value: nobex.LongValue{V: 3}},
		{Key: "nested", Value: nobex.ObjectValue{Fields: []nobex.Field{
			{Key: "inner", Value: nobex.BoolValue{V: true}},
		}}},
	}}

	m := ConvertObjectValue(RefFromValue(t, obj))

	require.Equal(t, map[string]any{
		"name":   "svc",
		"count":  int64(3),
		"nested": map[string]any{"inner": true},
	}, m.AsRaw())

	// Insertion order is preserved.
	var keys []string
	for k := range m.All() {
		keys = append(keys, k)
	}
	require.Equal(t, []string{"name", "count", "nested"}, keys)
}

func TestConvertObjectValue_Empty(t *testing.T) {
	m := ConvertObjectValue(RefFromValue(t, nobex.ObjectValue{}))
	require.Equal(t, 0, m.Len())
}

func TestConvertMapValue_StringKeyed(t *testing.T) {
	mv := nobex.MapValue{Entries: []nobex.MapEntry{
		{Key: nobex.StringValue{V: "s"}, Value: nobex.StringValue{V: "v1"}},
		{Key: nobex.StringValue{V: "t"}, Value: nobex.StringValue{V: "v2"}},
	}}

	m := convertMapValue(RefFromValue(t, mv))

	require.Equal(t, map[string]any{
		"s": "v1",
		"t": "v2",
	}, m.AsRaw())
}

func TestConvertMapValue_IntKeyedStringifiesKeys(t *testing.T) {
	// MAP wire format requires homogeneous key types; use all-int keys to
	// exercise the non-string key stringification path.
	mv := nobex.MapValue{Entries: []nobex.MapEntry{
		{Key: nobex.IntValue{V: 1}, Value: nobex.StringValue{V: "one"}},
		{Key: nobex.IntValue{V: 42}, Value: nobex.StringValue{V: "forty-two"}},
	}}

	m := convertMapValue(RefFromValue(t, mv))

	require.Equal(t, map[string]any{
		"1":  "one",
		"42": "forty-two",
	}, m.AsRaw())
}

func TestConvertArrayValue_Recurses(t *testing.T) {
	arr := nobex.ArrayValue{Elements: []nobex.Value{
		nobex.StringValue{V: "a"},
		nobex.IntValue{V: 1},
		nobex.ArrayValue{Elements: []nobex.Value{nobex.BoolValue{V: false}}},
	}}

	s := convertArrayValue(RefFromValue(t, arr))

	require.Equal(t, []any{"a", int64(1), []any{false}}, s.AsRaw())
}

func TestConvertArrayValue_Empty(t *testing.T) {
	s := convertArrayValue(RefFromValue(t, nobex.ArrayValue{}))
	require.Equal(t, 0, s.Len())
}

func TestConvertIntArrayToValue(t *testing.T) {
	got := convertIntArrayToValue(RefFromValue(t, nobex.IntArrayValue{V: []int32{4, 5}}))
	require.Equal(t, pcommon.ValueTypeSlice, got.Type())
	require.Equal(t, []any{int64(4), int64(5)}, got.AsRaw())
}

func TestConvertBlobValue(t *testing.T) {
	got := convertBlobValue(RefFromValue(t, nobex.BlobValue{V: []byte{0xDE, 0xAD}}))
	require.Equal(t, pcommon.ValueTypeBytes, got.Type())
	require.Equal(t, []byte{0xDE, 0xAD}, got.Bytes().AsRaw())
}

func TestConvertTimeframeValue(t *testing.T) {
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(2 * time.Hour)

	got := convertTimeframeValue(RefFromValue(t, nobex.TimeframeValue{Start: start, End: end}))

	require.Equal(t, map[string]any{
		"type":  "timeframe",
		"start": "2024-01-01T00:00:00Z",
		"end":   "2024-01-01T02:00:00Z",
	}, got.AsRaw())
}

func TestConvertGeopointValue(t *testing.T) {
	got := convertGeopointValue(RefFromValue(t, nobex.GeopointValue{Lat: 1.5, Lon: -2.5}))
	require.Equal(t, map[string]any{
		"type": "geopoint",
		"lat":  1.5,
		"lon":  -2.5,
	}, got.AsRaw())
}

func TestConvertSummaryStatsValue(t *testing.T) {
	got := convertSummaryStatsValue(RefFromValue(t, nobex.SummaryStatsValue{Min: 0.5, Max: 9.5, Sum: 20, Count: 8}))
	require.Equal(t, map[string]any{
		"type":  "summary_stats",
		"min":   0.5,
		"max":   9.5,
		"sum":   20.0,
		"count": int64(8),
	}, got.AsRaw())
}

func TestConvertSmartscapeIDValue(t *testing.T) {
	got := convertSmartscapeIDValue(RefFromValue(t, nobex.NewSmartscapeID(123, "process")))
	require.Equal(t, map[string]any{
		"type":    "smartscape_id",
		"numeric": int64(123),
		"string":  "process",
	}, got.AsRaw())
}

func TestConvertPairValue(t *testing.T) {
	got := convertPairValue(RefFromValue(t, nobex.PairValue{
		Left:  nobex.StringValue{V: "left"},
		Right: nobex.DoubleValue{V: 2.0},
	}))
	require.Equal(t, pcommon.ValueTypeSlice, got.Type())
	require.Equal(t, []any{"left", 2.0}, got.AsRaw())
}
