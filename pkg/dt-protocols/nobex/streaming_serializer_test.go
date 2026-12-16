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

// Unit tests for NxStreamingSerializer (streaming_serializer.go).
// Tests here cover the state machine (field/value ordering, pair child count,
// map key alternation, error returns) and verify byte-level compatibility with
// the value-tree Serialize function.

import (
	"math"
	"net/netip"
	"testing"
	"time"
)

// ── Encoder round-trip tests ──────────────────────────────────────────
// Each test serializes using the streaming Encoder, then parses the result
// with Parse and verifies the value matches what was written.

func TestEncoderScalars(t *testing.T) {
	enc := NewNxStreamingSerializer(WithBuildingOptions(0))
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()
	_ = enc.FieldName("null")
	_ = enc.WriteNull()
	_ = enc.FieldName("bool")
	_ = enc.WriteBool(true)
	_ = enc.FieldName("int")
	_ = enc.WriteInt(42)
	_ = enc.FieldName("long")
	_ = enc.WriteLong(123456789)
	_ = enc.FieldName("double")
	_ = enc.WriteDouble(3.14)
	_ = enc.FieldName("string")
	_ = enc.WriteString("hello")
	_ = enc.EndContainer()
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}

	_, val := testParse(t, enc.BytesUnsafe())
	obj := val.(ObjectValue)
	if obj.Len() != 6 {
		t.Fatalf("expected 6 fields, got %d", obj.Len())
	}

	v, _ := obj.Get("null")
	if _, ok := v.(NullValue); !ok {
		t.Errorf("null: got %T", v)
	}
	v, _ = obj.Get("bool")
	if bv, ok := v.(BoolValue); !ok || !bv.V {
		t.Errorf("bool: got %v", v)
	}
	v, _ = obj.Get("int")
	if iv, ok := v.(IntValue); !ok || iv.V != 42 {
		t.Errorf("int: got %v", v)
	}
	v, _ = obj.Get("long")
	if lv, ok := v.(LongValue); !ok || lv.V != 123456789 {
		t.Errorf("long: got %v", v)
	}
	v, _ = obj.Get("double")
	if dv, ok := v.(DoubleValue); !ok || dv.V != 3.14 {
		t.Errorf("double: got %v", v)
	}
	v, _ = obj.Get("string")
	if sv, ok := v.(StringValue); !ok || sv.V != "hello" {
		t.Errorf("string: got %v", v)
	}
}

func TestEncoderTimestampTypes(t *testing.T) {
	ts := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	dur := 5 * time.Second

	enc := NewNxStreamingSerializer(WithBuildingOptions(0))
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()
	_ = enc.FieldName("ts")
	_ = enc.WriteTimestamp(ts)
	_ = enc.FieldName("dur")
	_ = enc.WriteDuration(dur)
	_ = enc.FieldName("tf")
	_ = enc.WriteTimeframe(ts, ts.Add(dur))
	_ = enc.EndContainer()
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}

	_, val := testParse(t, enc.BytesUnsafe())
	obj := val.(ObjectValue)
	v, _ := obj.Get("ts")
	if tv, ok := v.(TimestampValue); !ok || !tv.V.Equal(ts) {
		t.Errorf("timestamp: got %v, want %v", v, ts)
	}
	v, _ = obj.Get("dur")
	if dv, ok := v.(DurationValue); !ok || dv.V != dur {
		t.Errorf("duration: got %v, want %v", v, dur)
	}
}

func TestEncoderIPAndGeo(t *testing.T) {
	enc := NewNxStreamingSerializer(WithBuildingOptions(0))
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()
	_ = enc.FieldName("ipv4")
	_ = enc.WriteIPv4(netip.MustParseAddr("192.168.1.1"))
	_ = enc.FieldName("ipv6")
	_ = enc.WriteIPv6(netip.MustParseAddr("::1"))
	_ = enc.FieldName("geo")
	_ = enc.WriteGeopoint(48.2082, 16.3738)
	_ = enc.EndContainer()
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}

	_, val := testParse(t, enc.BytesUnsafe())
	obj := val.(ObjectValue)
	if obj.Len() != 3 {
		t.Fatalf("expected 3 fields, got %d", obj.Len())
	}
}

func TestEncoderSummaryStatsAndIDs(t *testing.T) {
	enc := NewNxStreamingSerializer(WithBuildingOptions(0))
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()
	_ = enc.FieldName("stats")
	_ = enc.WriteSummaryStats(1.0, 100.0, 500.0, 10)
	_ = enc.FieldName("id64")
	_ = enc.WriteID64(42)
	_ = enc.FieldName("id128")
	_ = enc.WriteID128(math.MaxUint64, 1)
	_ = enc.EndContainer()
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}

	_, val := testParse(t, enc.BytesUnsafe())
	obj := val.(ObjectValue)
	if obj.Len() != 3 {
		t.Fatalf("expected 3 fields, got %d", obj.Len())
	}
}

func TestEncoderNestedContainers(t *testing.T) {
	enc := NewNxStreamingSerializer(WithBuildingOptions(0))
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()
	_ = enc.FieldName("list")
	_ = enc.StartArray()
	_ = enc.WriteLong(1)
	_ = enc.WriteLong(2)
	_ = enc.WriteLong(3)
	_ = enc.EndContainer() // array
	_ = enc.FieldName("nested")
	_ = enc.StartObject()
	_ = enc.FieldName("inner")
	_ = enc.WriteString("deep")
	_ = enc.EndContainer() // inner object
	_ = enc.EndContainer() // outer object
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}

	_, val := testParse(t, enc.BytesUnsafe())
	obj := val.(ObjectValue)
	v, ok := obj.Get("list")
	if !ok {
		t.Fatal("missing 'list' field")
	}
	arr := v.(ArrayValue)
	if arr.Len() != 3 {
		t.Errorf("array length: got %d, want 3", arr.Len())
	}
}

func TestEncoderHashedObject(t *testing.T) {
	enc := NewNxStreamingSerializer(WithBuildingOptions(OptHashObjects))
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()
	_ = enc.FieldName("a")
	_ = enc.WriteString("alpha")
	_ = enc.FieldName("b")
	_ = enc.WriteString("beta")
	_ = enc.FieldName("c")
	_ = enc.WriteString("gamma")
	_ = enc.EndContainer()
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}

	_, val := testParse(t, enc.BytesUnsafe())
	obj := val.(ObjectValue)
	if obj.Len() != 3 {
		t.Fatalf("expected 3 fields, got %d", obj.Len())
	}
	v, _ := obj.Get("b")
	if sv, ok := v.(StringValue); !ok || sv.V != "beta" {
		t.Errorf("field b: got %v", v)
	}
}

func TestEncoderIndexedArray(t *testing.T) {
	enc := NewNxStreamingSerializer(WithBuildingOptions(OptIndexArrays))
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartArray()
	_ = enc.WriteLong(10)
	_ = enc.WriteLong(20)
	_ = enc.WriteLong(30)
	_ = enc.EndContainer()
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}

	_, val := testParse(t, enc.BytesUnsafe())
	arr := val.(ArrayValue)
	if arr.Len() != 3 {
		t.Errorf("array length: got %d, want 3", arr.Len())
	}
}

func TestEncoderPair(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartPair()
	_ = enc.WriteString("key")
	_ = enc.WriteLong(42)
	_ = enc.EndContainer()
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}

	_, val := testParse(t, enc.BytesUnsafe())
	p := val.(PairValue)
	if sv, ok := p.Left.(StringValue); !ok || sv.V != "key" {
		t.Errorf("pair left: got %v", p.Left)
	}
}

func TestEncoderWriteValue(t *testing.T) {
	// Mix streaming and tree-based serialization.
	enc := NewNxStreamingSerializer(WithBuildingOptions(0))
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()
	_ = enc.FieldName("tree")
	_ = enc.WriteValue(ObjectValue{Fields: []Field{
		{Key: "x", Value: LongValue{V: 99}},
	}})
	_ = enc.EndContainer()
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}

	_, val := testParse(t, enc.BytesUnsafe())
	obj := val.(ObjectValue)
	inner, _ := obj.Get("tree")
	innerObj := inner.(ObjectValue)
	v, _ := innerObj.Get("x")
	if lv, ok := v.(LongValue); !ok || lv.V != 99 {
		t.Errorf("inner x: got %v", v)
	}
}

func TestEncoderWriteRawValue(t *testing.T) {
	// Serialize a value, extract its raw bytes, then embed them via WriteRawValue.
	rawEnv := DefaultVersion()
	rawBytes, _ := Serialize(rawEnv, StringValue{V: "raw-pass-through"})
	rawValueBytes := rawBytes[versionHeaderSize:] // strip envelope

	enc := NewNxStreamingSerializer(WithBuildingOptions(0))
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartArray()
	_ = enc.WriteRawValue(rawValueBytes)
	_ = enc.EndContainer()
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}

	_, val := testParse(t, enc.BytesUnsafe())
	arr := val.(ArrayValue)
	var first Value
	for v := range arr.All() {
		first = v
		break
	}
	if sv, ok := first.(StringValue); !ok || sv.V != "raw-pass-through" {
		t.Errorf("raw value: got %v", first)
	}
}

func TestEncoderReset(t *testing.T) {
	enc := NewNxStreamingSerializer(WithBuildingOptions(0))

	// First payload.
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.WriteString("first")
	_ = enc.Finish()
	first := make([]byte, len(enc.BytesUnsafe()))
	copy(first, enc.BytesUnsafe())

	// Reset and write second payload.
	enc.Reset()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.WriteLong(42)
	_ = enc.Finish()
	second := enc.BytesUnsafe()

	_, v1 := testParse(t, first)
	if sv, ok := v1.(StringValue); !ok || sv.V != "first" {
		t.Errorf("first payload: got %v", v1)
	}
	_, v2 := testParse(t, second)
	if lv, ok := v2.(LongValue); !ok || lv.V != 42 {
		t.Errorf("second payload: got %v", v2)
	}
}

// ── State machine validation tests ────────────────────────────────────

func TestEncoderFinishUnbalanced(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()
	_ = enc.FieldName("x")
	_ = enc.WriteString("y")
	// No EndContainer
	err := enc.Finish()
	if err == nil {
		t.Fatal("expected error for unbalanced nesting")
	}
}

func TestEncoderFinishEmpty(t *testing.T) {
	enc := NewNxStreamingSerializer()
	err := enc.Finish()
	if err == nil {
		t.Fatal("expected error for empty encoder")
	}
}

func TestEncoderDoubleFinish(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.WriteNull()
	_ = enc.Finish()
	err := enc.Finish()
	if err == nil {
		t.Fatal("expected error for double Finish")
	}
}

func TestEncoderValueWithoutFieldName(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()
	err := enc.WriteString("oops") // no FieldName
	if err == nil {
		t.Fatal("expected error for value without FieldName in object")
	}
}

func TestEncoderFieldNameOutsideObject(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartArray()
	err := enc.FieldName("oops")
	if err == nil {
		t.Fatal("expected error for FieldName inside array")
	}
}

func TestEncoderDanglingFieldName(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()
	_ = enc.FieldName("x")
	// No value written after FieldName
	err := enc.EndContainer()
	if err == nil {
		t.Fatal("expected error for dangling FieldName")
	}
}

func TestEncoderPairTooManyChildren(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartPair()
	_ = enc.WriteString("a")
	_ = enc.WriteString("b")
	err := enc.WriteString("c") // third child
	if err == nil {
		t.Fatal("expected error for pair with 3 children")
	}
}

func TestEncoderPairTooFewChildren(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartPair()
	_ = enc.WriteString("only-one")
	err := enc.EndContainer()
	if err == nil {
		t.Fatal("expected error for pair with 1 child")
	}
}

func TestEncoderEndContainerNoContainer(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	err := enc.EndContainer()
	if err == nil {
		t.Fatal("expected error for EndContainer with no open container")
	}
}

func TestEncoderWriteAfterFinish(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.WriteNull()
	_ = enc.Finish()
	err := enc.WriteString("after-finish")
	if err == nil {
		t.Fatal("expected error for write after Finish")
	}
}

// ── Encoder + Decoder interop ─────────────────────────────────────────

func TestEncoderDecoderRoundTrip(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()
	_ = enc.FieldName("msg")
	_ = enc.WriteString("hello world")
	_ = enc.FieldName("count")
	_ = enc.WriteLong(42)
	_ = enc.FieldName("tags")
	_ = enc.StartArray()
	_ = enc.WriteString("a")
	_ = enc.WriteString("b")
	_ = enc.EndContainer()
	_ = enc.EndContainer()
	_ = enc.Finish()

	dec := NewNxDeserializer(enc.BytesUnsafe())
	v, _ := dec.ReadEnvelope()
	if v != DefaultVersion() {
		t.Errorf("version mismatch")
	}
	val, _ := dec.Next()
	obj := val.(ObjectValue)

	msg, _ := obj.Get("msg")
	if sv, ok := msg.(StringValue); !ok || sv.V != "hello world" {
		t.Errorf("msg: got %v", msg)
	}
	count, _ := obj.Get("count")
	if lv, ok := count.(LongValue); !ok || lv.V != 42 {
		t.Errorf("count: got %v", count)
	}
	tags, _ := obj.Get("tags")
	arr := tags.(ArrayValue)
	if arr.Len() != 2 {
		t.Errorf("tags length: got %d", arr.Len())
	}
}

// ── estimateSize test ─────────────────────────────────────────────────

func TestEstimateSizeCoversPayload(t *testing.T) {
	values := []Value{
		NullValue{},
		BoolValue{V: true},
		IntValue{V: 42},
		LongValue{V: 100},
		StringValue{V: "hello"},
		ObjectValue{Fields: []Field{
			{Key: "a", Value: LongValue{V: 1}},
			{Key: "b", Value: StringValue{V: "test"}},
		}},
		ArrayValue{Elements: []Value{LongValue{V: 1}, LongValue{V: 2}}},
	}
	for _, v := range values {
		data, _ := Serialize(DefaultVersion(), v)
		est := estimateSize(v) + versionHeaderSize
		if est < len(data) {
			t.Errorf("estimateSize(%T) = %d, but actual size = %d (underestimate!)",
				v, est, len(data))
		}
	}
}

// ── Benchmark: Encoder vs Serialize ───────────────────────────────────

func BenchmarkEncoderFlatObject(b *testing.B) {
	enc := NewNxStreamingSerializer()
	ts := time.Now().UTC()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		enc.Reset()
		_ = enc.WriteEnvelope(DefaultVersion())
		_ = enc.StartObject()
		_ = enc.FieldName("timestamp")
		_ = enc.WriteTimestamp(ts)
		_ = enc.FieldName("severity")
		_ = enc.WriteString("INFO")
		_ = enc.FieldName("message")
		_ = enc.WriteString("User logged in successfully")
		_ = enc.FieldName("user.id")
		_ = enc.WriteLong(12345)
		_ = enc.FieldName("source")
		_ = enc.WriteString("auth-service")
		_ = enc.EndContainer()
		_ = enc.Finish()
	}
}
