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

// End-to-end tests that span the full write→read pipeline. Every test
// here exercises at least one write-path component (Serialize or
// NxStreamingSerializer) and at least one read-path component
// (NxDeserializer for value-tree access, NxRefDeserializer for the
// zero-alloc pull path).

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"net/netip"
	"strings"
	"testing"
	"time"
)

// complexRecord builds a realistic log-like object that exercises every
// scalar type, nested containers, and edge cases.
func complexRecord() ObjectValue {
	ts := time.Date(2024, 6, 3, 12, 30, 45, 123456789, time.UTC)
	return ObjectValue{Fields: []Field{
		{Key: "timestamp", Value: TimestampValue{V: ts}},
		{Key: "severity", Value: StringValue{V: "WARN"}},
		{Key: "message", Value: StringValue{V: "Connection timeout after 30s — retrying (attempt 3/5)"}},
		{Key: "null_field", Value: NullValue{}},
		{Key: "active", Value: BoolValue{V: true}},
		{Key: "retry_count", Value: IntValue{V: 3}},
		{Key: "request_id", Value: ID64Value{V: 0xABCD1234DEAD}},
		{Key: "trace_id", Value: ID128Value{Hi: 0xFEDCBA9876543210, Lo: 0x0123456789ABCDEF}},
		{Key: "duration", Value: DurationValue{V: 30*time.Second + 500*time.Millisecond}},
		{Key: "latency_ms", Value: DoubleValue{V: 30500.123}},
		{Key: "source_ip", Value: IPv4Value{V: netip.MustParseAddr("10.0.1.42")}},
		{Key: "dest_ip", Value: IPv6Value{V: netip.MustParseAddr("2001:db8::1")}},
		{Key: "geopoint", Value: GeopointValue{Lat: -33.8688, Lon: 151.2093}},
		{Key: "stats", Value: SummaryStatsValue{Min: 0.1, Max: 999.9, Sum: 45678.5, Count: 1000}},
		{Key: "tags", Value: ArrayValue{Elements: []Value{
			StringValue{V: "network"},
			StringValue{V: "timeout"},
			StringValue{V: "retry"},
		}}},
		{Key: "error_codes", Value: IntArrayValue{V: []int32{-1, 0, 408, 504}}},
		{Key: "raw_payload", Value: BlobValue{V: []byte{0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE}}},
		{Key: "context", Value: ObjectValue{Fields: []Field{
			{Key: "service", Value: StringValue{V: "api-gateway"}},
			{Key: "version", Value: StringValue{V: "2.14.0-rc1"}},
			{Key: "environment", Value: StringValue{V: "production"}},
			{Key: "host", Value: ObjectValue{Fields: []Field{
				{Key: "name", Value: StringValue{V: "gw-prod-eu-west-03"}},
				{Key: "cpu_cores", Value: IntValue{V: 16}},
				{Key: "memory_gb", Value: DoubleValue{V: 64.0}},
			}}},
		}}},
		{Key: "timeframe", Value: TimeframeValue{
			Start: ts.Add(-time.Minute),
			End:   ts,
		}},
		{Key: "pair", Value: PairValue{
			Left:  StringValue{V: "correlation_id"},
			Right: LongValue{V: 9876543210},
		}},
	}}
}

// writeComplexRecordStreaming writes the same payload as complexRecord() using
// the streaming NxStreamingSerializer API.
func writeComplexRecordStreaming(enc *NxStreamingSerializer) {
	ts := time.Date(2024, 6, 3, 12, 30, 45, 123456789, time.UTC)

	_ = enc.StartObject()

	_ = enc.FieldName("timestamp")
	_ = enc.WriteTimestamp(ts)
	_ = enc.FieldName("severity")
	_ = enc.WriteString("WARN")
	_ = enc.FieldName("message")
	_ = enc.WriteString("Connection timeout after 30s — retrying (attempt 3/5)")
	_ = enc.FieldName("null_field")
	_ = enc.WriteNull()
	_ = enc.FieldName("active")
	_ = enc.WriteBool(true)
	_ = enc.FieldName("retry_count")
	_ = enc.WriteInt(3)
	_ = enc.FieldName("request_id")
	_ = enc.WriteID64(0xABCD1234DEAD)
	_ = enc.FieldName("trace_id")
	_ = enc.WriteID128(0xFEDCBA9876543210, 0x0123456789ABCDEF)
	_ = enc.FieldName("duration")
	_ = enc.WriteDuration(30*time.Second + 500*time.Millisecond)
	_ = enc.FieldName("latency_ms")
	_ = enc.WriteDouble(30500.123)
	_ = enc.FieldName("source_ip")
	_ = enc.WriteIPv4(netip.MustParseAddr("10.0.1.42"))
	_ = enc.FieldName("dest_ip")
	_ = enc.WriteIPv6(netip.MustParseAddr("2001:db8::1"))
	_ = enc.FieldName("geopoint")
	_ = enc.WriteGeopoint(-33.8688, 151.2093)
	_ = enc.FieldName("stats")
	_ = enc.WriteSummaryStats(0.1, 999.9, 45678.5, 1000)
	_ = enc.FieldName("tags")
	_ = enc.StartArray()
	_ = enc.WriteString("network")
	_ = enc.WriteString("timeout")
	_ = enc.WriteString("retry")
	_ = enc.EndContainer()
	_ = enc.FieldName("error_codes")
	_ = enc.WriteIntArray([]int32{-1, 0, 408, 504})
	_ = enc.FieldName("raw_payload")
	_ = enc.WriteBlob([]byte{0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE})
	_ = enc.FieldName("context")
	_ = enc.StartObject()
	_ = enc.FieldName("service")
	_ = enc.WriteString("api-gateway")
	_ = enc.FieldName("version")
	_ = enc.WriteString("2.14.0-rc1")
	_ = enc.FieldName("environment")
	_ = enc.WriteString("production")
	_ = enc.FieldName("host")
	_ = enc.StartObject()
	_ = enc.FieldName("name")
	_ = enc.WriteString("gw-prod-eu-west-03")
	_ = enc.FieldName("cpu_cores")
	_ = enc.WriteInt(16)
	_ = enc.FieldName("memory_gb")
	_ = enc.WriteDouble(64.0)
	_ = enc.EndContainer() // host
	_ = enc.EndContainer() // context
	_ = enc.FieldName("timeframe")
	_ = enc.WriteTimeframe(ts.Add(-time.Minute), ts)
	_ = enc.FieldName("pair")
	_ = enc.StartPair()
	_ = enc.WriteString("correlation_id")
	_ = enc.WriteLong(9876543210)
	_ = enc.EndContainer() // pair

	_ = enc.EndContainer() // root object
}

// verifyComplexRecord asserts that a parsed value matches complexRecord().
func verifyComplexRecord(t *testing.T, val Value) {
	t.Helper()
	ts := time.Date(2024, 6, 3, 12, 30, 45, 123456789, time.UTC)

	obj, ok := val.(ObjectValue)
	if !ok {
		t.Fatalf("expected ObjectValue, got %T", val)
	}
	if obj.Len() != 20 {
		t.Errorf("field count: got %d, want 20", obj.Len())
	}

	// Timestamp
	v, _ := obj.Get("timestamp")
	if tv, ok := v.(TimestampValue); !ok || !tv.V.Equal(ts) {
		t.Errorf("timestamp: got %v, want %v", v, ts)
	}

	// Severity
	v, _ = obj.Get("severity")
	if sv, ok := v.(StringValue); !ok || sv.V != "WARN" {
		t.Errorf("severity: got %v", v)
	}

	// Message (contains UTF-8 em-dash)
	v, _ = obj.Get("message")
	if sv, ok := v.(StringValue); !ok || sv.V != "Connection timeout after 30s — retrying (attempt 3/5)" {
		t.Errorf("message: got %v", v)
	}

	// Null
	v, _ = obj.Get("null_field")
	if _, ok := v.(NullValue); !ok {
		t.Errorf("null_field: got %T", v)
	}

	// Bool
	v, _ = obj.Get("active")
	if bv, ok := v.(BoolValue); !ok || !bv.V {
		t.Errorf("active: got %v", v)
	}

	// Integer
	v, _ = obj.Get("retry_count")
	if iv, ok := v.(IntValue); !ok || iv.V != 3 {
		t.Errorf("retry_count: got %v", v)
	}

	// ID64
	v, _ = obj.Get("request_id")
	if iv, ok := v.(ID64Value); !ok || iv.V != 0xABCD1234DEAD {
		t.Errorf("request_id: got %v", v)
	}

	// ID128
	v, _ = obj.Get("trace_id")
	if iv, ok := v.(ID128Value); !ok || iv.Hi != 0xFEDCBA9876543210 || iv.Lo != 0x0123456789ABCDEF {
		t.Errorf("trace_id: got %v", v)
	}

	// Duration
	v, _ = obj.Get("duration")
	if dv, ok := v.(DurationValue); !ok || dv.V != 30*time.Second+500*time.Millisecond {
		t.Errorf("duration: got %v", v)
	}

	// Double
	v, _ = obj.Get("latency_ms")
	if dv, ok := v.(DoubleValue); !ok || dv.V != 30500.123 {
		t.Errorf("latency_ms: got %v", v)
	}

	// IPv4
	v, _ = obj.Get("source_ip")
	if iv, ok := v.(IPv4Value); !ok || iv.V != netip.MustParseAddr("10.0.1.42") {
		t.Errorf("source_ip: got %v", v)
	}

	// IPv6
	v, _ = obj.Get("dest_ip")
	if iv, ok := v.(IPv6Value); !ok || iv.V != netip.MustParseAddr("2001:db8::1") {
		t.Errorf("dest_ip: got %v", v)
	}

	// Geopoint
	v, _ = obj.Get("geopoint")
	if gv, ok := v.(GeopointValue); !ok || gv.Lat != -33.8688 || gv.Lon != 151.2093 {
		t.Errorf("geopoint: got %v", v)
	}

	// SummaryStats
	v, _ = obj.Get("stats")
	if sv, ok := v.(SummaryStatsValue); !ok || sv.Min != 0.1 || sv.Max != 999.9 || sv.Count != 1000 {
		t.Errorf("stats: got %v", v)
	}

	// Tags (array of strings)
	v, _ = obj.Get("tags")
	arr, ok := v.(ArrayValue)
	if !ok || arr.Len() != 3 {
		t.Errorf("tags: got %v", v)
	} else {
		wantTags := []string{"network", "timeout", "retry"}
		i := 0
		for elem := range arr.All() {
			if sv, ok := elem.(StringValue); !ok || sv.V != wantTags[i] {
				t.Errorf("tags[%d]: got %v, want %q", i, elem, wantTags[i])
			}
			i++
		}
	}

	// IntArray
	v, _ = obj.Get("error_codes")
	if ia, ok := v.(IntArrayValue); !ok || len(ia.V) != 4 || ia.V[0] != -1 || ia.V[2] != 408 {
		t.Errorf("error_codes: got %v", v)
	}

	// Blob
	v, _ = obj.Get("raw_payload")
	if bv, ok := v.(BlobValue); !ok || len(bv.V) != 6 || bv.V[0] != 0xDE {
		t.Errorf("raw_payload: got %v", v)
	}

	// Nested context object (3 levels)
	v, _ = obj.Get("context")
	ctxObj, ok := v.(ObjectValue)
	if !ok || ctxObj.Len() != 4 {
		t.Errorf("context: got %v", v)
	} else {
		svc, _ := ctxObj.Get("service")
		if sv, ok := svc.(StringValue); !ok || sv.V != "api-gateway" {
			t.Errorf("context.service: got %v", svc)
		}
		hostVal, _ := ctxObj.Get("host")
		hostObj, ok := hostVal.(ObjectValue)
		if !ok || hostObj.Len() != 3 {
			t.Errorf("context.host: got %v", hostVal)
		} else {
			name, _ := hostObj.Get("name")
			if sv, ok := name.(StringValue); !ok || sv.V != "gw-prod-eu-west-03" {
				t.Errorf("context.host.name: got %v", name)
			}
			cores, _ := hostObj.Get("cpu_cores")
			if iv, ok := cores.(IntValue); !ok || iv.V != 16 {
				t.Errorf("context.host.cpu_cores: got %v", cores)
			}
		}
	}

	// Timeframe
	v, _ = obj.Get("timeframe")
	if tf, ok := v.(TimeframeValue); !ok || !tf.End.Equal(ts) || !tf.Start.Equal(ts.Add(-time.Minute)) {
		t.Errorf("timeframe: got %v", v)
	}

	// Pair
	v, _ = obj.Get("pair")
	pv, ok := v.(PairValue)
	if !ok {
		t.Errorf("pair: expected PairValue, got %T", v)
	} else {
		if sv, ok := pv.Left.(StringValue); !ok || sv.V != "correlation_id" {
			t.Errorf("pair.left: got %v", pv.Left)
		}
		if lv, ok := pv.Right.(LongValue); !ok || lv.V != 9876543210 {
			t.Errorf("pair.right: got %v", pv.Right)
		}
	}
}

// ── Path 1: Serialize → Parse ────────────────────────────────────────

func TestE2E_Serialize_Parse(t *testing.T) {
	data, err := Serialize(DefaultVersion(), complexRecord())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("serialized %d bytes", len(data))
	_, val := testParse(t, data)
	verifyComplexRecord(t, val)
}

func TestE2E_Serialize_Parse_NoHash(t *testing.T) {
	data, err := Serialize(DefaultVersion(), complexRecord(), WithBuildingOptions(0))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("serialized %d bytes (no hash/index)", len(data))
	_, val := testParse(t, data)
	verifyComplexRecord(t, val)
}

// ── Path 2: Serialize → NxDeserializer ───────────────────────────────

func TestE2E_Serialize_Deserializer(t *testing.T) {
	data, err := Serialize(DefaultVersion(), complexRecord())
	if err != nil {
		t.Fatal(err)
	}

	dec := NewNxDeserializer(data)
	v, err := dec.ReadEnvelope()
	if err != nil {
		t.Fatal(err)
	}
	if v != DefaultVersion() {
		t.Errorf("version: got %v", v)
	}

	val, err := dec.Next()
	if err != nil {
		t.Fatal(err)
	}
	verifyComplexRecord(t, val)

	// Should be EOF
	_, err = dec.Next()
	if err != io.EOF {
		t.Errorf("expected io.EOF, got %v", err)
	}
}

// ── Path 3: NxStreamingSerializer → Parse ────────────────────────────

func TestE2E_StreamingSerializer_Parse(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	writeComplexRecordStreaming(enc)
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}
	t.Logf("streaming-serialized %d bytes", len(enc.BytesUnsafe()))

	_, val := testParse(t, enc.BytesUnsafe())
	verifyComplexRecord(t, val)
}

func TestE2E_StreamingSerializer_Parse_NoHash(t *testing.T) {
	enc := NewNxStreamingSerializer(WithBuildingOptions(0))
	_ = enc.WriteEnvelope(DefaultVersion())
	writeComplexRecordStreaming(enc)
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}
	t.Logf("streaming-serialized %d bytes (no hash/index)", len(enc.BytesUnsafe()))

	_, val := testParse(t, enc.BytesUnsafe())
	verifyComplexRecord(t, val)
}

// ── Path 4: NxStreamingSerializer → NxDeserializer ───────────────────

func TestE2E_StreamingSerializer_Deserializer(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	writeComplexRecordStreaming(enc)
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}

	dec := NewNxDeserializer(enc.BytesUnsafe())
	v, err := dec.ReadEnvelope()
	if err != nil {
		t.Fatal(err)
	}
	if v != DefaultVersion() {
		t.Errorf("version: got %v", v)
	}

	val, err := dec.Next()
	if err != nil {
		t.Fatal(err)
	}
	verifyComplexRecord(t, val)

	_, err = dec.Next()
	if err != io.EOF {
		t.Errorf("expected io.EOF, got %v", err)
	}
}

// ── Cross-path byte compatibility ────────────────────────────────────
// Verify that Serialize and NxStreamingSerializer produce identical bytes
// for the same input.

func TestE2E_ByteCompatibility(t *testing.T) {
	// Value-tree serialization
	data1, err := Serialize(DefaultVersion(), complexRecord())
	if err != nil {
		t.Fatal(err)
	}

	// Streaming serialization
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	writeComplexRecordStreaming(enc)
	_ = enc.Finish()
	data2 := enc.BytesUnsafe()

	if len(data1) != len(data2) {
		t.Errorf("byte length mismatch: Serialize=%d, Streaming=%d", len(data1), len(data2))
	}
	for i := 0; i < len(data1) && i < len(data2); i++ {
		if data1[i] != data2[i] {
			t.Errorf("byte mismatch at offset %d: Serialize=0x%02X, Streaming=0x%02X", i, data1[i], data2[i])
			break
		}
	}
}

// ── Reuse / multi-payload tests ──────────────────────────────────────
// Verify that Reset() properly isolates payloads.

func TestE2E_StreamingSerializer_Reset(t *testing.T) {
	enc := NewNxStreamingSerializer()

	// Write payload 1
	_ = enc.WriteEnvelope(DefaultVersion())
	writeComplexRecordStreaming(enc)
	_ = enc.Finish()
	payload1 := make([]byte, len(enc.BytesUnsafe()))
	copy(payload1, enc.BytesUnsafe())

	// Reset and write payload 2 (simple)
	enc.Reset()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()
	_ = enc.FieldName("simple")
	_ = enc.WriteString("after-reset")
	_ = enc.EndContainer()
	_ = enc.Finish()
	payload2 := enc.BytesUnsafe()

	// Verify payload 1 still parses correctly
	_, val1 := testParse(t, payload1)
	verifyComplexRecord(t, val1)

	// Verify payload 2 is the simple object
	_, val2 := testParse(t, payload2)
	obj := val2.(ObjectValue)
	v, _ := obj.Get("simple")
	if sv, ok := v.(StringValue); !ok || sv.V != "after-reset" {
		t.Errorf("payload2: got %v", v)
	}
}

func TestE2E_Deserializer_Reset(t *testing.T) {
	data1, _ := Serialize(DefaultVersion(), StringValue{V: "first"})
	data2, _ := Serialize(DefaultVersion(), LongValue{V: math.MaxInt64})

	dec := NewNxDeserializer(data1)
	_, _ = dec.ReadEnvelope()
	v1, _ := dec.Next()
	if sv, ok := v1.(StringValue); !ok || sv.V != "first" {
		t.Errorf("first: got %v", v1)
	}

	dec.Reset(data2)
	_, _ = dec.ReadEnvelope()
	v2, _ := dec.Next()
	if lv, ok := v2.(LongValue); !ok || lv.V != math.MaxInt64 {
		t.Errorf("second: got %v", v2)
	}
}

// ── Batch serialization (array of records) ───────────────────────────
// Simulates a bulk payload: an array of 100 log records.

func TestE2E_BatchOfRecords(t *testing.T) {
	const batchSize = 100
	ts := time.Date(2024, 6, 3, 0, 0, 0, 0, time.UTC)

	// Build batch using streaming serializer
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartArray()
	for i := 0; i < batchSize; i++ {
		_ = enc.StartObject()
		_ = enc.FieldName("ts")
		_ = enc.WriteTimestamp(ts.Add(time.Duration(i) * time.Second))
		_ = enc.FieldName("seq")
		_ = enc.WriteLong(int64(i))
		_ = enc.FieldName("msg")
		_ = enc.WriteString("log entry " + itoa(i))
		_ = enc.EndContainer()
	}
	_ = enc.EndContainer()
	_ = enc.Finish()
	t.Logf("batch: %d records, %d bytes", batchSize, len(enc.BytesUnsafe()))

	// Parse with NxDeserializer
	dec := NewNxDeserializer(enc.BytesUnsafe())
	_, _ = dec.ReadEnvelope()
	val, err := dec.Next()
	if err != nil {
		t.Fatal(err)
	}

	arr := val.(ArrayValue)
	if arr.Len() != batchSize {
		t.Fatalf("batch length: got %d, want %d", arr.Len(), batchSize)
	}

	i := 0
	for elem := range arr.All() {
		obj := elem.(ObjectValue)
		seq, _ := obj.Get("seq")
		if lv, ok := seq.(LongValue); !ok || lv.V != int64(i) {
			t.Errorf("record[%d].seq: got %v, want %d", i, seq, i)
		}
		msg, _ := obj.Get("msg")
		wantMsg := "log entry " + itoa(i)
		if sv, ok := msg.(StringValue); !ok || sv.V != wantMsg {
			t.Errorf("record[%d].msg: got %v, want %q", i, msg, wantMsg)
		}
		i++
	}
	if i != batchSize {
		t.Errorf("iterated %d records, want %d", i, batchSize)
	}
}

// ── WriteValue + WriteRawValue interop ───────────────────────────────
// Mix streaming scalars, tree-based WriteValue, and raw pass-through.

func TestE2E_MixedWriteModes(t *testing.T) {
	// Pre-serialize a sub-object to use as raw bytes
	innerObj := ObjectValue{Fields: []Field{
		{Key: "from_raw", Value: StringValue{V: "pass-through"}},
	}}
	rawData, _ := Serialize(DefaultVersion(), innerObj, WithBuildingOptions(0))
	rawValueBytes := rawData[versionHeaderSize:] // strip envelope

	enc := NewNxStreamingSerializer(WithBuildingOptions(0))
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartObject()

	// Streaming scalar
	_ = enc.FieldName("streamed")
	_ = enc.WriteString("via streaming API")

	// Tree-based sub-value
	_ = enc.FieldName("tree")
	_ = enc.WriteValue(ObjectValue{Fields: []Field{
		{Key: "from_tree", Value: LongValue{V: 42}},
	}})

	// Raw binary pass-through
	_ = enc.FieldName("raw")
	_ = enc.WriteRawValue(rawValueBytes)

	_ = enc.EndContainer()
	_ = enc.Finish()

	// Verify
	_, val := testParse(t, enc.BytesUnsafe())
	obj := val.(ObjectValue)

	v, _ := obj.Get("streamed")
	if sv, ok := v.(StringValue); !ok || sv.V != "via streaming API" {
		t.Errorf("streamed: got %v", v)
	}

	v, _ = obj.Get("tree")
	treeObj := v.(ObjectValue)
	tv, _ := treeObj.Get("from_tree")
	if lv, ok := tv.(LongValue); !ok || lv.V != 42 {
		t.Errorf("tree.from_tree: got %v", tv)
	}

	v, _ = obj.Get("raw")
	rawObj := v.(ObjectValue)
	rv, _ := rawObj.Get("from_raw")
	if sv, ok := rv.(StringValue); !ok || sv.V != "pass-through" {
		t.Errorf("raw.from_raw: got %v", rv)
	}
}

// ── Round-trip helpers ────────────────────────────────────────────────
// These verify Serialize → Parse → re-Serialize produces identical bytes.

func roundTrip(t *testing.T, v Value, opts ...Option) Value {
	t.Helper()
	env := DefaultVersion()
	b, err := Serialize(env, v, opts...)
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	gotEnv, got := testParse(t, b)
	if gotEnv != env {
		t.Errorf("envelope: got %+v, want %+v", gotEnv, env)
	}
	return got
}

// ── Per-type round-trip tests ────────────────────────────────────────
// Each test exercises Serialize → Parse for a specific value type,
// covering edge cases and boundary conditions.

func TestRoundTripNull(t *testing.T) {
	assertRoundTrip(t, NullValue{})
}

func TestRoundTripBool(t *testing.T) {
	assertRoundTrip(t, BoolValue{V: true})
	assertRoundTrip(t, BoolValue{V: false})
}

func TestRoundTripInteger(t *testing.T) {
	for _, v := range []int32{0, 1, -1, math.MaxInt32, math.MinInt32, 42} {
		assertRoundTrip(t, IntValue{V: v})
	}
}

func TestRoundTripLong(t *testing.T) {
	for _, v := range []int64{0, 1, -1, math.MaxInt64, math.MinInt64, 123456789} {
		assertRoundTrip(t, LongValue{V: v})
	}
}

func TestRoundTripDouble(t *testing.T) {
	for _, v := range []float64{0.0, 1.5, -1.5, math.Pi, math.Inf(1), math.Inf(-1)} {
		assertRoundTrip(t, DoubleValue{V: v})
	}
	// NaN requires special handling.
	got := roundTrip(t, DoubleValue{V: math.NaN()})
	if dv, ok := got.(DoubleValue); !ok || !math.IsNaN(dv.V) {
		t.Errorf("NaN round-trip: got %v", got)
	}
}

func TestRoundTripTimestamp(t *testing.T) {
	ts := time.UnixMicro(1_000_000).UTC()
	assertRoundTrip(t, TimestampValue{V: ts})
	assertRoundTrip(t, TimestampValue{V: time.UnixMicro(0).UTC()})
}

func TestRoundTripDuration(t *testing.T) {
	assertRoundTrip(t, DurationValue{V: 5 * time.Second})
	assertRoundTrip(t, DurationValue{V: 0})
	assertRoundTrip(t, DurationValue{V: -1 * time.Microsecond})
}

func TestRoundTripTimeframe(t *testing.T) {
	start := time.UnixMicro(1_000_000).UTC()
	end := time.UnixMicro(2_000_000).UTC()
	assertRoundTrip(t, TimeframeValue{Start: start, End: end})
}

func TestRoundTripGeopoint(t *testing.T) {
	assertRoundTrip(t, GeopointValue{Lat: 48.2082, Lon: 16.3738})
	assertRoundTrip(t, GeopointValue{Lat: 0, Lon: 0})
}

func TestRoundTripIPv4(t *testing.T) {
	assertRoundTrip(t, IPv4Value{V: netip.MustParseAddr("127.0.0.1")})
	assertRoundTrip(t, IPv4Value{V: netip.MustParseAddr("0.0.0.0")})
	assertRoundTrip(t, IPv4Value{V: netip.MustParseAddr("255.255.255.255")})
}

func TestRoundTripIPv6(t *testing.T) {
	assertRoundTrip(t, IPv6Value{V: netip.MustParseAddr("::1")})
	assertRoundTrip(t, IPv6Value{V: netip.MustParseAddr("fe80::1")})
}

func TestRoundTripSummaryStats(t *testing.T) {
	assertRoundTrip(t, SummaryStatsValue{Min: 1.0, Max: 100.0, Sum: 500.0, Count: 10})
	assertRoundTrip(t, SummaryStatsValue{Min: 0, Max: 0, Sum: 0, Count: 0})
}

func TestRoundTripID64(t *testing.T) {
	assertRoundTrip(t, ID64Value{V: 0})
	assertRoundTrip(t, ID64Value{V: math.MaxUint64})
	assertRoundTrip(t, ID64Value{V: 42})
}

func TestRoundTripID128(t *testing.T) {
	assertRoundTrip(t, ID128Value{Hi: 123, Lo: 456})
	assertRoundTrip(t, ID128Value{Hi: math.MaxUint64, Lo: math.MaxUint64})
}

func TestRoundTripStringEmpty(t *testing.T)      { assertRoundTrip(t, StringValue{V: ""}) }
func TestRoundTripStringShortASCII(t *testing.T) { assertRoundTrip(t, StringValue{V: "hello"}) }
func TestRoundTripStringUTF8(t *testing.T) {
	assertRoundTrip(t, StringValue{V: "héllo wörld"})
	assertRoundTrip(t, StringValue{V: "🎉🎊"})
}

func TestRoundTripStringLongASCII(t *testing.T) {
	s := make([]byte, 128)
	for i := range s {
		s[i] = 'A' + byte(i%26)
	}
	assertRoundTrip(t, StringValue{V: string(s)})
}

func TestRoundTripStringBoundary(t *testing.T) {
	s127 := make([]byte, 127)
	for i := range s127 {
		s127[i] = 'x'
	}
	assertRoundTrip(t, StringValue{V: string(s127)})
	s128 := make([]byte, 128)
	for i := range s128 {
		s128[i] = 'x'
	}
	assertRoundTrip(t, StringValue{V: string(s128)})
}

func TestRoundTripBlob(t *testing.T) {
	assertRoundTrip(t, BlobValue{V: []byte{}})
	assertRoundTrip(t, BlobValue{V: []byte{0x00, 0xFF, 0xDE, 0xAD}})
	big := make([]byte, 300)
	for i := range big {
		big[i] = byte(i)
	}
	assertRoundTrip(t, BlobValue{V: big})
}

func TestRoundTripIntArray(t *testing.T) {
	assertRoundTrip(t, IntArrayValue{V: []int32{}})
	assertRoundTrip(t, IntArrayValue{V: []int32{1, 2, 3}})
	assertRoundTrip(t, IntArrayValue{V: []int32{-1, 0, math.MaxInt32, math.MinInt32}})
	got := roundTrip(t, IntArrayValue{V: nil})
	if ia, ok := got.(IntArrayValue); !ok || len(ia.V) != 0 {
		t.Errorf("nil IntArray round-trip: got %#v", got)
	}
	big := make([]int32, 100)
	for i := range big {
		big[i] = int32(i)
	}
	assertRoundTrip(t, IntArrayValue{V: big})
}

func TestRoundTripSmartscapeID(t *testing.T) {
	assertRoundTrip(t, SmartscapeIDValue{V: []byte{0x01, 0x02, 0x03}})
}

func TestRoundTripArrayEmpty(t *testing.T) {
	assertRoundTrip(t, ArrayValue{Elements: nil}, WithBuildingOptions(0))
}

func TestRoundTripArrayOfLongs(t *testing.T) {
	assertRoundTrip(t, ArrayValue{Elements: []Value{
		LongValue{V: 1}, LongValue{V: 2}, LongValue{V: 3},
	}}, WithBuildingOptions(0))
}

func TestRoundTripArrayMixed(t *testing.T) {
	assertRoundTrip(t, ArrayValue{Elements: []Value{
		LongValue{V: 1}, StringValue{V: "hello"}, BoolValue{V: true},
	}}, WithBuildingOptions(0))
}

func TestRoundTripArrayNested(t *testing.T) {
	assertRoundTrip(t, ArrayValue{Elements: []Value{
		ArrayValue{Elements: []Value{LongValue{V: 1}}},
		ArrayValue{Elements: []Value{LongValue{V: 2}}},
	}}, WithBuildingOptions(0))
}

func TestRoundTripIndexedArray(t *testing.T) {
	assertRoundTrip(t, ArrayValue{Elements: []Value{
		LongValue{V: 10}, LongValue{V: 20}, LongValue{V: 30},
	}}, WithBuildingOptions(OptIndexArrays))
}

func TestRoundTripObjectEmpty(t *testing.T) {
	assertRoundTrip(t, ObjectValue{Fields: nil}, WithBuildingOptions(0))
}

func TestRoundTripObjectSimple(t *testing.T) {
	assertRoundTrip(t, ObjectValue{Fields: []Field{
		{Key: "msg", Value: StringValue{V: "hello"}},
		{Key: "sev", Value: StringValue{V: "INFO"}},
	}}, WithBuildingOptions(0))
}

func TestRoundTripObjectMixed(t *testing.T) {
	assertRoundTrip(t, ObjectValue{Fields: []Field{
		{Key: "name", Value: StringValue{V: "test"}},
		{Key: "count", Value: LongValue{V: 42}},
		{Key: "active", Value: BoolValue{V: true}},
		{Key: "score", Value: DoubleValue{V: 3.14}},
	}}, WithBuildingOptions(0))
}

func TestRoundTripHashedObject(t *testing.T) {
	assertRoundTrip(t, ObjectValue{Fields: []Field{
		{Key: "msg", Value: StringValue{V: "hello"}},
		{Key: "sev", Value: StringValue{V: "INFO"}},
	}}, WithBuildingOptions(OptHashObjects))
}

func TestRoundTripHashedObjectManyFields(t *testing.T) {
	fields := make([]Field, 20)
	for i := range fields {
		fields[i] = Field{Key: fmt.Sprintf("field_%d", i), Value: LongValue{V: int64(i)}}
	}
	assertRoundTrip(t, ObjectValue{Fields: fields}, WithBuildingOptions(OptHashObjects))
}

func TestRoundTripObjectNested(t *testing.T) {
	assertRoundTrip(t, ObjectValue{Fields: []Field{
		{Key: "outer", Value: ObjectValue{Fields: []Field{
			{Key: "inner", Value: StringValue{V: "deep"}},
		}}},
	}}, WithBuildingOptions(0))
}

func TestRoundTripHashedObjectNested(t *testing.T) {
	assertRoundTrip(t, ObjectValue{Fields: []Field{
		{Key: "outer", Value: ObjectValue{Fields: []Field{
			{Key: "inner", Value: StringValue{V: "deep"}},
		}}},
		{Key: "list", Value: ArrayValue{Elements: []Value{LongValue{V: 1}, LongValue{V: 2}}}},
	}})
}

func TestRoundTripPair(t *testing.T) {
	assertRoundTrip(t, PairValue{Left: StringValue{V: "key"}, Right: LongValue{V: 42}})
}

func TestRoundTripMap(t *testing.T) {
	assertRoundTrip(t, MapValue{
		KeyType: NxTypeStringASCIIV,
		Entries: []MapEntry{
			{Key: StringValue{V: "a"}, Value: LongValue{V: 1}},
			{Key: StringValue{V: "b"}, Value: LongValue{V: 2}},
		},
	})
}

func TestRoundTripMapIntKeys(t *testing.T) {
	assertRoundTrip(t, MapValue{
		KeyType: NxTypeInteger,
		Entries: []MapEntry{
			{Key: IntValue{V: 10}, Value: StringValue{V: "ten"}},
			{Key: IntValue{V: 20}, Value: StringValue{V: "twenty"}},
		},
	})
}

func TestRoundTripMapLongKeys(t *testing.T) {
	assertRoundTrip(t, MapValue{
		KeyType: NxTypeLong,
		Entries: []MapEntry{
			{Key: LongValue{V: 1000000}, Value: StringValue{V: "million"}},
		},
	})
}

func TestRoundTripLogRecord(t *testing.T) {
	ts := time.UnixMicro(1717401600_000000).UTC()
	assertRoundTrip(t, ObjectValue{Fields: []Field{
		{Key: "timestamp", Value: TimestampValue{V: ts}},
		{Key: "severity", Value: StringValue{V: "INFO"}},
		{Key: "message", Value: StringValue{V: "User logged in successfully"}},
		{Key: "user.id", Value: LongValue{V: 12345}},
		{Key: "source", Value: StringValue{V: "auth-service"}},
		{Key: "attributes", Value: ObjectValue{Fields: []Field{
			{Key: "ip", Value: IPv4Value{V: netip.MustParseAddr("192.168.1.1")}},
			{Key: "duration_ms", Value: DoubleValue{V: 42.5}},
		}}},
	}})
}

func TestRoundTripDefaultOptions(t *testing.T) {
	assertRoundTrip(t, ObjectValue{Fields: []Field{
		{Key: "data", Value: ArrayValue{Elements: []Value{
			ObjectValue{Fields: []Field{
				{Key: "id", Value: LongValue{V: 1}},
				{Key: "name", Value: StringValue{V: "alpha"}},
			}},
			ObjectValue{Fields: []Field{
				{Key: "id", Value: LongValue{V: 2}},
				{Key: "name", Value: StringValue{V: "beta"}},
			}},
		}}},
	}})
}

// ── streaming vs tree byte-equality for nested containers ─────────────
// Regression tests pinning that the streaming serializer produces the
// same wire bytes as the tree serializer when the payload contains
// nested containers or MAPs.
func TestE2E_StreamingVsTree_ArrayOfObjects(t *testing.T) {
	arr := ArrayValue{Elements: []Value{
		ObjectValue{Fields: []Field{
			{Key: "id", Value: IntValue{V: 1}},
			{Key: "name", Value: StringValue{V: "alpha"}},
		}},
		ObjectValue{Fields: []Field{
			{Key: "id", Value: IntValue{V: 2}},
			{Key: "name", Value: StringValue{V: "beta"}},
		}},
	}}
	dataTree, err := Serialize(DefaultVersion(), arr)
	if err != nil {
		t.Fatal(err)
	}

	enc := NewNxStreamingSerializer()
	if err := enc.WriteEnvelope(DefaultVersion()); err != nil {
		t.Fatal(err)
	}
	if err := enc.StartArray(); err != nil {
		t.Fatal(err)
	}
	for _, e := range arr.Elements {
		obj := e.(ObjectValue)
		if err := enc.StartObject(); err != nil {
			t.Fatal(err)
		}
		for _, f := range obj.Fields {
			if err := enc.FieldName(f.Key); err != nil {
				t.Fatal(err)
			}
			switch v := f.Value.(type) {
			case IntValue:
				_ = enc.WriteInt(v.V)
			case StringValue:
				_ = enc.WriteString(v.V)
			}
		}
		if err := enc.EndContainer(); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.EndContainer(); err != nil {
		t.Fatal(err)
	}
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}
	dataStream := enc.BytesUnsafe()

	if !bytes.Equal(dataTree, dataStream) {
		t.Errorf("tree vs streaming differ for array-of-objects\n  tree   (%d): % X\n  stream (%d): % X",
			len(dataTree), dataTree, len(dataStream), dataStream)
	}
}

func TestE2E_StreamingVsTree_ArrayOfArrays(t *testing.T) {
	arr := ArrayValue{Elements: []Value{
		ArrayValue{Elements: []Value{IntValue{V: 1}, IntValue{V: 2}}},
		ArrayValue{Elements: []Value{IntValue{V: 3}, IntValue{V: 4}}},
	}}
	dataTree, err := Serialize(DefaultVersion(), arr)
	if err != nil {
		t.Fatal(err)
	}

	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartArray()
	for _, e := range arr.Elements {
		inner := e.(ArrayValue)
		_ = enc.StartArray()
		for _, ie := range inner.Elements {
			_ = enc.WriteInt(ie.(IntValue).V)
		}
		_ = enc.EndContainer()
	}
	_ = enc.EndContainer()
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}
	dataStream := enc.BytesUnsafe()

	if !bytes.Equal(dataTree, dataStream) {
		t.Errorf("tree vs streaming differ for array-of-arrays\n  tree   (%d): % X\n  stream (%d): % X",
			len(dataTree), dataTree, len(dataStream), dataStream)
	}
}

func TestE2E_StreamingVsTree_Map(t *testing.T) {
	cases := []struct {
		name string
		m    MapValue
	}{
		{
			name: "string keys",
			m: MapValue{KeyType: MapKeyString, Entries: []MapEntry{
				{Key: StringValue{V: "alpha"}, Value: LongValue{V: 1}},
				{Key: StringValue{V: "beta"}, Value: LongValue{V: 2}},
				{Key: StringValue{V: "gamma"}, Value: LongValue{V: 3}},
			}},
		},
		{
			name: "int keys",
			m: MapValue{KeyType: MapKeyInt, Entries: []MapEntry{
				{Key: IntValue{V: 10}, Value: StringValue{V: "ten"}},
				{Key: IntValue{V: 20}, Value: StringValue{V: "twenty"}},
			}},
		},
		{
			name: "long keys",
			m: MapValue{KeyType: MapKeyLong, Entries: []MapEntry{
				{Key: LongValue{V: 1_000_000}, Value: StringValue{V: "million"}},
			}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dataTree, err := Serialize(DefaultVersion(), tc.m)
			if err != nil {
				t.Fatal(err)
			}

			enc := NewNxStreamingSerializer()
			_ = enc.WriteEnvelope(DefaultVersion())
			if err := enc.StartMap(tc.m.KeyType); err != nil {
				t.Fatal(err)
			}
			for _, e := range tc.m.Entries {
				switch k := e.Key.(type) {
				case StringValue:
					_ = enc.WriteString(k.V)
				case IntValue:
					_ = enc.WriteInt(k.V)
				case LongValue:
					_ = enc.WriteLong(k.V)
				default:
					t.Fatalf("unsupported key type %T", k)
				}
				switch v := e.Value.(type) {
				case StringValue:
					_ = enc.WriteString(v.V)
				case LongValue:
					_ = enc.WriteLong(v.V)
				}
			}
			if err := enc.EndContainer(); err != nil {
				t.Fatal(err)
			}
			if err := enc.Finish(); err != nil {
				t.Fatal(err)
			}
			dataStream := enc.BytesUnsafe()

			if !bytes.Equal(dataTree, dataStream) {
				t.Errorf("tree vs streaming differ for MAP %s\n  tree   (%d): % X\n  stream (%d): % X",
					tc.name, len(dataTree), dataTree, len(dataStream), dataStream)
			}
		})
	}
}

func TestE2E_StreamingMap_RejectsContainerKeys(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartMap(MapKeyString)
	if err := enc.StartObject(); err == nil {
		t.Error("expected error when starting an object at MAP key position")
	}
}

func TestE2E_StreamingMap_RejectsMissingValue(t *testing.T) {
	enc := NewNxStreamingSerializer()
	_ = enc.WriteEnvelope(DefaultVersion())
	_ = enc.StartMap(MapKeyString)
	_ = enc.WriteString("a")
	if err := enc.EndContainer(); err == nil {
		t.Error("expected error when EndContainer is called after a key without a value")
	}
}

// ── NxRefDeserializer e2e paths ──────────────────────────────────────
//
// These exercise the production-path zero-alloc pull API. The same
// complexRecord is serialized via both Serialize and NxStreamingSerializer
// and decoded via NxRefDeserializer; verifyComplexRecordRef walks the ref
// tree and asserts every field's value.

func TestE2E_Serialize_RefDeserializer(t *testing.T) {
	data, err := Serialize(DefaultVersion(), complexRecord())
	if err != nil {
		t.Fatal(err)
	}
	verifyComplexRecordRefBytes(t, data)
}

func TestE2E_Serialize_RefDeserializer_NoHash(t *testing.T) {
	data, err := Serialize(DefaultVersion(), complexRecord(), WithBuildingOptions(OptIndexArrays))
	if err != nil {
		t.Fatal(err)
	}
	verifyComplexRecordRefBytes(t, data)
}

func TestE2E_StreamingSerializer_RefDeserializer(t *testing.T) {
	enc := NewNxStreamingSerializer()
	if err := enc.WriteEnvelope(DefaultVersion()); err != nil {
		t.Fatal(err)
	}
	writeComplexRecordStreaming(enc)
	if err := enc.Finish(); err != nil {
		t.Fatal(err)
	}
	verifyComplexRecordRefBytes(t, enc.BytesUnsafe())
}

// verifyComplexRecordRefBytes is the NxRef-API counterpart to
// verifyComplexRecord. It opens an NxRefDeserializer over data, reads the
// envelope and the first value, and asserts that every field of the
// complex record matches the expected values.
//
//nolint:cyclop,gocyclo,maintidx // single linear walk over 20 fields plus nested objects; flattening hurts readability
func verifyComplexRecordRefBytes(t *testing.T, data []byte) {
	t.Helper()
	ts := time.Date(2024, 6, 3, 12, 30, 45, 123456789, time.UTC)

	d := NewNxRefDeserializer(data)
	if _, err := d.ReadEnvelope(); err != nil {
		t.Fatalf("ReadEnvelope: %v", err)
	}
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if r.Type() != TypeObject {
		t.Fatalf("expected TypeObject, got %v", r.Type())
	}
	if r.Count() != 20 {
		t.Errorf("field count: got %d, want 20", r.Count())
	}

	seen := map[string]bool{}
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		key := strings.Clone(it.KeyUnsafe())
		seen[key] = true
		v := it.Value()
		switch key {
		case "timestamp":
			if v.Type() != TypeTimestamp || !v.Timestamp().Equal(ts) {
				t.Errorf("timestamp: type=%v value=%v", v.Type(), v.Timestamp())
			}
		case "severity":
			if v.Type() != TypeString || v.StrUnsafe() != "WARN" {
				t.Errorf("severity: type=%v value=%q", v.Type(), v.StrUnsafe())
			}
		case "message":
			want := "Connection timeout after 30s — retrying (attempt 3/5)"
			if v.Type() != TypeString || v.StrUnsafe() != want {
				t.Errorf("message: got %q", v.StrUnsafe())
			}
		case "null_field":
			if v.Type() != TypeNull {
				t.Errorf("null_field: type=%v", v.Type())
			}
		case "active":
			if v.Type() != TypeBool || !v.Bool() {
				t.Errorf("active: type=%v value=%v", v.Type(), v.Bool())
			}
		case "retry_count":
			if v.Type() != TypeInt || v.Int() != 3 {
				t.Errorf("retry_count: type=%v value=%d", v.Type(), v.Int())
			}
		case "request_id":
			if v.Type() != TypeID64 || v.ID64() != 0xABCD1234DEAD {
				t.Errorf("request_id: type=%v value=%x", v.Type(), v.ID64())
			}
		case "trace_id":
			hi, lo := v.ID128()
			if v.Type() != TypeID128 || hi != 0xFEDCBA9876543210 || lo != 0x0123456789ABCDEF {
				t.Errorf("trace_id: hi=%x lo=%x", hi, lo)
			}
		case "duration":
			if v.Type() != TypeDuration || v.Duration() != 30*time.Second+500*time.Millisecond {
				t.Errorf("duration: type=%v value=%v", v.Type(), v.Duration())
			}
		case "latency_ms":
			if v.Type() != TypeDouble || v.Double() != 30500.123 {
				t.Errorf("latency_ms: type=%v value=%g", v.Type(), v.Double())
			}
		case "source_ip":
			if v.Type() != TypeIPv4 || v.IPv4() != netip.MustParseAddr("10.0.1.42") {
				t.Errorf("source_ip: type=%v value=%v", v.Type(), v.IPv4())
			}
		case "dest_ip":
			if v.Type() != TypeIPv6 || v.IPv6() != netip.MustParseAddr("2001:db8::1") {
				t.Errorf("dest_ip: type=%v value=%v", v.Type(), v.IPv6())
			}
		case "geopoint":
			lat, lon := v.Geopoint()
			if v.Type() != TypeGeopoint || lat != -33.8688 || lon != 151.2093 {
				t.Errorf("geopoint: lat=%g lon=%g", lat, lon)
			}
		case "stats":
			minV, maxV, _, count := v.SummaryStats()
			if v.Type() != TypeSummaryStats || minV != 0.1 || maxV != 999.9 || count != 1000 {
				t.Errorf("stats: min=%g max=%g count=%d", minV, maxV, count)
			}
		case "tags":
			if v.Type() != TypeArray || v.Count() != 3 {
				t.Errorf("tags: type=%v count=%d", v.Type(), v.Count())
				continue
			}
			wantTags := []string{"network", "timeout", "retry"}
			i := 0
			for ait := v.Array(); ait.HasNext(); {
				if err := ait.Next(); err != nil {
					t.Fatal(err)
				}
				if ait.Value().StrUnsafe() != wantTags[i] {
					t.Errorf("tags[%d]: got %q, want %q", i, ait.Value().StrUnsafe(), wantTags[i])
				}
				i++
			}
		case "error_codes":
			arr := v.IntArray()
			if v.Type() != TypeIntArray || len(arr) != 4 || arr[0] != -1 || arr[2] != 408 {
				t.Errorf("error_codes: %v", arr)
			}
		case "raw_payload":
			b := v.BytesUnsafe()
			if v.Type() != TypeBlob || len(b) != 6 || b[0] != 0xDE {
				t.Errorf("raw_payload: %v", b)
			}
		case "context":
			verifyContextRef(t, v)
		case "timeframe":
			start, end := v.Timeframe()
			if v.Type() != TypeTimeframe || !end.Equal(ts) || !start.Equal(ts.Add(-time.Minute)) {
				t.Errorf("timeframe: start=%v end=%v", start, end)
			}
		case "pair":
			if v.Type() != TypePair {
				t.Errorf("pair: type=%v", v.Type())
				continue
			}
			left, right, err := v.Pair()
			if err != nil {
				t.Fatal(err)
			}
			if left.Type() != TypeString || left.StrUnsafe() != "correlation_id" {
				t.Errorf("pair.left: %q", left.StrUnsafe())
			}
			if right.Type() != TypeLong || right.Long() != 9876543210 {
				t.Errorf("pair.right: %d", right.Long())
			}
		}
	}

	// Sanity: every expected field was visited.
	wantFields := []string{
		"timestamp", "severity", "message", "null_field", "active",
		"retry_count", "request_id", "trace_id", "duration", "latency_ms",
		"source_ip", "dest_ip", "geopoint", "stats", "tags", "error_codes",
		"raw_payload", "context", "timeframe", "pair",
	}
	for _, k := range wantFields {
		if !seen[k] {
			t.Errorf("missing field %q in walked output", k)
		}
	}
}

// verifyContextRef walks the nested `context` sub-object and asserts on
// service / host.name / host.cpu_cores. Used by verifyComplexRecordRefBytes.
func verifyContextRef(t *testing.T, ctx *NxRef) {
	t.Helper()
	if ctx.Type() != TypeObject || ctx.Count() != 4 {
		t.Errorf("context: type=%v count=%d", ctx.Type(), ctx.Count())
		return
	}
	var (
		gotService  string
		gotHostName string
		gotCores    int32
		hostSeen    bool
	)
	for it := ctx.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatal(err)
		}
		switch it.KeyUnsafe() {
		case "service":
			gotService = strings.Clone(it.Value().StrUnsafe())
		case "host":
			hostSeen = true
			h := it.Value()
			if h.Type() != TypeObject || h.Count() != 3 {
				t.Errorf("context.host: type=%v count=%d", h.Type(), h.Count())
				continue
			}
			for hit := h.Object(); hit.HasNext(); {
				if err := hit.Next(); err != nil {
					t.Fatal(err)
				}
				switch hit.KeyUnsafe() {
				case "name":
					gotHostName = strings.Clone(hit.Value().StrUnsafe())
				case "cpu_cores":
					gotCores = hit.Value().Int()
				}
			}
		}
	}
	if gotService != "api-gateway" {
		t.Errorf("context.service: got %q", gotService)
	}
	if !hostSeen {
		t.Errorf("context.host: not seen")
	}
	if gotHostName != "gw-prod-eu-west-03" {
		t.Errorf("context.host.name: got %q", gotHostName)
	}
	if gotCores != 16 {
		t.Errorf("context.host.cpu_cores: got %d", gotCores)
	}
}
