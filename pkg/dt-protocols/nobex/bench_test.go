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

// Micro-benchmarks for the serializer and the zero-alloc NxRefDeserializer.

import (
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"
)

// ── Serialize benchmarks ─────────────────────────────────────────────

func BenchmarkSerializeNull(b *testing.B) {
	env := DefaultVersion()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = Serialize(env, NullValue{})
	}
}

func BenchmarkSerializeFlatObject(b *testing.B) {
	env := DefaultVersion()
	obj := ObjectValue{Fields: []Field{
		{Key: "timestamp", Value: TimestampValue{V: time.Now().UTC()}},
		{Key: "severity", Value: StringValue{V: "INFO"}},
		{Key: "message", Value: StringValue{V: "User logged in successfully"}},
		{Key: "user.id", Value: LongValue{V: 12345}},
		{Key: "source", Value: StringValue{V: "auth-service"}},
		{Key: "ip", Value: IPv4Value{V: netip.MustParseAddr("192.168.1.1")}},
		{Key: "duration_ms", Value: DoubleValue{V: 42.5}},
		{Key: "active", Value: BoolValue{V: true}},
		{Key: "count", Value: IntValue{V: 7}},
		{Key: "trace_id", Value: ID128Value{Hi: 123, Lo: 456}},
	}}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = Serialize(env, obj)
	}
}

func BenchmarkSerializeFlatObjectNoHash(b *testing.B) {
	env := DefaultVersion()
	obj := ObjectValue{Fields: []Field{
		{Key: "timestamp", Value: TimestampValue{V: time.Now().UTC()}},
		{Key: "severity", Value: StringValue{V: "INFO"}},
		{Key: "message", Value: StringValue{V: "User logged in successfully"}},
		{Key: "user.id", Value: LongValue{V: 12345}},
		{Key: "source", Value: StringValue{V: "auth-service"}},
	}}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = Serialize(env, obj, WithBuildingOptions(0))
	}
}

func BenchmarkSerializeNestedObject(b *testing.B) {
	env := DefaultVersion()
	obj := ObjectValue{Fields: []Field{
		{Key: "outer", Value: ObjectValue{Fields: []Field{
			{Key: "inner", Value: ObjectValue{Fields: []Field{
				{Key: "value", Value: StringValue{V: "deep"}},
			}}},
		}}},
	}}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = Serialize(env, obj)
	}
}

func BenchmarkSerializeLargeArray(b *testing.B) {
	env := DefaultVersion()
	elems := make([]Value, 1000)
	for i := range elems {
		elems[i] = LongValue{V: int64(i)}
	}
	arr := ArrayValue{Elements: elems}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = Serialize(env, arr)
	}
}

// BenchmarkSerializeLargeArrayPreSized shows the [WithInitialCapacity]
// option's effect on large payloads — sizing the buffer up-front avoids
// the doubling reallocations of the underlying slice.
func BenchmarkSerializeLargeArrayPreSized(b *testing.B) {
	env := DefaultVersion()
	elems := make([]Value, 1000)
	for i := range elems {
		elems[i] = LongValue{V: int64(i)}
	}
	arr := ArrayValue{Elements: elems}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = Serialize(env, arr, WithInitialCapacity(16<<10))
	}
}

// ── NxRefDeserializer benchmarks ─────────────────────────────────────
//
// Alloc accounting for [NxRefDeserializer.Next] + [NxObjectIter.Next]:
//
//   - Constructing the deserializer: 1 alloc for the *NxRefDeserializer
//     itself when `b.N` iterations re-create one each loop.
//   - Per [NxRefDeserializer.Reset]: 1 alloc (24 B) for the fresh
//     *sliceSource. The source is stored behind the byteSource interface
//     inside the parser, so the concrete value escapes to the heap —
//     Go's escape analysis can't prove otherwise across an interface
//     field. The _Reset variants therefore report 1 alloc/op, not 0.
//   - Per top-level value: 0 allocs. Scalar accessors and field-key
//     accessors borrow from the buffer via unsafe.String.
//   - Per [NxRef.IntArray] call: 1 alloc (the freshly-decoded []int32 —
//     endianness conversion cannot be zero-copy).
//   - Per container iteration step: 0 allocs (iterators are returned by
//     value and stay on the caller's stack).
//
// The tight-loop _Reset benchmarks make the sliceSource cost look
// dominant — for a fairer view of the receiver's real workload, where
// one deserializer processes many records before being discarded, see
// [BenchmarkParseBatchLifecycle], which construction cost lives outside
// the b.N loop and measures pure per-batch decode throughput.
//
// A regression that adds allocs to the base scalar/object path will
// surface here immediately.

// BenchmarkParseFlatObject decodes a flat 5-field object via
// NxRefDeserializer and inspects each field, mirroring the realistic
// receiver workload.
func BenchmarkParseFlatObject(b *testing.B) {
	env := DefaultVersion()
	obj := ObjectValue{Fields: []Field{
		{Key: "timestamp", Value: TimestampValue{V: time.Now().UTC()}},
		{Key: "severity", Value: StringValue{V: "INFO"}},
		{Key: "message", Value: StringValue{V: "User logged in successfully"}},
		{Key: "user.id", Value: LongValue{V: 12345}},
		{Key: "source", Value: StringValue{V: "auth-service"}},
	}}
	data, _ := Serialize(env, obj)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		d := NewNxRefDeserializer(data)
		_, _ = d.ReadEnvelope()
		r, _ := d.Next()
		for it := r.Object(); it.HasNext(); {
			_ = it.Next()
			_ = it.KeyUnsafe()
			_ = it.Value().Type()
		}
	}
}

// BenchmarkParseFlatObject_Reset reuses the deserializer across
// iterations — the realistic hot path for a receiver that processes
// many records.
func BenchmarkParseFlatObject_Reset(b *testing.B) {
	env := DefaultVersion()
	obj := ObjectValue{Fields: []Field{
		{Key: "timestamp", Value: TimestampValue{V: time.Now().UTC()}},
		{Key: "severity", Value: StringValue{V: "INFO"}},
		{Key: "message", Value: StringValue{V: "User logged in successfully"}},
		{Key: "user.id", Value: LongValue{V: 12345}},
		{Key: "source", Value: StringValue{V: "auth-service"}},
	}}
	data, _ := Serialize(env, obj)
	d := NewNxRefDeserializer(data)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		d.Reset(data)
		_, _ = d.ReadEnvelope()
		r, _ := d.Next()
		for it := r.Object(); it.HasNext(); {
			_ = it.Next()
			_ = it.KeyUnsafe()
			_ = it.Value().Type()
		}
	}
}

func BenchmarkRoundTripFlatObject(b *testing.B) {
	env := DefaultVersion()
	obj := ObjectValue{Fields: []Field{
		{Key: "timestamp", Value: TimestampValue{V: time.Now().UTC()}},
		{Key: "severity", Value: StringValue{V: "INFO"}},
		{Key: "message", Value: StringValue{V: "User logged in successfully"}},
		{Key: "user.id", Value: LongValue{V: 12345}},
		{Key: "source", Value: StringValue{V: "auth-service"}},
	}}
	data, _ := Serialize(env, obj)
	d := NewNxRefDeserializer(nil)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = Serialize(env, obj)
		d.Reset(data)
		_, _ = d.ReadEnvelope()
		_, _ = d.Next()
	}
}

// BenchmarkParseLargeHashedObject verifies that a 50-field hashed
// object stays at zero per-iteration allocs after the initial parser
// state (with Reset).
func BenchmarkParseLargeHashedObject(b *testing.B) {
	fields := make([]Field, 50)
	for i := range fields {
		fields[i] = Field{
			Key:   fmt.Sprintf("field_%02d", i),
			Value: LongValue{V: int64(i * 100)},
		}
	}
	data, _ := Serialize(DefaultVersion(), ObjectValue{Fields: fields})
	d := NewNxRefDeserializer(nil)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		d.Reset(data)
		_, _ = d.ReadEnvelope()
		r, _ := d.Next()
		for it := r.Object(); it.HasNext(); {
			_ = it.Next()
			_ = it.Value().Long()
		}
	}
}

// BenchmarkParseDeepNesting verifies that nesting depth does not add
// allocs. Each container level pushes onto the deserializer's preallocated
// ref slot array; no per-level allocation occurs.
func BenchmarkParseDeepNesting(b *testing.B) {
	var build func(depth int) Value
	build = func(depth int) Value {
		if depth == 0 {
			return LongValue{V: 42}
		}
		return ObjectValue{Fields: []Field{
			{Key: "nested", Value: build(depth - 1)},
			{Key: "sibling", Value: StringValue{V: "leaf"}},
		}}
	}
	data, _ := Serialize(DefaultVersion(), build(6))
	d := NewNxRefDeserializer(nil)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		d.Reset(data)
		_, _ = d.ReadEnvelope()
		r, _ := d.Next()
		walkObject(r)
	}
}

// BenchmarkParseIntArrays documents that each [NxRef.IntArray] call
// costs exactly 1 allocation (the []int32 slice — endianness conversion
// can't be zero-copy). The sub-benchmarks make the per-array cost
// visible and prevent silent regression.
func BenchmarkParseIntArrays(b *testing.B) {
	for _, n := range []int{0, 1, 3} {
		n := n
		b.Run(fmt.Sprintf("arrays=%d", n), func(b *testing.B) {
			fields := make([]Field, n)
			for i := range fields {
				fields[i] = Field{
					Key:   fmt.Sprintf("arr_%d", i),
					Value: IntArrayValue{V: []int32{1, 2, 3, 4, 5, 6, 7, 8}},
				}
			}
			obj := ObjectValue{Fields: append(
				[]Field{{Key: "ts", Value: TimestampValue{V: time.Now()}}},
				fields...,
			)}
			data, _ := Serialize(DefaultVersion(), obj)
			d := NewNxRefDeserializer(nil)
			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				d.Reset(data)
				_, _ = d.ReadEnvelope()
				r, _ := d.Next()
				for it := r.Object(); it.HasNext(); {
					_ = it.Next()
					if it.Value().Type() == TypeIntArray {
						_ = it.Value().IntArray()
					}
				}
			}
		})
	}
}

// BenchmarkParseLogRecord uses a realistic log record covering every
// scalar type plus nested containers. This is the closest to a
// production BIRB record and gives the best single-number latency
// signal.
func BenchmarkParseLogRecord(b *testing.B) {
	ts := time.Date(2024, 6, 3, 12, 30, 45, 0, time.UTC)
	rec := ObjectValue{Fields: []Field{
		{Key: "timestamp", Value: TimestampValue{V: ts}},
		{Key: "severity", Value: StringValue{V: "WARN"}},
		{Key: "message", Value: StringValue{V: "Connection timeout after 30s — retrying"}},
		{Key: "duration", Value: DurationValue{V: 30 * time.Second}},
		{Key: "request_id", Value: ID128Value{Hi: 0xFEDC, Lo: 0xABCD}},
		{Key: "source_ip", Value: IPv4Value{V: netip.MustParseAddr("10.0.1.42")}},
		{Key: "dest_ip", Value: IPv6Value{V: netip.MustParseAddr("2001:db8::1")}},
		{Key: "stats", Value: SummaryStatsValue{Min: 0.1, Max: 999.9, Sum: 12345, Count: 50}},
		{Key: "tags", Value: ArrayValue{Elements: []Value{
			StringValue{V: "network"}, StringValue{V: "timeout"}, StringValue{V: "retry"},
		}}},
		{Key: "attrs", Value: ObjectValue{Fields: []Field{
			{Key: "service", Value: StringValue{V: "api-gateway"}},
			{Key: "region", Value: StringValue{V: "eu-west-1"}},
			{Key: "retry", Value: IntValue{V: 3}},
		}}},
	}}
	data, _ := Serialize(DefaultVersion(), rec)
	d := NewNxRefDeserializer(nil)
	b.Logf("payload: %d bytes", len(data))
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		d.Reset(data)
		_, _ = d.ReadEnvelope()
		r, _ := d.Next()
		walkObject(r)
	}
}

// BenchmarkParseBatchOfRecords simulates the BIRB hot path: an indexed
// array of 100 log objects. This is the shape of a decompressed IRB
// payload.
func BenchmarkParseBatchOfRecords(b *testing.B) {
	ts := time.Now().UTC()
	records := make([]Value, 100)
	for i := range records {
		records[i] = ObjectValue{Fields: []Field{
			{Key: "seq", Value: LongValue{V: int64(i)}},
			{Key: "ts", Value: TimestampValue{V: ts}},
			{Key: "msg", Value: StringValue{V: "log entry " + strings.Repeat("x", 20)}},
			{Key: "sev", Value: StringValue{V: "INFO"}},
			{Key: "active", Value: BoolValue{V: i%2 == 0}},
		}}
	}
	data, _ := Serialize(DefaultVersion(), ArrayValue{Elements: records})
	d := NewNxRefDeserializer(nil)
	b.Logf("payload: %d bytes, %d records", len(data), len(records))
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		d.Reset(data)
		_, _ = d.ReadEnvelope()
		r, _ := d.Next()
		walkArray(r)
	}
}

// BenchmarkParseBatchLifecycle models the receiver's realistic hot
// path: one deserializer processes a whole batch, then is discarded.
// Setup — construction, envelope read, top-level [NxRefDeserializer.Next]
// — happens once, outside b.N. Each iteration only re-walks the
// already-decoded array via the [NxRef] re-iteration guarantee.
//
// This is the fair per-batch throughput number: the tight-loop
// _Reset benchmarks pay a 24-byte sliceSource escape per iteration
// that would amortize away in production, where one deserializer
// typically handles thousands of records before being discarded.
// Divide ns/op by the record count (100) for per-record decode cost.
func BenchmarkParseBatchLifecycle(b *testing.B) {
	ts := time.Now().UTC()
	records := make([]Value, 100)
	for i := range records {
		records[i] = ObjectValue{Fields: []Field{
			{Key: "seq", Value: LongValue{V: int64(i)}},
			{Key: "ts", Value: TimestampValue{V: ts}},
			{Key: "msg", Value: StringValue{V: "log entry " + strings.Repeat("x", 20)}},
			{Key: "sev", Value: StringValue{V: "INFO"}},
			{Key: "active", Value: BoolValue{V: i%2 == 0}},
		}}
	}
	data, _ := Serialize(DefaultVersion(), ArrayValue{Elements: records})
	d := NewNxRefDeserializer(data)
	_, _ = d.ReadEnvelope()
	root, _ := d.Next()
	b.Logf("payload: %d bytes, %d records", len(data), len(records))
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		walkArray(root)
	}
}

// BenchmarkNxRefGet measures [NxRef.Get] on HASHED_OBJECT (produced
// by default Serialize) at first / mid / last / miss positions across
// container sizes. Confirms two invariants:
//
//   - Zero allocs per call: Get reuses the deserializer's depth+1 slot.
//   - Amortized O(1): times are flat across n, not proportional to n.
//     (Collisions can add a small constant chain-walk cost.)
//
// Comparison to a naive linear scan is stark: n=64/last used to run
// ~1900 ns; the hash-table path runs ~50 ns. Miss is even cheaper
// (~11 ns) since an empty slot in the CompactIntTable mask short-
// circuits before any chain traversal.
func BenchmarkNxRefGet(b *testing.B) {
	for _, n := range []int{4, 16, 64} {
		n := n
		fields := make([]Field, n)
		for i := range fields {
			fields[i] = Field{
				Key:   fmt.Sprintf("field_%02d", i),
				Value: LongValue{V: int64(i)},
			}
		}
		data, _ := Serialize(DefaultVersion(), ObjectValue{Fields: fields})
		d := NewNxRefDeserializer(data)
		_, _ = d.ReadEnvelope()
		root, _ := d.Next()

		cases := []struct{ label, key string }{
			{"first", "field_00"},
			{"mid", fmt.Sprintf("field_%02d", n/2)},
			{"last", fmt.Sprintf("field_%02d", n-1)},
			{"miss", "not_present"},
		}
		for _, c := range cases {
			c := c
			b.Run(fmt.Sprintf("n=%d/%s", n, c.label), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					v, _ := root.Get(c.key)
					if v != nil {
						_ = v.Type()
					}
				}
			})
		}
	}
}

// BenchmarkParseLargeString verifies that long strings (>127 bytes,
// using varint length prefix instead of byte prefix) do not add
// allocations — string contents are borrowed via unsafe.String.
func BenchmarkParseLargeString(b *testing.B) {
	obj := ObjectValue{Fields: []Field{
		{Key: "short", Value: StringValue{V: "hi"}},
		{Key: "medium", Value: StringValue{V: strings.Repeat("m", 128)}},
		{Key: "long", Value: StringValue{V: strings.Repeat("x", 512)}},
	}}
	data, _ := Serialize(DefaultVersion(), obj)
	d := NewNxRefDeserializer(nil)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		d.Reset(data)
		_, _ = d.ReadEnvelope()
		r, _ := d.Next()
		for it := r.Object(); it.HasNext(); {
			_ = it.Next()
			_ = it.Value().StrUnsafe()
		}
	}
}

// ── Bench helpers ────────────────────────────────────────────────────

// walkObject recursively walks an object ref, touching every field.
// Used by benchmarks that want to measure the full traversal cost.
//
//nolint:gocyclo // exhaustive switch over the wire types
func walkObject(r *NxRef) {
	switch r.Type() {
	case TypeObject:
		for it := r.Object(); it.HasNext(); {
			_ = it.Next()
			_ = it.KeyUnsafe()
			walkObject(it.Value())
		}
	case TypeArray:
		for it := r.Array(); it.HasNext(); {
			_ = it.Next()
			walkObject(it.Value())
		}
	case TypeMap:
		for it := r.Map(); it.HasNext(); {
			_ = it.Next()
			walkObject(it.Key())
			walkObject(it.Value())
		}
	case TypePair:
		l, ri, _ := r.Pair()
		walkObject(l)
		walkObject(ri)
	default:
		// scalar — touch the type so the compiler can't elide the read.
		_ = r.Type()
	}
}

// walkArray drives walkObject for arrays only.
func walkArray(r *NxRef) {
	for it := r.Array(); it.HasNext(); {
		_ = it.Next()
		walkObject(it.Value())
	}
}
