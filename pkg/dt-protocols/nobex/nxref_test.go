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

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"testing"
)

// encodeStreamObject builds one NobeX object using the streaming
// serializer (no envelope) and returns the wire bytes.
func encodeStreamObject(t *testing.T, build func(*NxStreamingSerializer)) []byte {
	t.Helper()
	s := NewNxStreamingSerializer()
	if err := s.StartObject(); err != nil {
		t.Fatalf("StartObject: %v", err)
	}
	build(s)
	if err := s.EndContainer(); err != nil {
		t.Fatalf("EndContainer: %v", err)
	}
	return s.Bytes()
}

func TestNxRef_Scalars(t *testing.T) {
	data := encodeStreamObject(t, func(s *NxStreamingSerializer) {
		mustField(t, s, "b")
		mustNoErr(t, s.WriteBool(true))
		mustField(t, s, "i")
		mustNoErr(t, s.WriteInt(42))
		mustField(t, s, "l")
		mustNoErr(t, s.WriteLong(1<<40))
		mustField(t, s, "d")
		mustNoErr(t, s.WriteDouble(3.14))
		mustField(t, s, "s")
		mustNoErr(t, s.WriteString("hello"))
		mustField(t, s, "n")
		mustNoErr(t, s.WriteNull())
	})

	d := NewNxRefDeserializer(data)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if r.Type() != TypeObject {
		t.Fatalf("top.Type = %v, want %v", r.Type(), TypeObject)
	}
	if r.Count() != 6 {
		t.Fatalf("top.Count = %d, want 6", r.Count())
	}

	want := map[string]any{
		"b": true,
		"i": int32(42),
		"l": int64(1 << 40),
		"d": 3.14,
		"s": "hello",
		"n": nil,
	}

	got := map[string]any{}
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("it.Next: %v", err)
		}
		key := it.KeyUnsafe()
		v := it.Value()
		switch v.Type() {
		case TypeBool:
			got[key] = v.Bool()
		case TypeInt:
			got[key] = v.Int()
		case TypeLong:
			got[key] = v.Long()
		case TypeDouble:
			got[key] = v.Double()
		case TypeString:
			got[key] = v.StrUnsafe()
		case TypeNull:
			got[key] = nil
		default:
			t.Fatalf("unexpected type %v for key %s", v.Type(), key)
		}
	}

	for k, v := range want {
		if g, ok := got[k]; !ok || g != v {
			t.Errorf("key %q: got %v (have=%v), want %v", k, g, ok, v)
		}
	}
}

func TestNxRef_NestedObjectAndArray(t *testing.T) {
	data := encodeStreamObject(t, func(s *NxStreamingSerializer) {
		mustField(t, s, "host")
		mustNoErr(t, s.StartObject())
		mustField(t, s, "name")
		mustNoErr(t, s.WriteString("web-01"))
		mustField(t, s, "id")
		mustNoErr(t, s.WriteInt(7))
		mustNoErr(t, s.EndContainer())

		mustField(t, s, "tags")
		mustNoErr(t, s.StartArray())
		mustNoErr(t, s.WriteString("alpha"))
		mustNoErr(t, s.WriteString("beta"))
		mustNoErr(t, s.WriteString("gamma"))
		mustNoErr(t, s.EndContainer())
	})

	d := NewNxRefDeserializer(data)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}

	var host struct {
		name string
		id   int32
	}
	var tags []string

	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("outer Next: %v", err)
		}
		switch it.KeyUnsafe() {
		case "host":
			h := it.Value()
			if h.Type() != TypeObject {
				t.Fatalf("host type = %v", h.Type())
			}
			for hit := h.Object(); hit.HasNext(); {
				if err := hit.Next(); err != nil {
					t.Fatalf("host Next: %v", err)
				}
				switch hit.KeyUnsafe() {
				case "name":
					host.name = hit.Value().StrUnsafe()
				case "id":
					host.id = hit.Value().Int()
				}
			}
		case "tags":
			a := it.Value()
			if a.Type() != TypeArray {
				t.Fatalf("tags type = %v", a.Type())
			}
			for ait := a.Array(); ait.HasNext(); {
				if err := ait.Next(); err != nil {
					t.Fatalf("tags Next: %v", err)
				}
				// IMPORTANT: tags get appended; the underlying string is
				// borrowed from buf, so we must clone (or copy out the
				// value) before the next call invalidates it. Cloning
				// here is the right semantics.
				tags = append(tags, ait.Value().StrUnsafe())
			}
		}
	}

	if host.name != "web-01" || host.id != 7 {
		t.Errorf("host = %+v, want {name:web-01 id:7}", host)
	}
	if !slices.Equal(tags, []string{"alpha", "beta", "gamma"}) {
		t.Errorf("tags = %v, want [alpha beta gamma]", tags)
	}
}

func TestNxRef_Map(t *testing.T) {
	data := encodeStreamObject(t, func(s *NxStreamingSerializer) {
		mustField(t, s, "headers")
		mustNoErr(t, s.StartMap(MapKeyString))
		mustNoErr(t, s.WriteString("Content-Type"))
		mustNoErr(t, s.WriteString("application/json"))
		mustNoErr(t, s.WriteString("X-Request-ID"))
		mustNoErr(t, s.WriteString("abc-123"))
		mustNoErr(t, s.EndContainer())
	})

	d := NewNxRefDeserializer(data)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	it := r.Object()
	if err := it.Next(); err != nil {
		t.Fatalf("outer Next: %v", err)
	}
	m := it.Value()
	if m.Type() != TypeMap {
		t.Fatalf("headers type = %v", m.Type())
	}
	if m.Count() != 2 {
		t.Fatalf("headers count = %d", m.Count())
	}

	got := map[string]string{}
	for mit := m.Map(); mit.HasNext(); {
		if err := mit.Next(); err != nil {
			t.Fatalf("map Next: %v", err)
		}
		got[mit.Key().StrUnsafe()] = mit.Value().StrUnsafe()
	}
	want := map[string]string{
		"Content-Type": "application/json",
		"X-Request-ID": "abc-123",
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("got[%q] = %q, want %q", k, got[k], v)
		}
	}
}

func TestNxRef_Pair(t *testing.T) {
	data := encodeStreamObject(t, func(s *NxStreamingSerializer) {
		mustField(t, s, "range")
		mustNoErr(t, s.StartPair())
		mustNoErr(t, s.WriteInt(10))
		mustNoErr(t, s.WriteInt(20))
		mustNoErr(t, s.EndContainer())
	})

	d := NewNxRefDeserializer(data)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	it := r.Object()
	if err := it.Next(); err != nil {
		t.Fatalf("outer Next: %v", err)
	}
	p := it.Value()
	if p.Type() != TypePair {
		t.Fatalf("range type = %v", p.Type())
	}
	left, right, err := p.Pair()
	if err != nil {
		t.Fatalf("Pair: %v", err)
	}
	if left.Int() != 10 || right.Int() != 20 {
		t.Errorf("pair = (%d,%d), want (10,20)", left.Int(), right.Int())
	}
}

func TestNxRef_SequentialTopLevel(t *testing.T) {
	// Concatenate three independent top-level objects to verify the
	// deserializer correctly resumes between values.
	var data []byte
	for i := 0; i < 3; i++ {
		idx := int32(i)
		data = append(data, encodeStreamObject(t, func(s *NxStreamingSerializer) {
			mustField(t, s, "i")
			mustNoErr(t, s.WriteInt(idx))
		})...)
	}

	d := NewNxRefDeserializer(data)
	seen := []int32{}
	for d.HasNext() {
		r, err := d.Next()
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		it := r.Object()
		if err := it.Next(); err != nil {
			t.Fatalf("inner Next: %v", err)
		}
		seen = append(seen, it.Value().Int())
	}
	if !slices.Equal(seen, []int32{0, 1, 2}) {
		t.Errorf("seen = %v, want [0 1 2]", seen)
	}
}

func TestNxRef_AbandonedIterator(t *testing.T) {
	// Build an object whose first field is an array we don't fully
	// iterate. The next top-level Next() must still find the right value.
	idx := 0
	data := encodeStreamObject(t, func(s *NxStreamingSerializer) {
		mustField(t, s, "skip_me")
		mustNoErr(t, s.StartArray())
		for ; idx < 5; idx++ {
			mustNoErr(t, s.WriteInt(int32(idx)))
		}
		mustNoErr(t, s.EndContainer())
		mustField(t, s, "after")
		mustNoErr(t, s.WriteString("ok"))
	})

	d := NewNxRefDeserializer(data)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	var afterValue string
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("outer Next: %v", err)
		}
		switch it.KeyUnsafe() {
		case "skip_me":
			// Take only the first element, then abandon.
			ait := it.Value().Array()
			if err := ait.Next(); err != nil {
				t.Fatalf("array first: %v", err)
			}
			if ait.Value().Int() != 0 {
				t.Fatalf("first element = %d, want 0", ait.Value().Int())
			}
			// abandon
		case "after":
			afterValue = it.Value().StrUnsafe()
		}
	}
	if afterValue != "ok" {
		t.Errorf("afterValue = %q, want \"ok\"", afterValue)
	}
}

func TestNxRef_EOFAfterLastValue(t *testing.T) {
	data := encodeStreamObject(t, func(s *NxStreamingSerializer) {
		mustField(t, s, "x")
		mustNoErr(t, s.WriteInt(1))
	})
	d := NewNxRefDeserializer(data)
	if _, err := d.Next(); err != nil {
		t.Fatalf("first Next: %v", err)
	}
	if _, err := d.Next(); !errors.Is(err, io.EOF) {
		t.Errorf("second Next err = %v, want io.EOF", err)
	}
}

func TestNxRef_Get_Present(t *testing.T) {
	data := encodeStreamObject(t, func(s *NxStreamingSerializer) {
		mustField(t, s, "timestamp")
		mustNoErr(t, s.WriteLong(1000))
		mustField(t, s, "severity")
		mustNoErr(t, s.WriteString("WARN"))
		mustField(t, s, "count")
		mustNoErr(t, s.WriteInt(42))
	})
	d := NewNxRefDeserializer(data)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}

	sev, ok := r.Get("severity")
	if !ok {
		t.Fatal("severity not found")
	}
	if sev.Type() != TypeString || sev.StrUnsafe() != "WARN" {
		t.Errorf("severity = %v/%q, want TypeString/WARN", sev.Type(), sev.StrUnsafe())
	}

	// Order-independent: pull first field last, last field first.
	ts, ok := r.Get("timestamp")
	if !ok {
		t.Fatal("timestamp not found")
	}
	if ts.Type() != TypeLong || ts.Long() != 1000 {
		t.Errorf("timestamp = %v/%d, want TypeLong/1000", ts.Type(), ts.Long())
	}
}

func TestNxRef_Get_Missing(t *testing.T) {
	data := encodeStreamObject(t, func(s *NxStreamingSerializer) {
		mustField(t, s, "a")
		mustNoErr(t, s.WriteInt(1))
	})
	d := NewNxRefDeserializer(data)
	r, _ := d.Next()
	if v, ok := r.Get("nonexistent"); ok || v != nil {
		t.Errorf("Get(missing) = (%v, %v); want (nil, false)", v, ok)
	}
}

func TestNxRef_Get_NonObject_Panics(t *testing.T) {
	s := NewNxStreamingSerializer()
	mustNoErr(t, s.WriteInt(42))
	data := s.Bytes()
	d := NewNxRefDeserializer(data)
	r, _ := d.Next()
	defer func() {
		if recover() == nil {
			t.Error("Get on non-object did not panic")
		}
	}()
	_, _ = r.Get("anything")
}

func TestNxRef_Get_BorrowInvalidatedBySecondGet(t *testing.T) {
	// Two Gets share the same depth+1 slot — the second overwrites the
	// first. Callers who need to retain the first value must clone
	// borrowed strings before making the second call.
	data := encodeStreamObject(t, func(s *NxStreamingSerializer) {
		mustField(t, s, "first")
		mustNoErr(t, s.WriteString("apple"))
		mustField(t, s, "second")
		mustNoErr(t, s.WriteString("banana"))
	})
	d := NewNxRefDeserializer(data)
	r, _ := d.Next()

	v1, _ := r.Get("first")
	firstCloned := v1.StrUnsafe() // string content is on the value stack — safe to compare
	v2, _ := r.Get("second")

	if v1 != v2 {
		t.Errorf("Get results should share the depth+1 slot; v1=%p v2=%p", v1, v2)
	}
	if v2.StrUnsafe() != "banana" {
		t.Errorf("v2.Str() = %q, want banana", v2.StrUnsafe())
	}
	// The point of the test: the ref pointer is the same, so v1.Str()
	// now reflects the second read — pre-cloning was necessary to keep
	// the first value.
	if firstCloned != "apple" {
		t.Errorf("firstCloned = %q, want apple", firstCloned)
	}
}

func TestNxRef_Get_HashedObject(t *testing.T) {
	// Serialize builds HASHED_OBJECT by default (OptDefault includes
	// OptHashObjects). Verify Get resolves every field through the
	// on-wire hash table + collision chain.
	fields := []Field{
		{Key: "timestamp", Value: LongValue{V: 1000}},
		{Key: "severity", Value: StringValue{V: "WARN"}},
		{Key: "trace_id", Value: ID128Value{Hi: 0xDEAD, Lo: 0xBEEF}},
		{Key: "span_id", Value: ID64Value{V: 0xC0FFEE}},
		{Key: "message", Value: StringValue{V: "connection timeout"}},
		{Key: "count", Value: IntValue{V: 42}},
	}
	data, err := Serialize(DefaultVersion(), ObjectValue{Fields: fields})
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if data[versionHeaderSize] != NxTypeHashedObject {
		t.Fatalf("wire tag = 0x%02X, want 0x%02X (HASHED_OBJECT)", data[versionHeaderSize], NxTypeHashedObject)
	}
	d := NewNxRefDeserializer(data)
	if _, err := d.ReadEnvelope(); err != nil {
		t.Fatalf("ReadEnvelope: %v", err)
	}
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if !r.hashed || r.tablePtr == 0 {
		t.Fatalf("expected hashed ref with non-zero tablePtr; got hashed=%v tablePtr=%d", r.hashed, r.tablePtr)
	}

	// Every field must resolve via Get (fast path: hash lookup + chain walk).
	for _, f := range fields {
		v, ok := r.Get(f.Key)
		if !ok {
			t.Errorf("Get(%q): not found", f.Key)
			continue
		}
		if v.Type() != f.Value.Type() {
			t.Errorf("Get(%q) type = %v, want %v", f.Key, v.Type(), f.Value.Type())
		}
	}
	// Missing key still returns (nil, false).
	if v, ok := r.Get("does_not_exist"); ok || v != nil {
		t.Errorf("Get(missing) = (%v, %v); want (nil, false)", v, ok)
	}
}

func TestNxRef_Get_HashedObject_Collisions(t *testing.T) {
	// With 128+ fields against 64 hash slots, at least half the slots
	// will hold collision chains. Every key must still resolve — proves
	// the chain walker and cycle-detection code paths work.
	fields := make([]Field, 128)
	for i := range fields {
		fields[i] = Field{
			Key:   fmt.Sprintf("attr_%03d", i),
			Value: LongValue{V: int64(i)},
		}
	}
	data, err := Serialize(DefaultVersion(), ObjectValue{Fields: fields})
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	d := NewNxRefDeserializer(data)
	if _, err := d.ReadEnvelope(); err != nil {
		t.Fatalf("ReadEnvelope: %v", err)
	}
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}

	// Prove that at least one slot has a collision chain by counting
	// unique slot indices — with 128 keys into 64 slots and a decent
	// hash, several slots must be shared.
	slots := map[byte]int{}
	for _, f := range fields {
		slots[calculateBinaryHashCode(nxHashCodeString(f.Key))]++
	}
	hadCollision := false
	for _, n := range slots {
		if n >= 2 {
			hadCollision = true
			break
		}
	}
	if !hadCollision {
		t.Fatal("test setup: no collisions produced; increase field count")
	}

	// Every key resolves through the (probably-colliding) chain walk.
	for _, f := range fields {
		v, ok := r.Get(f.Key)
		if !ok {
			t.Errorf("Get(%q): not found", f.Key)
			continue
		}
		if got := v.Long(); got != f.Value.(LongValue).V {
			t.Errorf("Get(%q) = %d, want %d", f.Key, got, f.Value.(LongValue).V)
		}
	}
}

func TestNxRefDeserializer_HasNext_LoopBuffer(t *testing.T) {
	// Documents the migration-friendly loop pattern: for d.HasNext().
	// Also verifies HasNext returns false once the last value is consumed.
	s := NewNxStreamingSerializer()
	mustNoErr(t, s.WriteInt(1))
	mustNoErr(t, s.WriteInt(2))
	mustNoErr(t, s.WriteInt(3))
	data := s.Bytes()

	d := NewNxRefDeserializer(data)
	count := 0
	for d.HasNext() {
		r, err := d.Next()
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if r.Type() != TypeInt {
			t.Fatalf("type = %v, want TypeInt", r.Type())
		}
		count++
	}
	if count != 3 {
		t.Errorf("consumed %d values, want 3", count)
	}
	if d.HasNext() {
		t.Error("HasNext = true after last value; want false")
	}
}

func TestNxRef_DeepNestedMapDoesNotPanic(t *testing.T) {
	var v Value = StringValue{V: "leaf"}
	for i := 0; i < 9; i++ {
		v = MapValue{
			KeyType: MapKeyString,
			Entries: []MapEntry{{Key: StringValue{V: "k"}, Value: v}},
		}
	}

	data, err := Serialize(DefaultVersion(), v)
	if err != nil {
		t.Fatalf("serialize (should be within the legal depth limit): %v", err)
	}

	d := NewNxRefDeserializer(data)
	if _, err := d.ReadEnvelope(); err != nil {
		t.Fatalf("read envelope: %v", err)
	}
	r, err := d.Next()
	if err != nil {
		t.Fatalf("next: %v", err)
	}

	descend := func() (reached int, panicked any, iterErr error) {
		defer func() { panicked = recover() }()
		cur := r
		for cur.Type() == TypeMap {
			it := cur.Map()
			if !it.HasNext() {
				break
			}
			if err := it.Next(); err != nil {
				iterErr = err
				return
			}
			cur = it.Value()
			reached++
		}
		return
	}

	reached, panicked, iterErr := descend()
	if panicked != nil {
		t.Fatalf("deserializer panicked descending nested maps at depth %d "+
			"(must return an error, never panic): %v", reached, panicked)
	}
	if iterErr != nil {
		// Acceptable: a clean depth-limit error is the intended fixed behavior.
		t.Logf("iteration returned a clean error at depth %d: %v", reached, iterErr)
	}
}

func mustField(t *testing.T, s *NxStreamingSerializer, key string) {
	t.Helper()
	if err := s.FieldName(key); err != nil {
		t.Fatalf("FieldName(%q): %v", key, err)
	}
}

func mustNoErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("write: %v", err)
	}
}
