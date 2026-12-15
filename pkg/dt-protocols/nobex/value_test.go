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
	"bytes"
	"encoding/binary"
	"testing"
)

// ── SmartscapeID ──────────────────────────────────────────────────────────────

func TestSmartscapeIDRoundTrip(t *testing.T) {
	numeric := int64(0x0014D19AEA1C0001)
	str := "SERVICE"
	sid := NewSmartscapeID(numeric, str)

	if sid.Numeric() != numeric {
		t.Errorf("Numeric: got 0x%016X, want 0x%016X", uint64(sid.Numeric()), uint64(numeric))
	}
	if sid.StringPart() != str {
		t.Errorf("StringPart: got %q, want %q", sid.StringPart(), str)
	}
}

func TestSmartscapeIDWireLayout(t *testing.T) {
	sid := NewSmartscapeID(0x0102030405060708, "AB")
	// Expected: 'A' 'B' then 8 bytes int64 LE.
	want := []byte{'A', 'B', 0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01}
	if !bytes.Equal(sid.V, want) {
		t.Errorf("V: got % X, want % X", sid.V, want)
	}
}

func TestSmartscapeIDParseBack(t *testing.T) {
	numeric := int64(-1)
	str := "PROCESS"
	orig := NewSmartscapeID(numeric, str)

	env := DefaultVersion()
	b, err := Serialize(env, orig)
	if err != nil {
		t.Fatal(err)
	}
	_, val := testParse(t, b)
	sid, ok := val.(SmartscapeIDValue)
	if !ok {
		t.Fatalf("expected SmartscapeIDValue, got %T", val)
	}
	if sid.Numeric() != numeric {
		t.Errorf("Numeric: got %d, want %d", sid.Numeric(), numeric)
	}
	if sid.StringPart() != str {
		t.Errorf("StringPart: got %q, want %q", sid.StringPart(), str)
	}
}

func TestSmartscapeIDShortPayload(t *testing.T) {
	// Malformed: fewer than 8 bytes.
	sid := SmartscapeIDValue{V: []byte{1, 2, 3}}
	if sid.Numeric() != 0 {
		t.Errorf("expected 0 for short payload, got %d", sid.Numeric())
	}
	if sid.StringPart() != "" {
		t.Errorf("expected empty string for short payload, got %q", sid.StringPart())
	}
}

func TestSmartscapeIDEmptyString(t *testing.T) {
	// Zero-length string part: only the 8-byte numeric.
	sid := NewSmartscapeID(42, "")
	if len(sid.V) != 8 {
		t.Fatalf("V length: got %d, want 8", len(sid.V))
	}
	if sid.Numeric() != 42 {
		t.Errorf("Numeric: got %d, want 42", sid.Numeric())
	}
	if sid.StringPart() != "" {
		t.Errorf("StringPart: got %q, want empty", sid.StringPart())
	}
}

// ── Hash table lookup (O(1) ObjectValue.Get on HASHED_OBJECT) ─────────────────

func TestHashedObjectGetSingleField(t *testing.T) {
	obj := ObjectValue{Fields: []Field{
		{Key: "name", Value: StringValue{V: "alice"}},
	}}
	b, err := Serialize(DefaultVersion(), obj, WithBuildingOptions(OptHashObjects))
	if err != nil {
		t.Fatal(err)
	}
	_, val := testParse(t, b)
	parsed := val.(ObjectValue)

	v, ok := parsed.Get("name")
	if !ok {
		t.Fatal("key 'name' not found")
	}
	if sv, ok := v.(StringValue); !ok || sv.V != "alice" {
		t.Errorf("got %#v, want StringValue{V:\"alice\"}", v)
	}

	_, ok = parsed.Get("missing")
	if ok {
		t.Error("expected missing key not found")
	}
}

func TestHashedObjectGetManyFields(t *testing.T) {
	fields := make([]Field, 20)
	for i := range fields {
		fields[i] = Field{Key: fieldName(i), Value: LongValue{V: int64(i)}}
	}
	b, err := Serialize(DefaultVersion(), ObjectValue{Fields: fields}, WithBuildingOptions(OptHashObjects))
	if err != nil {
		t.Fatal(err)
	}
	_, val := testParse(t, b)
	parsed := val.(ObjectValue)

	for i := range fields {
		v, ok := parsed.Get(fieldName(i))
		if !ok {
			t.Errorf("key %q not found", fieldName(i))
			continue
		}
		if lv, ok := v.(LongValue); !ok || lv.V != int64(i) {
			t.Errorf("key %q: got %#v, want LongValue{%d}", fieldName(i), v, i)
		}
	}
}

func TestHashedObjectGetCollision(t *testing.T) {
	// Use the same colliding key pair found in TestControlBlockCollisionFormat.
	var key1, key2 string
	for i := 0; i < 200; i++ {
		for j := i + 1; j < 200; j++ {
			k1, k2 := fieldName(i), fieldName(j)
			if calculateBinaryHashCode(nxHashCode([]byte(k1))) ==
				calculateBinaryHashCode(nxHashCode([]byte(k2))) {
				key1, key2 = k1, k2
				goto found
			}
		}
	}
	t.Skip("no collision pair found in search space")
found:
	obj := ObjectValue{Fields: []Field{
		{Key: key1, Value: LongValue{V: 1}},
		{Key: key2, Value: LongValue{V: 2}},
	}}
	b, err := Serialize(DefaultVersion(), obj, WithBuildingOptions(OptHashObjects))
	if err != nil {
		t.Fatal(err)
	}
	_, val := testParse(t, b)
	parsed := val.(ObjectValue)

	v1, ok := parsed.Get(key1)
	if !ok {
		t.Fatalf("key %q not found", key1)
	}
	if lv, ok := v1.(LongValue); !ok || lv.V != 1 {
		t.Errorf("key %q: got %#v, want LongValue{1}", key1, v1)
	}

	v2, ok := parsed.Get(key2)
	if !ok {
		t.Fatalf("key %q not found", key2)
	}
	if lv, ok := v2.(LongValue); !ok || lv.V != 2 {
		t.Errorf("key %q: got %#v, want LongValue{2}", key2, v2)
	}
}

func TestPlainObjectGetFallback(t *testing.T) {
	// Plain OBJECT (no hash table) must still work via O(n) scan.
	obj := ObjectValue{Fields: []Field{
		{Key: "x", Value: IntValue{V: 99}},
	}}
	b, err := Serialize(DefaultVersion(), obj, WithBuildingOptions(0))
	if err != nil {
		t.Fatal(err)
	}
	_, val := testParse(t, b)
	parsed := val.(ObjectValue)

	v, ok := parsed.Get("x")
	if !ok {
		t.Fatal("key 'x' not found")
	}
	if iv, ok := v.(IntValue); !ok || iv.V != 99 {
		t.Errorf("got %#v, want IntValue{99}", v)
	}
}

// ── Materialize ───────────────────────────────────────────────────────────────

func TestMaterializeScalars(t *testing.T) {
	scalars := []Value{
		NullValue{},
		BoolValue{V: true},
		IntValue{V: 7},
		LongValue{V: -1},
		DoubleValue{V: 3.14},
	}
	for _, v := range scalars {
		m := Materialize(v)
		// Materialize must not panic and must return the same type.
		if m.Type() != v.Type() {
			t.Errorf("Materialize(%T): got type %v, want %v", v, m.Type(), v.Type())
		}
	}
}

func TestMaterializeString(t *testing.T) {
	orig := StringValue{V: "hello"}
	m := Materialize(orig).(StringValue)
	if m.V != "hello" {
		t.Errorf("got %q", m.V)
	}
}

func TestMaterializeDetachesFromBuffer(t *testing.T) {
	obj := ObjectValue{Fields: []Field{
		{Key: "msg", Value: StringValue{V: "keep me"}},
	}}
	b, err := Serialize(DefaultVersion(), obj)
	if err != nil {
		t.Fatal(err)
	}
	_, val := testParse(t, b)
	m := Materialize(val).(ObjectValue)

	// Corrupt the source buffer to verify the materialized value is independent.
	for i := range b {
		b[i] = 0xFF
	}

	v, ok := m.Get("msg")
	if !ok {
		t.Fatal("'msg' not found after buffer corruption")
	}
	if sv, ok := v.(StringValue); !ok || sv.V != "keep me" {
		t.Errorf("got %#v after buffer corruption", v)
	}
}

func TestMaterializeNestedObject(t *testing.T) {
	inner := ObjectValue{Fields: []Field{
		{Key: "inner", Value: LongValue{V: 42}},
	}}
	outer := ObjectValue{Fields: []Field{
		{Key: "outer", Value: inner},
	}}
	b, err := Serialize(DefaultVersion(), outer)
	if err != nil {
		t.Fatal(err)
	}
	_, val := testParse(t, b)
	m := Materialize(val).(ObjectValue)

	// Ensure buf is nil (fully materialized).
	if m.buf != nil {
		t.Error("materialized ObjectValue still has buf set")
	}
	innerVal, ok := m.Get("outer")
	if !ok {
		t.Fatal("key 'outer' missing")
	}
	innerObj, ok := innerVal.(ObjectValue)
	if !ok {
		t.Fatalf("expected ObjectValue, got %T", innerVal)
	}
	if innerObj.buf != nil {
		t.Error("nested materialized ObjectValue still has buf set")
	}
}

func TestMaterializeBlob(t *testing.T) {
	orig := BlobValue{V: []byte{1, 2, 3}}
	b, err := Serialize(DefaultVersion(), orig)
	if err != nil {
		t.Fatal(err)
	}
	_, val := testParse(t, b)
	m := Materialize(val).(BlobValue)

	// Corrupt source buffer; materialized blob must be unaffected.
	for i := range b {
		b[i] = 0
	}
	if !bytes.Equal(m.V, []byte{1, 2, 3}) {
		t.Errorf("blob corrupted: %v", m.V)
	}
}

func TestMaterializeSmartscapeID(t *testing.T) {
	orig := NewSmartscapeID(0xDEADBEEF, "HOST")
	b, err := Serialize(DefaultVersion(), orig)
	if err != nil {
		t.Fatal(err)
	}
	_, val := testParse(t, b)
	m := Materialize(val).(SmartscapeIDValue)

	// Corrupt source buffer.
	for i := range b {
		b[i] = 0
	}
	if m.Numeric() != 0xDEADBEEF {
		t.Errorf("Numeric corrupted: %d", m.Numeric())
	}
	if m.StringPart() != "HOST" {
		t.Errorf("StringPart corrupted: %q", m.StringPart())
	}
}

// ── helpers ───────────────────────────────────────────────────────────────────

func fieldName(i int) string {
	b := make([]byte, 0, 10)
	b = append(b, 'k')
	if i == 0 {
		return "k0"
	}
	var digits [10]byte
	n := 0
	for i > 0 {
		digits[n] = byte('0' + i%10)
		n++
		i /= 10
	}
	for j := n - 1; j >= 0; j-- {
		b = append(b, digits[j])
	}
	return string(b)
}

// Silence unused import warning: encoding/binary is used by SmartscapeID tests.
var _ = binary.LittleEndian

// ── hashedGet cycle-detection tests ──────────────────────────────────────────
//
// A crafted HASHED_OBJECT whose control block has a collision pointer that
// forms a cycle (collPtr == cbPos) would loop forever in hashedGet when
// looking up a key that doesn't match the single entry.  The fix: cap
// iterations at o.count.

// craftCyclicHashedObject returns a complete NobeX payload (envelope +
// HASHED_OBJECT) with one field ("a" = Long(1)) where the control block's
// collision pointer (cbFlagHasCollPtr) is set to cbPos itself, creating a
// self-referential cycle.
func craftCyclicHashedObject() []byte {
	// Layout (absolute byte offsets):
	//   0-7   : envelope
	//   8     : NxTypeHashedObject (objectStart = 8)
	//   9-12  : length field (4 bytes LE)
	//  13-16  : count field (4 bytes LE)
	//  17-20  : tablePtr field (4 bytes LE)
	//  21-24  : tableSlot field (4 bytes LE, always 0)
	//  25     : control block flags = cbFlagHasCollPtr (0x01)
	//  26-29  : collPtr = 17 (LE) — points back to cbPos=17 (self-reference!)
	//  30-32  : key "a" (NxTypeStringASCIIB 0x01 0x61)
	//  33-41  : Long(1)  (NxTypeLong + 8 bytes)
	//  42+    : hash table (mask 8B + sizeIdx 1B + entry 1B)
	//
	// cbPos is relative to objectStart.  preambleLong == 17, so the control
	// block sits immediately after the header: cbPos = 17.

	const cbPos = preambleLong // 17

	le32 := func(v uint32) []byte {
		b := make([]byte, 4)
		binary.LittleEndian.PutUint32(b, v)
		return b
	}
	le64 := func(v uint64) []byte {
		b := make([]byte, 8)
		binary.LittleEndian.PutUint64(b, v)
		return b
	}

	// Control block: flags(1) + collPtr(4) = 5 bytes
	// Key "a": tag(1) + len(1) + byte(1) = 3 bytes
	// Value Long(1): tag(1) + 8 bytes = 9 bytes
	// Field data total = 17 bytes
	const fieldData = 5 + 3 + 9

	// Hash table: mask(8) + sizeIdx(1) + entry(1) = 10 bytes
	const tableLen = 8 + 1 + 1

	tablePtr := cbPos + fieldData                     // 17 + 17 = 34
	length := fieldData + tableLen                    // 27
	lengthWord := uint32(length) | lengthFlagConstant // constant-element flag
	countWord := uint32(1) | uint32(NxTypeLong)<<countElemTypeShift

	// Hash slot for "a"
	slot := calculateBinaryHashCode(nxHashCodeString("a"))
	var mask uint64 = 1 << uint(slot)

	var buf []byte
	buf = append(buf, 0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00) // envelope
	buf = append(buf, NxTypeHashedObject)
	buf = append(buf, le32(lengthWord)...)
	buf = append(buf, le32(countWord)...)
	buf = append(buf, le32(uint32(tablePtr))...)
	buf = append(buf, le32(0)...) // tableSlot

	// Control block: self-referential
	buf = append(buf, cbFlagHasCollPtr)
	buf = append(buf, le32(uint32(cbPos))...) // collPtr = 17 = cbPos itself

	// Key "a"
	buf = append(buf, NxTypeStringASCIIB, 0x01, 'a')
	// Value Long(1)
	buf = append(buf, NxTypeLong)
	buf = append(buf, le64(1)...)

	// Hash table
	buf = append(buf, le64(mask)...)
	buf = append(buf, 0x00)        // sizeIdx = 0 (tablePtr=34 fits in 1 byte)
	buf = append(buf, byte(cbPos)) // entry: cbPos as 1 byte

	return buf
}

// TestHashedGetCyclicChainPresent verifies that Get finds the key even when
// the control block is self-referential — the match occurs on the first
// iteration, before the cycle would repeat.
func TestHashedGetCyclicChainPresent(t *testing.T) {
	data := craftCyclicHashedObject()
	dec := NewNxDeserializer(data)
	if _, err := dec.ReadEnvelope(); err != nil {
		t.Fatal(err)
	}
	val, err := dec.Next()
	if err != nil {
		t.Fatal(err)
	}
	obj := val.(ObjectValue)
	v, found := obj.Get("a")
	if !found {
		t.Fatal("expected to find key 'a', got not found")
	}
	if lv, ok := v.(LongValue); !ok || lv.V != 1 {
		t.Errorf("expected Long(1), got %v", v)
	}
}

// TestHashedGetCyclicChainMissing is the precise reproduction of the bug:
// looking up a key that doesn't match the single entry forces the chain
// traversal to follow collPtr back to the same control block.  Without the
// fix this loops forever; with the fix it terminates and returns (nil, false).
func TestHashedGetCyclicChainMissing(t *testing.T) {
	data := craftCyclicHashedObject()
	dec := NewNxDeserializer(data)
	if _, err := dec.ReadEnvelope(); err != nil {
		t.Fatal(err)
	}
	val, err := dec.Next()
	if err != nil {
		t.Fatal(err)
	}
	obj := val.(ObjectValue)
	// "b" is not in the object; without the cycle-detection fix this hangs.
	_, found := obj.Get("b")
	if found {
		t.Error("expected not found, got found")
	}
}
