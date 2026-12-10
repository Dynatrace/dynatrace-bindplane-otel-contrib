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

// Wire format pin tests: exact byte sequences for specific structural cases,
// computed from first principles.
//
// A failure here means the serializer produces structurally incorrect output:
// wrong length semantics, wrong COUNT packing, wrong tablePtr, or wrong
// empty-container layout.

import (
	"bytes"
	"encoding/binary"
	"testing"
)

// TestWireOBJECT pins the exact bytes for a minimal plain OBJECT, asserting
// length semantics: length = pos - start - prefixLength (excludes the
// count field), and count packs the canonical element type signature.
func TestWireObjectPlain(t *testing.T) {
	env := DefaultVersion()
	obj := ObjectValue{Fields: []Field{{Key: "a", Value: LongValue{V: 1}}}}
	got, err := Serialize(env, obj, WithBuildingOptions(0)) // plain OBJECT
	if err != nil {
		t.Fatal(err)
	}

	// Compute the expected payload from first principles.
	// Version header (8) + OBJECT prefix (9) + key (3) + value (9) = 29.
	// Plain OBJECT prefix = sig(1) + length(4) + count(4) = 9.
	//   length = (29 - 8) - 9 = 12  (key+value bytes only)
	//   count  = 1 | (LONG_sig << 24) = 1 | (0x05 << 24) = 0x05000001
	// Key "a": ASCII_BYTE tag + len + 'a' = 0xE1 0x01 0x61
	// Value 1L: LONG tag + 8-byte LE = 0x05 0x01 0x00 ... 0x00
	want := []byte{
		// envelope
		0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00,
		// OBJECT signature
		NxTypeObject,
		// length = 12, little-endian, no constant-length flag (entries are differing lengths? no, only one entry)
		// With 1 entry constLen tracking ends with constLen=12 > 0 → flag SET.
		0x0C, 0x00, 0x00, 0x80, // 0x8000000C
		// count + element sig
		0x01, 0x00, 0x00, 0x05,
		// key "a"
		NxTypeStringASCIIB, 0x01, 0x61,
		// value 1L
		NxTypeLong, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
	}
	if !bytes.Equal(got, want) {
		t.Errorf("OBJECT wire bytes mismatch:\n got  % X\n want % X", got, want)
	}
}

// TestWireHashedObject pins the exact bytes for a minimal HASHED_OBJECT,
// asserting that the control block, hash table mask, and CompactIntTable
// are emitted in the canonical order and layout.
func TestWireHashedObjectSingleField(t *testing.T) {
	env := DefaultVersion()
	obj := ObjectValue{Fields: []Field{{Key: "a", Value: LongValue{V: 1}}}}
	got, err := Serialize(env, obj, WithBuildingOptions(OptHashObjects))
	if err != nil {
		t.Fatal(err)
	}

	// HASHED_OBJECT prefix = sig(1) + length(4) + count(4) + tablePtr(4) + tableSlot(4) = 17.
	// Field layout: controlBlock(1) + key(3) + value(9) = 13 bytes of data.
	// Then trailing hash table: mask(8) + sizeIdx(1) + 1 entry — slot value
	// fits in 1 byte (table ptr is small) so 1 byte per entry = total 10 bytes.
	// length = data + table = 13 + 10 = 23.
	// containerEnd = 17 + 23 = 40 bytes after start (after envelope = byte 48).
	// tablePtr = 17 + 13 = 30 (relative to OBJECT start).

	// Compute slot for "a".
	slot := calculateBinaryHashCode(nxHashCode([]byte("a")))
	// Slot mask:
	var mask uint64 = 1 << uint(slot)
	maskBytes := make([]byte, 8)
	binary.LittleEndian.PutUint64(maskBytes, mask)

	// Slot value = position of control block = 17 (immediately after prefix).
	want := []byte{
		// envelope
		0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00,
		// HASHED_OBJECT signature
		NxTypeHashedObject,
		// length = 23 | CONSTANT_ELEMENT_LENGTH (single element trivially constant)
		0x17, 0x00, 0x00, 0x80,
		// count: 1 element, LONG element type packed into high byte (0x05000001)
		0x01, 0x00, 0x00, 0x05,
		// tablePtr = 30
		0x1E, 0x00, 0x00, 0x00,
		// tableSlot = 0
		0x00, 0x00, 0x00, 0x00,
		// control block flags = 0 (no coll ptr, no hash)
		0x00,
		// key "a"
		NxTypeStringASCIIB, 0x01, 0x61,
		// value 1L
		NxTypeLong, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
	}
	want = append(want, maskBytes...)
	// sizeIdx for tablePtr=30 (≤ 0xFF) = 0 (1 byte per entry)
	want = append(want, 0x00)
	// single entry: control block pos = 17
	want = append(want, 0x11)

	if !bytes.Equal(got, want) {
		t.Errorf("HASHED_OBJECT wire bytes mismatch:\n got  % X\n want % X", got, want)
	}
}

// TestWirePair verifies PAIR length semantics: prefix = sig + length only.
func TestWirePair(t *testing.T) {
	env := DefaultVersion()
	pair := PairValue{Left: IntValue{V: 0x11223344}, Right: IntValue{V: 0x55667788}}
	got, err := Serialize(env, pair)
	if err != nil {
		t.Fatal(err)
	}

	// PAIR prefix = sig(1) + length(4) = 5.
	// Payload: 2 × (INTEGER tag + 4 bytes) = 10.
	// length = (envelope+container) - envelope - prefix = 15 - 5 = 10.
	want := []byte{
		// envelope
		0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00,
		// PAIR signature
		NxTypePair,
		// length = 10 | CONSTANT_ELEMENT_LENGTH (both elements 5 bytes)
		0x0A, 0x00, 0x00, 0x80,
		// left = 0x11223344 (LE)
		NxTypeInteger, 0x44, 0x33, 0x22, 0x11,
		// right = 0x55667788 (LE)
		NxTypeInteger, 0x88, 0x77, 0x66, 0x55,
	}
	if !bytes.Equal(got, want) {
		t.Errorf("PAIR wire bytes mismatch:\n got  % X\n want % X", got, want)
	}
}

// TestWireEmptyArray verifies that empty containers omit the trailing table
// (tablePtr = 0) and use ANY (0x1F) as the element-type signature.
func TestWireEmptyHashedObject(t *testing.T) {
	env := DefaultVersion()
	obj := ObjectValue{Fields: nil}
	got, err := Serialize(env, obj, WithBuildingOptions(OptHashObjects))
	if err != nil {
		t.Fatal(err)
	}
	// Prefix only, no data, no table. length = 0.
	want := []byte{
		0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00,
		NxTypeHashedObject,
		0x00, 0x00, 0x00, 0x00, // length = 0 (no CONSTANT flag since count==0)
		0x00, 0x00, 0x00, 0x1F, // count = 0 | (ANY << 24) = 0x1F000000
		0x00, 0x00, 0x00, 0x00, // tablePtr = 0
		0x00, 0x00, 0x00, 0x00, // tableSlot = 0
	}
	if !bytes.Equal(got, want) {
		t.Errorf("empty HASHED_OBJECT wire bytes mismatch:\n got  % X\n want % X", got, want)
	}
}
