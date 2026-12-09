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
	"encoding/binary"
	"slices"
	"testing"
)

// ── helpers ────────────────────────────────────────────────────────────

// makeCompactTable builds the wire bytes for a CompactIntTable with the
// given mask, sizeIdx, and values (one per populated slot, in slot order).
func makeCompactTable(mask uint64, sizeIdx byte, values []int) []byte {
	buf := make([]byte, 9)
	binary.LittleEndian.PutUint64(buf[:8], mask)
	buf[8] = sizeIdx
	for _, v := range values {
		switch sizeIdx {
		case sizeIndexByte:
			buf = append(buf, byte(v))
		case sizeIndexShort:
			b := make([]byte, 2)
			binary.LittleEndian.PutUint16(b, uint16(v))
			buf = append(buf, b...)
		case sizeIndexInt:
			b := make([]byte, 4)
			binary.LittleEndian.PutUint32(b, uint32(v))
			buf = append(buf, b...)
		}
	}
	return buf
}

// asciiKeyBytes returns the wire encoding of a short ASCII string key.
func asciiKeyBytes(s string) []byte {
	buf := make([]byte, 2+len(s))
	buf[0] = NxTypeStringASCIIB
	buf[1] = byte(len(s))
	copy(buf[2:], s)
	return buf
}

// collisionChainBuf builds a 35-byte buffer with three chained control blocks:
//
//	offset 10 → coll ptr → 20
//	offset 20 → coll ptr → 30
//	offset 30 → no coll ptr (end of chain)
func collisionChainBuf() []byte {
	buf := make([]byte, 35)
	buf[10] = cbFlagHasCollPtr
	binary.LittleEndian.PutUint32(buf[11:], uint32(int32(20)))
	buf[20] = cbFlagHasCollPtr
	binary.LittleEndian.PutUint32(buf[21:], uint32(int32(30)))
	buf[30] = cbFlagNone
	return buf
}

// ── controlBlockSize ───────────────────────────────────────────────────

func TestControlBlockSize(t *testing.T) {
	cases := []struct {
		name  string
		flags byte
		want  int
	}{
		{"no_flags", cbFlagNone, 1},
		{"has_coll_ptr", cbFlagHasCollPtr, 5},
		{"has_hash", cbFlagHasHash, 5},
		{"has_ordinal", cbFlagHasOrdinal, 5},
		{"coll_ptr+hash", cbFlagHasCollPtr | cbFlagHasHash, 9},
		{"coll_ptr+ordinal", cbFlagHasCollPtr | cbFlagHasOrdinal, 9},
		{"hash+ordinal", cbFlagHasHash | cbFlagHasOrdinal, 9},
		{"all", cbFlagHasCollPtr | cbFlagHasHash | cbFlagHasOrdinal, 13},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := controlBlockSize(tc.flags); got != tc.want {
				t.Errorf("controlBlockSize(0x%02X) = %d, want %d", tc.flags, got, tc.want)
			}
		})
	}
}

// ── readCompactTableSlot ───────────────────────────────────────────────

func TestReadCompactTableSlot_Unpopulated(t *testing.T) {
	// Slot 5 is not in the mask — expect (0, true).
	mask := uint64(1 << 3) // only slot 3 populated
	buf := makeCompactTable(mask, sizeIndexByte, []int{42})
	d := NewNxRefDeserializer(buf)

	got, ok := d.readCompactTableSlot(0, 5)
	if !ok || got != 0 {
		t.Errorf("unpopulated slot: got (%d, %v), want (0, true)", got, ok)
	}
}

func TestReadCompactTableSlot_ByteWidth(t *testing.T) {
	slot := byte(7)
	mask := uint64(1 << slot)
	buf := makeCompactTable(mask, sizeIndexByte, []int{123})
	d := NewNxRefDeserializer(buf)

	got, ok := d.readCompactTableSlot(0, slot)
	if !ok || got != 123 {
		t.Errorf("byte-width slot: got (%d, %v), want (123, true)", got, ok)
	}
}

func TestReadCompactTableSlot_ShortWidth(t *testing.T) {
	slot := byte(2)
	mask := uint64(1 << slot)
	buf := makeCompactTable(mask, sizeIndexShort, []int{1000})
	d := NewNxRefDeserializer(buf)

	got, ok := d.readCompactTableSlot(0, slot)
	if !ok || got != 1000 {
		t.Errorf("short-width slot: got (%d, %v), want (1000, true)", got, ok)
	}
}

func TestReadCompactTableSlot_IntWidth(t *testing.T) {
	slot := byte(15)
	mask := uint64(1 << slot)
	buf := makeCompactTable(mask, sizeIndexInt, []int{70000})
	d := NewNxRefDeserializer(buf)

	got, ok := d.readCompactTableSlot(0, slot)
	if !ok || got != 70000 {
		t.Errorf("int-width slot: got (%d, %v), want (70000, true)", got, ok)
	}
}

func TestReadCompactTableSlot_CompactIndexSelection(t *testing.T) {
	// Slots 3 and 7 both populated; verify compactIdx selects the right value.
	mask := uint64(1<<3 | 1<<7)
	buf := makeCompactTable(mask, sizeIndexByte, []int{42, 99})
	d := NewNxRefDeserializer(buf)

	if got, ok := d.readCompactTableSlot(0, 3); !ok || got != 42 {
		t.Errorf("slot 3: got (%d, %v), want (42, true)", got, ok)
	}
	if got, ok := d.readCompactTableSlot(0, 7); !ok || got != 99 {
		t.Errorf("slot 7: got (%d, %v), want (99, true)", got, ok)
	}
}

func TestReadCompactTableSlot_NonZeroTableAbs(t *testing.T) {
	// Table at offset 5 — verifies absolute positioning is used.
	slot := byte(3)
	mask := uint64(1 << slot)
	tableBuf := makeCompactTable(mask, sizeIndexByte, []int{77})
	buf := make([]byte, 5+len(tableBuf))
	copy(buf[5:], tableBuf)
	d := NewNxRefDeserializer(buf)

	got, ok := d.readCompactTableSlot(5, slot)
	if !ok || got != 77 {
		t.Errorf("non-zero tableAbs: got (%d, %v), want (77, true)", got, ok)
	}
}

func TestReadCompactTableSlot_InvalidSizeIndex(t *testing.T) {
	slot := byte(0)
	mask := uint64(1 << slot)
	buf := makeCompactTable(mask, sizeIndexByte, []int{0})
	buf[8] = 3 // override to invalid sizeIdx
	d := NewNxRefDeserializer(buf)

	got, ok := d.readCompactTableSlot(0, slot)
	if ok || got != 0 {
		t.Errorf("invalid sizeIdx: got (%d, %v), want (0, false)", got, ok)
	}
}

func TestReadCompactTableSlot_TruncatedHead(t *testing.T) {
	// Buffer shorter than 9 bytes — can't read mask+sizeIdx.
	d := NewNxRefDeserializer([]byte{0x01, 0x00, 0x00, 0x00})
	got, ok := d.readCompactTableSlot(0, 0)
	if ok || got != 0 {
		t.Errorf("truncated head: got (%d, %v), want (0, false)", got, ok)
	}
}

func TestReadCompactTableSlot_TruncatedValueBytes(t *testing.T) {
	// sizeIdx=int (4 bytes per entry) but only 2 bytes available after the header.
	mask := uint64(1 << 0)
	buf := make([]byte, 9+2) // 9-byte header + 2 bytes (need 4 for int-width)
	binary.LittleEndian.PutUint64(buf[:8], mask)
	buf[8] = sizeIndexInt
	d := NewNxRefDeserializer(buf)

	got, ok := d.readCompactTableSlot(0, 0)
	if ok || got != 0 {
		t.Errorf("truncated value: got (%d, %v), want (0, false)", got, ok)
	}
}

// ── readCollisionPtr ───────────────────────────────────────────────────

func TestReadCollisionPtr_OutOfBounds(t *testing.T) {
	buf := make([]byte, 10)
	d := NewNxRefDeserializer(buf)
	// cbAbs=10 == containerEnd=10 → out of bounds.
	got, ok := readCollisionPtr(d, 10, 0, 10)
	if ok || got != 0 {
		t.Errorf("at containerEnd: got (%d, %v), want (0, false)", got, ok)
	}
}

func TestReadCollisionPtr_BeforeContainerStart(t *testing.T) {
	buf := make([]byte, 10)
	d := NewNxRefDeserializer(buf)
	// cbAbs=3 < containerStart=5 → out of bounds.
	got, ok := readCollisionPtr(d, 3, 5, 10)
	if ok || got != 0 {
		t.Errorf("before containerStart: got (%d, %v), want (0, false)", got, ok)
	}
}

func TestReadCollisionPtr_NoCollisionPtr(t *testing.T) {
	buf := []byte{cbFlagNone}
	d := NewNxRefDeserializer(buf)
	got, ok := readCollisionPtr(d, 0, 0, len(buf))
	if !ok || got != 0 {
		t.Errorf("no coll ptr: got (%d, %v), want (0, true)", got, ok)
	}
}

func TestReadCollisionPtr_ValidPtr(t *testing.T) {
	var buf [5]byte
	buf[0] = cbFlagHasCollPtr
	binary.LittleEndian.PutUint32(buf[1:], uint32(int32(42)))
	d := NewNxRefDeserializer(buf[:])

	got, ok := readCollisionPtr(d, 0, 0, len(buf))
	if !ok || got != 42 {
		t.Errorf("valid ptr: got (%d, %v), want (42, true)", got, ok)
	}
}

func TestReadCollisionPtr_NegativePtr(t *testing.T) {
	// Collision pointers are signed int32 (backward reference is valid on wire).
	var buf [5]byte
	buf[0] = cbFlagHasCollPtr
	ptrVal := int32(-8)
	binary.LittleEndian.PutUint32(buf[1:], uint32(ptrVal))
	d := NewNxRefDeserializer(buf[:])

	got, ok := readCollisionPtr(d, 0, 0, len(buf))
	if !ok || got != -8 {
		t.Errorf("negative ptr: got (%d, %v), want (-8, true)", got, ok)
	}
}

func TestReadCollisionPtr_TruncatedPtrBytes(t *testing.T) {
	// Flags indicate a collision ptr but buffer has fewer than 4 bytes for it.
	buf := []byte{cbFlagHasCollPtr, 0x01, 0x02, 0x03} // need 4 bytes, have 3
	d := NewNxRefDeserializer(buf)

	got, ok := readCollisionPtr(d, 0, 0, len(buf))
	if ok || got != 0 {
		t.Errorf("truncated ptr bytes: got (%d, %v), want (0, false)", got, ok)
	}
}

// ── advanceHare ────────────────────────────────────────────────────────

func TestAdvanceHare_ZeroHare(t *testing.T) {
	d := NewNxRefDeserializer([]byte{0x00})
	newHare, stop := advanceHare(d, 0, 5, 0, 0, 1)
	if stop || newHare != 0 {
		t.Errorf("hare=0: got (%d, %v), want (0, false)", newHare, stop)
	}
}

func TestAdvanceHare_EndOfChainHop1(t *testing.T) {
	buf := collisionChainBuf()
	d := NewNxRefDeserializer(buf)
	// hare=30 (end of chain): hop1 reads no coll ptr → end of hare's chain.
	newHare, stop := advanceHare(d, 0, 10, 30, 0, len(buf))
	if stop || newHare != 0 {
		t.Errorf("end-of-chain hop1: got (%d, %v), want (0, false)", newHare, stop)
	}
}

func TestAdvanceHare_EndOfChainHop2(t *testing.T) {
	buf := collisionChainBuf()
	d := NewNxRefDeserializer(buf)
	// hare=20: hop1→30, hop2 at 30 has no coll ptr → end of hare's chain.
	newHare, stop := advanceHare(d, 0, 10, 20, 0, len(buf))
	if stop || newHare != 0 {
		t.Errorf("end-of-chain hop2: got (%d, %v), want (0, false)", newHare, stop)
	}
}

func TestAdvanceHare_CycleDetected(t *testing.T) {
	buf := collisionChainBuf()
	d := NewNxRefDeserializer(buf)
	// hare=10, tortoise=30: hop1→20, hop2→30, hare==tortoise → cycle.
	newHare, stop := advanceHare(d, 0, 30, 10, 0, len(buf))
	if !stop || newHare != 0 {
		t.Errorf("cycle detected: got (%d, %v), want (0, true)", newHare, stop)
	}
}

func TestAdvanceHare_Advances(t *testing.T) {
	buf := collisionChainBuf()
	d := NewNxRefDeserializer(buf)
	// hare=10, tortoise=5 (not in chain): hop1→20, hop2→30, 30≠5 → advance.
	newHare, stop := advanceHare(d, 0, 5, 10, 0, len(buf))
	if stop || newHare != 30 {
		t.Errorf("advances: got (%d, %v), want (30, false)", newHare, stop)
	}
}

func TestAdvanceHare_OutOfBoundsHop1(t *testing.T) {
	buf := collisionChainBuf()
	d := NewNxRefDeserializer(buf)
	// hare=100: base+hare=100 >= containerEnd → readCollisionPtr returns !ok.
	newHare, stop := advanceHare(d, 0, 10, 100, 0, len(buf))
	if !stop || newHare != 0 {
		t.Errorf("out-of-bounds hop1: got (%d, %v), want (0, true)", newHare, stop)
	}
}

// ── keyMatchesAt ───────────────────────────────────────────────────────

func TestKeyMatchesAt_Match(t *testing.T) {
	key := "hello"
	buf := asciiKeyBytes(key)
	d := NewNxRefDeserializer(buf)
	if !d.keyMatchesAt(0, key) {
		t.Error("expected match for identical key")
	}
}

func TestKeyMatchesAt_Mismatch(t *testing.T) {
	buf := asciiKeyBytes("hello")
	d := NewNxRefDeserializer(buf)
	if d.keyMatchesAt(0, "world") {
		t.Error("expected no match for different key")
	}
}

func TestKeyMatchesAt_EmptyKey(t *testing.T) {
	buf := asciiKeyBytes("")
	d := NewNxRefDeserializer(buf)
	if !d.keyMatchesAt(0, "") {
		t.Error("expected match for empty key")
	}
	if d.keyMatchesAt(0, "a") {
		t.Error("expected no match for non-empty key against empty")
	}
}

func TestKeyMatchesAt_NonZeroOffset(t *testing.T) {
	prefix := []byte{0xFF, 0xFF, 0xFF} // noise before the key
	keybuf := asciiKeyBytes("abc")
	buf := slices.Concat(prefix, keybuf)
	d := NewNxRefDeserializer(buf)
	if !d.keyMatchesAt(len(prefix), "abc") {
		t.Error("expected match at non-zero offset")
	}
}

func TestKeyMatchesAt_TruncatedKeyBuffer(t *testing.T) {
	// Tag says 5 bytes but only 2 bytes follow.
	buf := []byte{NxTypeStringASCIIB, 5, 'a', 'b'}
	d := NewNxRefDeserializer(buf)
	if d.keyMatchesAt(0, "ab") {
		t.Error("expected false on truncated key buffer")
	}
}

func TestKeyMatchesAt_OutOfBoundsPosition(t *testing.T) {
	buf := asciiKeyBytes("abc")
	d := NewNxRefDeserializer(buf)
	if d.keyMatchesAt(len(buf)+1, "abc") {
		t.Error("expected false for out-of-bounds position")
	}
}

func TestKeyMatchesAt_DoesNotAdvanceParserPos(t *testing.T) {
	// keyMatchesAt must restore the parser position after reading.
	buf := asciiKeyBytes("xyz")
	d := NewNxRefDeserializer(buf)
	d.p.pos = 0
	_ = d.keyMatchesAt(0, "xyz")
	if d.p.pos != 0 {
		t.Errorf("parser pos mutated by keyMatchesAt: got %d, want 0", d.p.pos)
	}
}

// ── lookupHashed ───────────────────────────────────────────────────────

func TestLookupHashed_EmptyContainer(t *testing.T) {
	// tablePtr=0 triggers the early-return guard inside lookupHashed.
	d := NewNxRefDeserializer(nil)
	r := &d.refs[0]
	r.tablePtr = 0
	got, ok := d.lookupHashed(r, "key")
	if ok || got != nil {
		t.Errorf("tablePtr=0: got (%v, %v), want (nil, false)", got, ok)
	}
}

func TestLookupHashed_PreloadFailure(t *testing.T) {
	// containerEnd beyond the buffer — the preload slice call fails.
	d := NewNxRefDeserializer([]byte{0x00, 0x00, 0x00})
	r := &d.refs[0]
	r.tablePtr = 1
	r.containerStart = 0
	r.containerEnd = 100 // beyond buffer
	r.headerStart = 0
	got, ok := d.lookupHashed(r, "key")
	if ok || got != nil {
		t.Errorf("preload failure: got (%v, %v), want (nil, false)", got, ok)
	}
}

// ── findKeyInChain ─────────────────────────────────────────────────────

func TestFindKeyInChain_OutOfBoundsPos(t *testing.T) {
	// Chain-start position lies outside the container bounds — must not panic.
	data, err := Serialize(DefaultVersion(), ObjectValue{Fields: []Field{
		{Key: "x", Value: IntValue{V: 1}},
	}}, WithBuildingOptions(OptHashObjects))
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

	got, ok := d.findKeyInChain(r, "x", r.containerEnd+100)
	if ok || got != nil {
		t.Errorf("out-of-bounds pos: got (%v, %v), want (nil, false)", got, ok)
	}
}
