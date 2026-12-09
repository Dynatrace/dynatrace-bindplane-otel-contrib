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
	"fmt"
	"testing"
)

// nxHashCodeSlow is the reference polynomial hash: h = h*33 + b over signed bytes.
// Used here only for cross-validation of the fast implementation.
func nxHashCodeSlow(data []byte) int32 {
	var h int32
	for _, b := range data {
		h = h*33 + int32(int8(b))
	}
	return h
}

// TestNxHashCodeDeterministic verifies repeatability across inputs.
func TestNxHashCodeDeterministic(t *testing.T) {
	inputs := []string{"", "a", "msg", "severity", "hello world", "héllo"}
	for _, s := range inputs {
		h1 := nxHashCode([]byte(s))
		h2 := nxHashCode([]byte(s))
		if h1 != h2 {
			t.Errorf("nxHashCode(%q) not deterministic: %d vs %d", s, h1, h2)
		}
	}
}

// TestNxHashCodeMatchesSlow verifies the fast port produces the same values
// as the slow reference hash (= h*33 + b over signed bytes).
func TestNxHashCodeMatchesSlow(t *testing.T) {
	// Cover every chunk-size boundary: 0..16 bytes plus a few longer lengths.
	for n := 0; n <= 32; n++ {
		data := make([]byte, n)
		for i := range data {
			// Mix signed and high-bit values to exercise the XOR/sign-flip path.
			data[i] = byte(i*31 + 7)
		}
		got := nxHashCode(data)
		want := nxHashCodeSlow(data)
		if got != want {
			t.Errorf("nxHashCode(% x) = %d, slow = %d", data, got, want)
		}
	}
}

// TestNxHashCodeGolden pins specific values produced by the polynomial
// hash. Manually computed: h = h*33 + signed_byte, starting from 0.
func TestNxHashCodeGolden(t *testing.T) {
	cases := map[string]int32{
		"":      0,
		"a":     97,
		"msg":   122599, // ((0*33+109)*33+115)*33+103
		"abc":   108966, // ((0*33+97)*33+98)*33+99
		"hello": 127086708,
	}
	for s, want := range cases {
		got := nxHashCode([]byte(s))
		if got != want {
			t.Errorf("nxHashCode(%q) = %d, want %d", s, got, want)
		}
	}
}

func TestNxHashCodeEmpty(t *testing.T) {
	h := nxHashCode([]byte{})
	// Empty string: h starts at -4, no chunks, +4, result = 0.
	if h != 0 {
		t.Errorf("nxHashCode(\"\") = %d, want 0", h)
	}
}

func TestNxHashCodeSingleByte(t *testing.T) {
	// h = -4, no chunks, +4 = 0, then h = 0 * 33 + byte
	h := nxHashCode([]byte{'a'})
	if h != 97 { // 'a' = 97
		t.Errorf("nxHashCode(\"a\") = %d, want 97", h)
	}
}

func TestCalculateBinaryHashCode(t *testing.T) {
	for _, h := range []int32{0, 1, -1, 12345, -54321, 0x7FFFFFFF} {
		slot := calculateBinaryHashCode(h)
		if slot >= hashCapacity {
			t.Errorf("calculateBinaryHashCode(%d) = %d, out of range", h, slot)
		}
	}
}

// TestHashedObjectCollision creates fields that collide in the same hash slot
// and verifies the round-trip preserves all fields.
func TestHashedObjectCollision(t *testing.T) {
	// Generate field names and group by slot to find collisions.
	slotFields := make(map[byte][]string)
	for i := 0; i < 200; i++ {
		name := fmt.Sprintf("field_%d", i)
		slot := calculateBinaryHashCode(nxHashCode([]byte(name)))
		slotFields[slot] = append(slotFields[slot], name)
	}

	// Find a slot with at least 3 collisions.
	var collidingKeys []string
	for _, keys := range slotFields {
		if len(keys) >= 3 {
			collidingKeys = keys[:3]
			break
		}
	}
	if len(collidingKeys) == 0 {
		t.Skip("no slot with 3+ collisions found in first 200 field names")
	}

	t.Logf("colliding keys: %v (slot %d)", collidingKeys,
		calculateBinaryHashCode(nxHashCode([]byte(collidingKeys[0]))))

	fields := make([]Field, len(collidingKeys))
	for i, k := range collidingKeys {
		fields[i] = Field{Key: k, Value: LongValue{V: int64(i)}}
	}
	obj := ObjectValue{Fields: fields}
	assertRoundTrip(t, obj, WithBuildingOptions(OptHashObjects))
}

// TestHashedObjectManyFields tests objects with more fields than hash capacity.
func TestHashedObjectManyFields(t *testing.T) {
	fields := make([]Field, 100)
	for i := range fields {
		fields[i] = Field{
			Key:   fmt.Sprintf("key_%03d", i),
			Value: LongValue{V: int64(i * 100)},
		}
	}
	obj := ObjectValue{Fields: fields}
	assertRoundTrip(t, obj, WithBuildingOptions(OptHashObjects))
}

// TestHashedObjectStoreHashCodes tests with the StoreHashCodes option.
func TestHashedObjectStoreHashCodes(t *testing.T) {
	obj := ObjectValue{Fields: []Field{
		{Key: "a", Value: StringValue{V: "alpha"}},
		{Key: "b", Value: StringValue{V: "beta"}},
		{Key: "c", Value: StringValue{V: "gamma"}},
	}}
	assertRoundTrip(t, obj, WithBuildingOptions(OptHashObjects|OptStoreHashCodes))
}

// TestControlBlockWriteFormat verifies the serialized bytes contain control blocks.
func TestControlBlockWriteFormat(t *testing.T) {
	env := DefaultVersion()
	obj := ObjectValue{Fields: []Field{
		{Key: "a", Value: LongValue{V: 1}},
	}}
	b, err := Serialize(env, obj, WithBuildingOptions(OptHashObjects))
	if err != nil {
		t.Fatal(err)
	}
	// After envelope (8) + preamble (17) = byte 25 should be the control block.
	// First field with no collision: flags byte should be 0x00.
	cbPos := versionHeaderSize + preambleLong
	if b[cbPos] != 0x00 {
		t.Errorf("control block flags: got 0x%02X, want 0x00 (no collision, no hash)", b[cbPos])
	}
	// Next byte should be the string tag for "a".
	strPos := cbPos + 1
	if b[strPos] != NxTypeStringASCIIB {
		t.Errorf("after control block: got 0x%02X, want 0x%02X (string tag)", b[strPos], NxTypeStringASCIIB)
	}
}

// TestControlBlockCollisionFormat verifies collision pointer in control block.
func TestControlBlockCollisionFormat(t *testing.T) {
	// Find two keys that hash to the same slot.
	var key1, key2 string
	for i := 0; i < 200; i++ {
		for j := i + 1; j < 200; j++ {
			k1 := fmt.Sprintf("k%d", i)
			k2 := fmt.Sprintf("k%d", j)
			s1 := calculateBinaryHashCode(nxHashCode([]byte(k1)))
			s2 := calculateBinaryHashCode(nxHashCode([]byte(k2)))
			if s1 == s2 {
				key1 = k1
				key2 = k2
				goto found
			}
		}
	}
	t.Skip("no collision pair found")
found:
	t.Logf("collision pair: %q and %q", key1, key2)

	env := DefaultVersion()
	obj := ObjectValue{Fields: []Field{
		{Key: key1, Value: LongValue{V: 1}},
		{Key: key2, Value: LongValue{V: 2}},
	}}
	b, err := Serialize(env, obj, WithBuildingOptions(OptHashObjects))
	if err != nil {
		t.Fatal(err)
	}

	// Parse back and verify both fields are present.
	_, val := testParse(t, b)
	obj2 := val.(ObjectValue)
	if obj2.Len() != 2 {
		t.Fatalf("expected 2 fields, got %d", obj2.Len())
	}
	keys := make([]string, 0, 2)
	for k := range obj2.All() {
		keys = append(keys, k)
	}
	if keys[0] != key1 || keys[1] != key2 {
		t.Errorf("fields: got %q/%q, want %q/%q", keys[0], keys[1], key1, key2)
	}

	// Verify second field's control block has collision pointer flag.
	// Walk the bytes: envelope(8) + preamble(17) + cb1(1) + key1 + value1
	// Then cb2 should have flags & HAS_COLL_PTR set.
	pos := versionHeaderSize + preambleLong
	// Skip first control block (no collision).
	if b[pos] != 0x00 {
		t.Errorf("first cb flags: got 0x%02X, want 0x00", b[pos])
	}
	pos++ // skip cb1
	// Skip key1 string: tag(1) + len(1) + key bytes.
	pos += 2 + len(key1)
	// Skip value1: tag(1) + 8 bytes.
	pos += 9
	// Now at second control block.
	if b[pos]&cbFlagHasCollPtr == 0 {
		t.Errorf("second cb flags: got 0x%02X, expected HAS_COLL_PTR set", b[pos])
	}
}
