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
	"io"
	"strings"
	"testing"
)

func TestParseInvalidMagic(t *testing.T) {
	err := testParseErr([]byte{0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01})
	if err == nil {
		t.Fatal("expected error for invalid magic")
	}
}

func TestParseTooShort(t *testing.T) {
	err := testParseErr([]byte{0xD1, 0x50, 0xBE})
	if err == nil {
		t.Fatal("expected error for truncated envelope")
	}
}

func TestParseUnknownTag(t *testing.T) {
	b := []byte{0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00, 0xFF}
	err := testParseErr(b)
	if err == nil {
		t.Fatal("expected error for unknown tag")
	}
}

func TestParseTruncatedLong(t *testing.T) {
	b := []byte{0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00, NxTypeLong, 0x01, 0x02}
	err := testParseErr(b)
	if err == nil {
		t.Fatal("expected error for truncated long")
	}
}

func TestParseTruncatedString(t *testing.T) {
	// Varint string with length 10 but only 2 bytes of data.
	b := []byte{0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00, NxTypeStringASCIIV, 10, 'a', 'b'}
	err := testParseErr(b)
	if err == nil {
		t.Fatal("expected error for truncated string")
	}
}

func TestParseNegativeLength(_ *testing.T) {
	b := []byte{
		0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00,
		NxTypeArray,
		0xFF, 0xFF, 0xFF, 0xFF, // negative length
		0x00, 0x00, 0x00, 0x00, // count
	}
	err := testParseErr(b)
	// Should not panic (negative length masked out).
	_ = err
}

func TestParseEmptyPayload(t *testing.T) {
	// Valid envelope, no value bytes.
	b := []byte{0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00}
	err := testParseErr(b)
	if err == nil {
		t.Fatal("expected error for empty payload")
	}
}

// anyChainPayload returns an envelope followed by n NxTypeAny tags and a
// final NxTypeNull.  Used to test the ANY→ANY→… depth-limit protection in
// both the pull and push decode paths.
func anyChainPayload(n int) []byte {
	hdr := []byte{0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00}
	b := make([]byte, 0, len(hdr)+n+1)
	b = append(b, hdr...)
	for range n {
		b = append(b, NxTypeAny)
	}
	b = append(b, NxTypeNull)
	return b
}

// TestParseAnyWrapsNull verifies that a single NxTypeAny wrapping a NxTypeNull
// is valid and round-trips correctly.
func TestParseAnyWrapsNull(t *testing.T) {
	b := anyChainPayload(1)
	_, val := testParse(t, b)
	if _, ok := val.(NullValue); !ok {
		t.Errorf("expected NullValue through ANY wrapper, got %T", val)
	}
}

// TestParseAnyDepthLimitPullPath verifies that a chain of maxDepth+1
// NxTypeAny tags is rejected in the pull path (NxDeserializer → readValue
// → decodeTag(ANY) → …) with a "max nesting depth" error rather than a Go
// stack overflow.
//
// ANY consumes a depth slot: exactly maxDepth ANYs are allowed (the last
// pushes to nesting=maxDepth and reads its scalar leaf without further
// consumption). The maxDepth+1 case fails before that final push.
func TestParseAnyDepthLimitPullPath(t *testing.T) {
	b := anyChainPayload(maxDepth + 1)
	err := testParseErr(b)
	if err == nil {
		t.Fatal("expected depth-limit error, got nil")
	}
	if !strings.Contains(err.Error(), "max nesting depth") {
		t.Errorf("expected 'max nesting depth' error, got: %v", err)
	}
}

// TestParseAnyMaxValidDepth verifies that a chain of exactly maxDepth
// ANYs (the boundary) is accepted by the pull path.
func TestParseAnyMaxValidDepth(t *testing.T) {
	b := anyChainPayload(maxDepth)
	if err := testParseErr(b); err != nil {
		t.Errorf("pull path: unexpected error for maxDepth ANYs: %v", err)
	}
}

// ── Nested-object depth limit ─────────────────────────────────────────
// Nested OBJECT containers past maxDepth are built from raw bytes,
// because the serializers enforce the depth limit at write time and
// cannot produce such a payload.

// craftDeepObject builds a complete payload (envelope + nested OBJECTs)
// where each level has a single field "k" whose value is the next level,
// terminating in a NULL leaf at the deepest level.
func craftDeepObject(depth int) []byte {
	// Plain OBJECT field layout per level:
	//   sig(1) + length(4) + count(4) + key(3) + value
	// where key = NxTypeStringASCIIB + len(1) + 'k' = 3 bytes.
	const headerBytes = 9 // sig + length + count (preambleShort)
	const keyBytes = 3    // NxTypeStringASCIIB + 0x01 + 'k'

	// Compute body length at each level, from innermost outward.
	// Deepest level body = key(3) + NULL(1) = 4 bytes.
	// Each enclosing level body = key(3) + nestedTotal(headerBytes + nestedBody).
	bodyLen := make([]int, depth+1)
	bodyLen[depth] = keyBytes + 1 // trailing byte = NxTypeNull tag
	for n := depth - 1; n >= 1; n-- {
		bodyLen[n] = keyBytes + headerBytes + bodyLen[n+1]
	}

	var buf []byte
	buf = append(buf, MagicByte0, MagicByte1, MagicByte2, MagicByte3, 0x01, 0x00, 0x00, 0x00)

	le32 := func(v uint32) {
		buf = append(buf, byte(v), byte(v>>8), byte(v>>16), byte(v>>24))
	}

	for n := 1; n <= depth; n++ {
		buf = append(buf, NxTypeObject)
		// length with constant-element-length flag (single child → trivially constant)
		le32(uint32(bodyLen[n]) | lengthFlagConstant)
		// count = 1, element-type signature in high byte.
		elemSig := uint32(NxTypeObject)
		if n == depth {
			elemSig = uint32(NxTypeNull)
		}
		le32(uint32(1) | (elemSig << countElemTypeShift))
		// Field key "k"
		buf = append(buf, NxTypeStringASCIIB, 0x01, 'k')
	}
	// Innermost value: NULL
	buf = append(buf, NxTypeNull)
	return buf
}

// TestObjectMaxDepthCraftedRoundtrip is a Go-only sanity check that the
// hand-crafted bytes for the at-limit case (depth = maxDepth) parse
// cleanly through the pull path.
//
// Note: depth tracking for OBJECT/ARRAY/MAP only fires when iterating
// containers; the top-level read just records the container's byte
// range. A full depth-limit test for nested-object iteration through
// NxRefDeserializer is left for a follow-up — the pull path's existing
// ANY / PAIR depth checks remain enforced.
func TestObjectMaxDepthCraftedRoundtrip(t *testing.T) {
	b := craftDeepObject(maxDepth)
	if _, _, err := testParseValue(b); err != nil {
		t.Errorf("pull path: unexpected error for maxDepth-deep object: %v", err)
	}
}

// testParseValue is like testParseErr but also returns the decoded value
// and Version so a test can assert on contents in addition to no-error.
func testParseValue(data []byte) (Version, Value, error) {
	dec := NewNxDeserializer(data)
	v, err := dec.ReadEnvelope()
	if err != nil {
		return Version{}, nil, err
	}
	val, err := dec.Next()
	if err != nil {
		return v, nil, err
	}
	return v, val, nil
}

// ── NxDeserializer unit tests ─────────────────────────────────────────

func TestDecoderBasic(t *testing.T) {
	data, _ := Serialize(DefaultVersion(), ObjectValue{Fields: []Field{
		{Key: "a", Value: LongValue{V: 1}},
		{Key: "b", Value: LongValue{V: 2}},
	}}, WithBuildingOptions(0))

	dec := NewNxDeserializer(data)
	v, err := dec.ReadEnvelope()
	if err != nil {
		t.Fatal(err)
	}
	if v != DefaultVersion() {
		t.Errorf("version: got %v", v)
	}
	if !dec.HasNext() {
		t.Fatal("expected HasNext=true")
	}
	val, _ := dec.Next()
	obj := val.(ObjectValue)
	if obj.Len() != 2 {
		t.Errorf("fields: got %d, want 2", obj.Len())
	}
	// After the single top-level value, should be EOF.
	_, err = dec.Next()
	if err != io.EOF {
		t.Errorf("expected io.EOF, got %v", err)
	}
}

func TestDecoderReset(t *testing.T) {
	data1, _ := Serialize(DefaultVersion(), StringValue{V: "first"}, WithBuildingOptions(0))
	data2, _ := Serialize(DefaultVersion(), StringValue{V: "second"}, WithBuildingOptions(0))

	dec := NewNxDeserializer(data1)
	_, _ = dec.ReadEnvelope()
	v1, _ := dec.Next()
	if sv, ok := v1.(StringValue); !ok || sv.V != "first" {
		t.Errorf("first: got %v", v1)
	}

	dec.Reset(data2)
	_, _ = dec.ReadEnvelope()
	v2, _ := dec.Next()
	if sv, ok := v2.(StringValue); !ok || sv.V != "second" {
		t.Errorf("second: got %v", v2)
	}
}

func TestDecoderInvalidMagic(t *testing.T) {
	data := []byte{0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00}
	dec := NewNxDeserializer(data)
	_, err := dec.ReadEnvelope()
	if err == nil {
		t.Fatal("expected error for invalid magic")
	}
}

func TestDecoderTooShort(t *testing.T) {
	dec := NewNxDeserializer([]byte{0xD1, 0x50})
	_, err := dec.ReadEnvelope()
	if err == nil {
		t.Fatal("expected error for short buffer")
	}
}
