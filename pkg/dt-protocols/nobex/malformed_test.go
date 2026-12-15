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

// Regression tests for malformed input: payloads that are truncated, carry a
// corrupted length or count, or come from a buggy writer. Each test encodes a
// bound (an allocation, an error instead of a panic) rather than a specific
// message, so any parser that holds the bound passes.

import (
	"bytes"
	"math"
	"runtime"
	"strings"
	"testing"
)

var nxEnvelope = []byte{0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00}

func le32(v uint32) []byte {
	return []byte{byte(v), byte(v >> 8), byte(v >> 16), byte(v >> 24)}
}

// containerHeader9 builds a short INT-length container header: signature,
// body length, count.
func containerHeader9(sig byte, length, count uint32) []byte {
	b := []byte{sig}
	b = append(b, le32(length)...)
	return append(b, le32(count)...)
}

// allocated returns the bytes allocated while f runs.
func allocated(f func()) uint64 {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// A container cannot hold more elements than it has bytes: every element takes
// at least one. A count that says otherwise comes from a corrupted header, and
// callers size slices from Len().
func TestMalformed_CountExceedsLength(t *testing.T) {
	// MAP: signature, length, count, then tablePtr, tableSlot and keyInfo.
	mapHeader := append(containerHeader9(NxTypeMap, 0, 0xFFFFFF), make([]byte, 12)...)

	cases := map[string][]byte{
		"array":  containerHeader9(NxTypeArray, 0, 0xFFFFFF),
		"object": containerHeader9(NxTypeObject, 0, 0xFFFFFF),
		"map":    mapHeader,
	}
	for name, payload := range cases {
		t.Run(name, func(t *testing.T) {
			data := append(append([]byte{}, nxEnvelope...), payload...)

			if err := testParseErr(data); err == nil {
				t.Fatal("value tree: expected an error: count 16M with an empty body")
			}

			d := NewNxRefDeserializer(data)
			if _, err := d.ReadEnvelope(); err != nil {
				t.Fatal(err)
			}
			if _, err := d.Next(); err == nil {
				t.Fatal("NxRef: expected an error: count 16M with an empty body")
			}
		})
	}
}

// A count that is merely large, and backed by enough bytes, still parses: the
// check must only refuse counts the bytes cannot hold.
func TestMalformed_CountWithinLengthStillParses(t *testing.T) {
	// Three one-byte elements (NULL) in an array whose body is exactly three bytes.
	payload := append(containerHeader9(NxTypeArray, 3, 3), NxTypeNull, NxTypeNull, NxTypeNull)
	data := append(append([]byte{}, nxEnvelope...), payload...)
	if err := testParseErr(data); err != nil {
		t.Fatalf("value tree: %v", err)
	}
}

// Materialize must size its slices from the container's byte length, not from
// the wire count.
func TestMalformed_MaterializeDoesNotTrustCount(t *testing.T) {
	buf := append(append([]byte{}, nxEnvelope...), containerHeader9(NxTypeArray, 0, 0xFFFFFF)...)
	arr := ArrayValue{buf: buf, start: len(buf), end: len(buf), count: 0xFFFFFF}
	obj := ObjectValue{buf: buf, start: len(buf), end: len(buf), count: 0xFFFFFF}
	mp := MapValue{buf: buf, start: len(buf), end: len(buf), count: 0xFFFFFF}

	for name, v := range map[string]Value{"array": arr, "object": obj, "map": mp} {
		t.Run(name, func(t *testing.T) {
			if n := allocated(func() { _ = Materialize(v) }); n > 1<<20 {
				t.Fatalf("Materialize of a %d byte input allocated %d bytes", len(buf), n)
			}
		})
	}
}

// A corrupted length can claim far more than the stream holds. The window must
// grow with the bytes actually delivered, not with the claim, and the byte cap
// must refuse the claim before memory is committed to it.
func TestMalformed_StreamingWindowDoesNotTrustDeclaredLength(t *testing.T) {
	// ASCII varint string declaring 1 GiB, followed by a few bytes.
	hdr := []byte{NxTypeStringASCIIV, 0x80, 0x80, 0x80, 0x80, 0x04}
	data := append(append([]byte{}, hdr...), []byte("only a few bytes")...)

	for name, capBytes := range map[string]int64{"cap 1KiB": 1 << 10, "no cap": 0} {
		t.Run(name, func(t *testing.T) {
			var err error
			n := allocated(func() {
				d := NewStreamingNxRefDeserializer(bytes.NewReader(data), capBytes)
				_, err = d.Next()
			})
			if err == nil {
				t.Fatal("expected an error for a truncated string")
			}
			if n > 4<<20 {
				t.Fatalf("allocated %d bytes for a %d byte input (declared length 1 GiB)", n, len(data))
			}
			if capBytes > 0 && !strings.Contains(err.Error(), "byte cap") {
				t.Fatalf("expected the byte cap error, got %v", err)
			}
		})
	}
}

// A legitimate value larger than the initial window must still stream through,
// growing the window as it goes.
func TestMalformed_StreamingWindowStillHoldsLargeValues(t *testing.T) {
	const size = 3 * defaultWindowCapacity
	body := strings.Repeat("x", size)
	data := append([]byte{NxTypeStringASCIIV, 0x80, 0x80, 0x0C}, body...) // varint 196608 = 3*64KiB

	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 0)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if got := r.StrUnsafe(); len(got) != size {
		t.Fatalf("string length = %d, want %d", len(got), size)
	}
}

// A bounds check written as pos+n > len wraps around for large values (at far
// smaller numbers on 32-bit builds) and lets the read through to a slice
// expression that panics. Positions near the top of the int range stand in for
// that here.
func TestMalformed_SliceBoundsDoNotOverflow(t *testing.T) {
	src := newSliceSource(make([]byte, 16))
	for _, tc := range []struct{ pos, n int }{
		{math.MaxInt - 5, 10},
		{8, math.MaxInt},
		{math.MaxInt, math.MaxInt},
	} {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("slice(%d, %d) panicked: %v", tc.pos, tc.n, r)
				}
			}()
			if _, err := src.slice(tc.pos, tc.n); err == nil {
				t.Errorf("slice(%d, %d) succeeded on a 16 byte buffer", tc.pos, tc.n)
			}
		}()
	}

	ws := newWindowedSource(bytes.NewReader(make([]byte, 16)), 0)
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("windowed slice panicked: %v", r)
			}
		}()
		if _, err := ws.slice(0, math.MaxInt); err == nil {
			t.Error("windowed slice(0, MaxInt) succeeded on a 16 byte stream")
		}
	}()
}
