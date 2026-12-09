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
	"unsafe"
)

// nxHashCodeString computes nxHashCode over the bytes of a string without
// allocating an intermediate []byte. Equivalent to nxHashCode([]byte(s))
// but avoids the copy.
func nxHashCodeString(s string) int32 {
	if s == "" {
		return nxHashCode(nil)
	}
	// unsafe.StringData / unsafe.Slice give us a []byte view of the string's
	// backing bytes; safe because nxHashCode only reads, never writes.
	return nxHashCode(unsafe.Slice(unsafe.StringData(s), len(s))) // #nosec G103 -- read-only view of the string bytes
}

// nxHashCode computes the NobeX hash code for a byte slice.
//
// The algorithm is the polynomial hash h = h*33 + b with two twists:
//   - bytes are read in 8/4/2/1 chunks (SIMD-friendly).
//   - each chunked byte is XOR-ed with 0x80 to flip the sign bit, then
//     a -4/+4 offset on h compensates so the final result matches the
//     simple polynomial form computed over signed bytes.
//
// All multi-byte reads are little-endian. Intermediate values are kept in
// int64; the final cast to int32 yields the same bits as 32-bit
// arithmetic with wraparound, because lower-32-bit equivalence is
// preserved by addition/multiplication.
func nxHashCode(data []byte) int32 {
	var h int64 = -4
	offset := 0
	remaining := len(data)

	// Process 8 bytes at a time.
	for remaining >= 8 {
		b := getLong(data, offset) ^ signFlipMask
		b = (b&byteSelMask1)*pow1 + ((b >> 8) & byteSelMask1)
		b = (b&byteSelMask2)*pow2 + ((b >> 16) & byteSelMask2)
		h = h*pow8 + int64(int32(b))*pow4 + int64(int32(b>>32))
		remaining -= 8
		offset += 8
	}

	// Process 4 bytes.
	if remaining >= 4 {
		b := int64(uint32(getInt(data, offset))) ^ 0x80808080
		b = (b&byteSelMask1i)*pow1 + ((b >> 8) & byteSelMask1i)
		b = (b&0x0000FFFF)*pow2 + (b >> 16)
		h = h*pow4 + b
		remaining -= 4
		offset += 4
	}

	// Process 2 bytes.
	if remaining >= 2 {
		b := int64(getChar(data, offset)) ^ 0x00008080
		h = h*pow2 + (b&0xFF)*pow1 + (b >> 8)
		remaining -= 2
		offset += 2
	}

	// Compensate -4 starting offset; together with the per-byte +128 in
	// chunks, this makes the chunked sum match the simple polynomial.
	h += 4

	// Process remaining 1 byte (no XOR — sign-extended as in slow path).
	if remaining >= 1 {
		h = h*pow1 + int64(int8(data[offset]))
	}

	return int32(h)
}

// calculateBinaryHashCode folds a 32-bit hash code into a 0..63 slot index.
func calculateBinaryHashCode(hashCode int32) byte {
	v := hashCode ^ (hashCode >> 8)
	return byte(v) & capacityMask
}

// hashCodeForInteger / hashCodeForLong compute MAP slot
// indices for INTEGER and LONG keys, and to store the per-entry hash
// code in control blocks when OptStoreHashCodes is set.
//
//	hashCodeForInteger(v) = v                        // identity
//	hashCodeForLong(v)    = low32(v) ^ high32(v)
//
// These are NOT the same as running nxHashCode over the LE bytes — the
// byte-polynomial hash is only used for STRING keys.

func hashCodeForInteger(v int32) int32 {
	return v
}

func hashCodeForLong(v int64) int32 {
	u := uint64(v)
	return int32(u) ^ int32(u>>32)
}

// ── Hash constants ────────────────────────────────────────────────────

const (
	pow1 int64 = 33            // 33^1
	pow2 int64 = 1089          // 33^2
	pow4 int64 = 1185921       // 33^4
	pow8 int64 = 1406408618241 // 33^8

	signFlipMask  int64 = -0x7F7F7F7F7F7F7F80 // bit pattern 0x8080808080808080
	byteSelMask1  int64 = 0x00FF00FF00FF00FF
	byteSelMask2  int64 = 0x0000FFFF0000FFFF
	byteSelMask1i int64 = 0x00FF00FF // 32-bit variant for 4-byte chunks

	capacityMask byte = hashCapacity - 1 // 63
)

// Little-endian readers
// on byte arrays.

func getLong(b []byte, off int) int64 {
	return int64(binary.LittleEndian.Uint64(b[off:]))
}

func getInt(b []byte, off int) int32 {
	return int32(binary.LittleEndian.Uint32(b[off:]))
}

func getChar(b []byte, off int) uint16 {
	return binary.LittleEndian.Uint16(b[off:])
}
