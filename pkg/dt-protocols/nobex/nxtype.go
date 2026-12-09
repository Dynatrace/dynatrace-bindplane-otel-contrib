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

// This file defines wire-format constants for the NobeX binary protocol.
//
// Tag values are the canonical NobeX type signatures.
//

// Plane 000 — Fixed builtin (payload size hard-coded per type).
const (
	NxTypeNull         byte = 0x01 // ordinal 1, no payload
	NxTypeBoolFalse    byte = 0x02 // ordinal 2, no payload
	NxTypeBoolTrue     byte = 0x03 // ordinal 3, no payload
	NxTypeInteger      byte = 0x04 // ordinal 4, 4-byte int32 LE
	NxTypeLong         byte = 0x05 // ordinal 5, 8-byte int64 LE
	NxTypeDouble       byte = 0x06 // ordinal 6, 8-byte float64 LE
	NxTypeTimeframe    byte = 0x07 // ordinal 7, 16 bytes (2×int64 LE, ns since epoch)
	NxTypeTimestamp    byte = 0x08 // ordinal 8, 8-byte int64 LE (ns since epoch)
	NxTypeDuration     byte = 0x09 // ordinal 9, 8-byte int64 LE (ns)
	NxTypeGeopoint     byte = 0x0A // ordinal 10, 16 bytes (2×float64 LE)
	NxTypeIPv4         byte = 0x0B // ordinal 11, 4 bytes
	NxTypeIPv6         byte = 0x0C // ordinal 12, 16 bytes
	NxTypeSummaryStats byte = 0x0D // ordinal 13, 32 bytes (3×float64 + int64)
	NxTypeID64         byte = 0x0E // ordinal 14, 8 bytes
	NxTypeID128        byte = 0x0F // ordinal 15, 16 bytes
	NxTypeAny          byte = 0x1F // ordinal 31, wraps another value
)

// Plane 101 — INT-length encoded (4-byte LE int32 length prefix).
const (
	NxTypeArray        byte = 0xA0 // length + count
	NxTypeIndexedArray byte = 0xA1 // length + count + tablePtr + tableSlot
	NxTypeObject       byte = 0xA2 // length + count
	NxTypeHashedObject byte = 0xA3 // length + count + tablePtr + tableSlot
	NxTypePair         byte = 0xA4 // length only
	NxTypeMap          byte = 0xA5 // length + count + tablePtr + tableSlot + keyType
)

// Plane 110 — VARINT-length encoded (LEB128 prefix).
const (
	NxTypeIntArrayV     byte = 0xC0
	NxTypeStringASCIIV  byte = 0xC1
	NxTypeStringUTF8V   byte = 0xC2
	NxTypeBlobV         byte = 0xC3
	NxTypeSmartscapeIDV byte = 0xC4
)

// Plane 111 — BYTE-length encoded (1-byte uint8 prefix, max 255).
const (
	NxTypeIntArrayB     byte = 0xE0
	NxTypeStringASCIIB  byte = 0xE1
	NxTypeStringUTF8B   byte = 0xE2
	NxTypeBlobB         byte = 0xE3
	NxTypeSmartscapeIDB byte = 0xE4
)

// ── INT-length header layout ──────────────────────────────────────────
// Offsets relative to the start of the value (including signature byte).

const (
	headerOffsetLength    = 1  // int32 LE
	headerOffsetCount     = 5  // int32 LE (upper 8 bits = element type)
	headerOffsetTablePtr  = 9  // int32 LE
	headerOffsetTableSlot = 13 // int32 LE
	headerOffsetKeyInfo   = 17 // int32 LE

	// Preamble sizes (signature + header fields).
	preambleShort = 9  // sig(1) + length(4) + count(4)
	preambleLong  = 17 // sig(1) + length(4) + count(4) + tablePtr(4) + tableSlot(4)
	preambleMap   = 21 // sig(1) + length(4) + count(4) + tablePtr(4) + tableSlot(4) + keyType(4)
	preamblePair  = 5  // sig(1) + length(4)
)

// ── Length / count field flags ─────────────────────────────────────────

const (
	lengthFlagConstant uint32 = 0x80000000
	lengthMask         uint32 = 0x7FFFFFFF

	countElemTypeMask  uint32 = 0xFF000000
	countElemTypeShift        = 24
	countMask          uint32 = 0x00FFFFFF
)

// ── MAP key types ─────────────────────────────────────────────────────
// User-friendly aliases for the supported MAP key types. Pass one of these
// to [NxStreamingSerializer.StartMap] or set [MapValue.KeyType] when
// constructing a MapValue for serialization.
//
// MAP keys may be string, integer or long; the signature byte stored in
// the MAP keyInfo field selects the variant.

const (
	// MapKeyAuto leaves the key type for serialization to infer from the
	// first entry. Equivalent to leaving [MapValue.KeyType] at its zero value.
	MapKeyAuto byte = 0
	// MapKeyString selects STRING keys (ASCII or UTF-8).
	MapKeyString byte = NxTypeStringASCIIV
	// MapKeyInt selects INTEGER (int32) keys.
	MapKeyInt byte = NxTypeInteger
	// MapKeyLong selects LONG (int64) keys.
	MapKeyLong byte = NxTypeLong
)

// ── Building options ──────────────────────────────────────────────────

// BuildingOptions controls optional metadata written during serialization.
type BuildingOptions int

// Serialization options. Pass one or more via [WithBuildingOptions].
const (
	OptHashObjects    BuildingOptions = 1 << 0 // prepend control blocks and append a hash table for O(1) key lookup
	OptStoreHashCodes BuildingOptions = 1 << 1 // store per-field hash codes in the control block
	OptIndexArrays    BuildingOptions = 1 << 2 // append an index table for O(1) element access
	OptOrderObjects   BuildingOptions = 1 << 3 // preserve insertion order (no-op; order is always preserved)

	// OptDefault is the format default: hash objects + index arrays.
	OptDefault = OptHashObjects | OptIndexArrays
)

// ── Nesting depth ────────────────────────────────────────────────────
// maxDepth is the maximum container-nesting depth enforced by both the
// decoder (parser, NxRefDeserializer) and the encoder (serializer, streaming
// serializer). This is the format's maximum path size.
const maxDepth = 16

// ── Hashing ───────────────────────────────────────────────────────────

const hashCapacity = 64

// ── Control block flags (per field in HASHED_OBJECT) ──────────────────
// Each field in a HASHED_OBJECT is preceded by a control block that enables
// hash-based O(1) key lookup with collision chaining.
//
// The flags byte is followed by optional collision pointer (int32) and
// optional hash code (int32), depending on which flag bits are set.

const (
	cbFlagNone       byte = 0x00
	cbFlagHasCollPtr byte = 0x01
	cbFlagHasHash    byte = 0x02
	cbFlagHasOrdinal byte = 0x04
)

// bytelenThreshold is the max payload length for BYTE-length encoding.
// Payloads <= 0x7F use a 1-byte length prefix; longer ones use LEB128 varint.
const bytelenThreshold = 0x7F

// isASCII reports whether s contains only bytes < 0x80.
//
// Reads 8 bytes at a time and checks the high bits in parallel
// For short strings the byte-by-byte tail dominates; the 8-byte chunk only
// matters once strings get longer than the byte-length threshold (128).
func isASCII(s string) bool {
	n := len(s)
	i := 0
	for ; i+8 <= n; i += 8 {
		v := uint64(s[i]) | uint64(s[i+1])<<8 | uint64(s[i+2])<<16 |
			uint64(s[i+3])<<24 | uint64(s[i+4])<<32 | uint64(s[i+5])<<40 |
			uint64(s[i+6])<<48 | uint64(s[i+7])<<56
		if v&0x8080808080808080 != 0 {
			return false
		}
	}
	for ; i < n; i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}
