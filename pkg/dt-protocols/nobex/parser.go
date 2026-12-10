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
	"fmt"
	"math"
	"net/netip"
	"time"
	"unsafe"
)

// parser.go contains the internal byte-level NobeX decoder.
// The public deserialization API is [NxDeserializer] in deserializer.go.
//
// Container values ([ArrayValue], [ObjectValue], [MapValue]) are decoded
// lazily: the parser records the position and count from each container
// header and skips the payload immediately. Children are decoded on demand
// when the caller iterates via [ArrayValue.All], [ObjectValue.All], etc.
// This avoids allocating any
// intermediate structs for containers you never inspect.
//
// Leaf values (scalars, strings, blobs) are returned as zero-copy views into
// the source buffer wherever possible: strings point directly into the buffer
// without copying, and blob / SmartscapeID payloads are sub-slices.
//

// ── parser ────────────────────────────────────────────────────────────

type parser struct {
	src     byteSource
	pos     int
	nesting int
}

// readEnvelope reads and validates the 8-byte NobeX header at the
// current source, advances the cursor past it, and returns the
// decoded [Version]. Shared implementation for the value-tree and
// ref-based deserializers — see [NxDeserializer.ReadEnvelope] and
// [NxRefDeserializer.ReadEnvelope] for the public API.
//
// Must be called with the cursor at offset 0; enforces this to catch
// misuse where the parser has already consumed bytes.
func (p *parser) readEnvelope() (Version, error) {
	if p.pos != 0 {
		return Version{}, fmt.Errorf("nobex: ReadEnvelope called at offset %d (must be 0)", p.pos)
	}
	b, err := p.src.slice(0, versionHeaderSize)
	if err != nil {
		return Version{}, fmt.Errorf("nobex: buffer too short for header: %w", err)
	}
	if b[0] != MagicByte0 || b[1] != MagicByte1 || b[2] != MagicByte2 || b[3] != MagicByte3 {
		return Version{}, fmt.Errorf("nobex: invalid magic %02X %02X %02X %02X", b[0], b[1], b[2], b[3])
	}
	v := Version{
		Major: binary.LittleEndian.Uint16(b[4:6]),
		Minor: binary.LittleEndian.Uint16(b[6:8]),
	}
	p.pos = versionHeaderSize
	return v, nil
}

// sourceBuf returns the parser's underlying []byte when its source is a
// [sliceSource]. Used by the lazy [Value] tree to construct child
// parsers over the same backing memory. Panics with a clear message if
// the source is streaming — the lazy-iteration paths only work over
// sliceSource by design.
func (p *parser) sourceBuf() []byte {
	if ss, ok := p.src.(*sliceSource); ok {
		return ss.bytes()
	}
	panic("nobex: lazy Value tree access requires a byte-buffer source (got streaming)")
}

// readValue decodes one value from the buffer.
//
// Depth tracking: maxDepth budget is consumed by ANY (the only recursive
// case via mutual recursion in decodeTag) and by readPair (the only eagerly
// recursive container — Array/Object/Map are lazy and store offsets only).
// Each of those checks p.nesting >= maxDepth BEFORE incrementing, matching
// the serializer (which allows exactly maxDepth nested containers). Putting
// the check here would also reject scalars at depth=maxDepth, which is
// stricter than what the serializer writes.
func (p *parser) readValue() (Value, error) {
	tag, err := p.readByte()
	if err != nil {
		return nil, err
	}
	return p.decodeTag(tag)
}

func (p *parser) decodeTag(tag byte) (Value, error) { //nolint:cyclop // full type-switch over all wire tags; splitting would not reduce real complexity
	switch tag {

	// ── Fixed builtin ──

	case NxTypeNull:
		return NullValue{}, nil
	case NxTypeBoolFalse:
		return BoolValue{V: false}, nil
	case NxTypeBoolTrue:
		return BoolValue{V: true}, nil

	case NxTypeInteger:
		v, err := p.readI32()
		if err != nil {
			return nil, err
		}
		return IntValue{V: v}, nil

	case NxTypeLong:
		v, err := p.readI64()
		if err != nil {
			return nil, err
		}
		return LongValue{V: v}, nil

	case NxTypeDouble:
		v, err := p.readF64()
		if err != nil {
			return nil, err
		}
		return DoubleValue{V: v}, nil

	case NxTypeTimestamp:
		v, err := p.readI64()
		if err != nil {
			return nil, err
		}
		return TimestampValue{V: time.Unix(0, v).UTC()}, nil

	case NxTypeDuration:
		v, err := p.readI64()
		if err != nil {
			return nil, err
		}
		return DurationValue{V: time.Duration(v)}, nil

	case NxTypeTimeframe:
		startNs, err := p.readI64()
		if err != nil {
			return nil, err
		}
		endNs, err := p.readI64()
		if err != nil {
			return nil, err
		}
		return TimeframeValue{
			Start: time.Unix(0, startNs).UTC(),
			End:   time.Unix(0, endNs).UTC(),
		}, nil

	case NxTypeGeopoint:
		lat, err := p.readF64()
		if err != nil {
			return nil, err
		}
		lon, err := p.readF64()
		if err != nil {
			return nil, err
		}
		return GeopointValue{Lat: lat, Lon: lon}, nil

	case NxTypeIPv4:
		// IPv4 is stored as a 32-bit int in LE byte order. The int
		// represents the address in network (big-endian) order, so we
		// read it as LE int32 and convert to big-endian bytes for netip.
		v4, err := p.readU32()
		if err != nil {
			return nil, err
		}
		ip4 := [4]byte{byte(v4 >> 24), byte(v4 >> 16), byte(v4 >> 8), byte(v4)}
		return IPv4Value{V: netip.AddrFrom4(ip4)}, nil

	case NxTypeIPv6:
		// IPv6 is stored as two int64 LE (hi, lo). Convert to 16
		// big-endian bytes for netip.
		hi, err := p.readU64()
		if err != nil {
			return nil, err
		}
		lo, err := p.readU64()
		if err != nil {
			return nil, err
		}
		var ip6 [16]byte
		for i := 0; i < 8; i++ {
			ip6[i] = byte(hi >> (56 - 8*i))
			ip6[8+i] = byte(lo >> (56 - 8*i))
		}
		return IPv6Value{V: netip.AddrFrom16(ip6)}, nil

	case NxTypeSummaryStats:
		minVal, err := p.readF64()
		if err != nil {
			return nil, err
		}
		maxVal, err := p.readF64()
		if err != nil {
			return nil, err
		}
		sum, err := p.readF64()
		if err != nil {
			return nil, err
		}
		count, err := p.readI64()
		if err != nil {
			return nil, err
		}
		return SummaryStatsValue{Min: minVal, Max: maxVal, Sum: sum, Count: count}, nil

	case NxTypeID64:
		v, err := p.readU64()
		if err != nil {
			return nil, err
		}
		return ID64Value{V: v}, nil

	case NxTypeID128:
		hi, err := p.readU64()
		if err != nil {
			return nil, err
		}
		lo, err := p.readU64()
		if err != nil {
			return nil, err
		}
		return ID128Value{Hi: hi, Lo: lo}, nil

	case NxTypeAny:
		// ANY consumes a depth slot to prevent crafted ANY→ANY→… chains
		// from mutual-recursing without bound (readValue → decodeTag(ANY)
		// → readValue → …). The check fires BEFORE incrementing so a chain
		// of exactly maxDepth ANYs is allowed (last ANY pushes to
		// p.nesting=maxDepth, then reads a scalar leaf which doesn't
		// consume budget).
		if p.nesting >= maxDepth {
			return nil, fmt.Errorf("max nesting depth %d exceeded at offset %d", maxDepth, p.pos)
		}
		p.nesting++
		v, err := p.readValue()
		p.nesting--
		return v, err

	// ── INT-length containers ──

	case NxTypeArray:
		return p.readArray(false)
	case NxTypeIndexedArray:
		return p.readArray(true)
	case NxTypeObject:
		return p.readObject(false)
	case NxTypeHashedObject:
		return p.readObject(true)
	case NxTypePair:
		return p.readPair()
	case NxTypeMap:
		return p.readMap()

	// ── VARINT-length ──

	case NxTypeStringASCIIV, NxTypeStringUTF8V:
		return p.readStringVarint()
	case NxTypeBlobV:
		return p.readBlobVarint()
	case NxTypeIntArrayV:
		return p.readIntArrayVarint()
	case NxTypeSmartscapeIDV:
		return p.readSmartscapeIDVarint()

	// ── BYTE-length ──

	case NxTypeStringASCIIB, NxTypeStringUTF8B:
		return p.readStringByte()
	case NxTypeBlobB:
		return p.readBlobByte()
	case NxTypeIntArrayB:
		return p.readIntArrayByte()
	case NxTypeSmartscapeIDB:
		return p.readSmartscapeIDByte()

	default:
		return nil, fmt.Errorf("unknown tag 0x%02X at offset %d", tag, p.pos-1)
	}
}

// ── string / blob / intarray readers ──────────────────────────────────

func (p *parser) readStringVarint() (Value, error) {
	n, err := p.readVarint()
	if err != nil {
		return nil, err
	}
	b, err := p.readN(n)
	if err != nil {
		return nil, err
	}
	return StringValue{V: unsafe.String(unsafe.SliceData(b), len(b))}, nil // #nosec G103 -- zero-copy view over the input buffer; the parser never mutates it
}

func (p *parser) readStringByte() (Value, error) {
	n, err := p.readByte()
	if err != nil {
		return nil, err
	}
	b, err := p.readN(int(n))
	if err != nil {
		return nil, err
	}
	return StringValue{V: unsafe.String(unsafe.SliceData(b), len(b))}, nil // #nosec G103 -- zero-copy view over the input buffer; the parser never mutates it
}

func (p *parser) readBlobVarint() (Value, error) {
	n, err := p.readVarint()
	if err != nil {
		return nil, err
	}
	b, err := p.readN(n)
	if err != nil {
		return nil, err
	}
	return BlobValue{V: b}, nil
}

func (p *parser) readBlobByte() (Value, error) {
	n, err := p.readByte()
	if err != nil {
		return nil, err
	}
	b, err := p.readN(int(n))
	if err != nil {
		return nil, err
	}
	return BlobValue{V: b}, nil
}

func (p *parser) readIntArrayVarint() (Value, error) {
	n, err := p.readVarint()
	if err != nil {
		return nil, err
	}
	return p.readIntArrayPayload(n)
}

func (p *parser) readIntArrayByte() (Value, error) {
	n, err := p.readByte()
	if err != nil {
		return nil, err
	}
	return p.readIntArrayPayload(int(n))
}

func (p *parser) readIntArrayPayload(byteLen int) (Value, error) {
	if byteLen%4 != 0 {
		return nil, fmt.Errorf("INT_ARRAY byte length %d not multiple of 4 at offset %d", byteLen, p.pos)
	}
	chunk, err := p.src.slice(p.pos, byteLen)
	if err != nil {
		return nil, fmt.Errorf("INT_ARRAY truncated at offset %d: %w", p.pos, err)
	}
	count := byteLen / 4
	arr := make([]int32, count)
	for i := range arr {
		arr[i] = int32(binary.LittleEndian.Uint32(chunk[i*4:]))
	}
	p.pos += byteLen
	return IntArrayValue{V: arr}, nil
}

func (p *parser) readSmartscapeIDVarint() (Value, error) {
	n, err := p.readVarint()
	if err != nil {
		return nil, err
	}
	b, err := p.readN(n)
	if err != nil {
		return nil, err
	}
	return SmartscapeIDValue{V: b}, nil
}

func (p *parser) readSmartscapeIDByte() (Value, error) {
	n, err := p.readByte()
	if err != nil {
		return nil, err
	}
	b, err := p.readN(int(n))
	if err != nil {
		return nil, err
	}
	return SmartscapeIDValue{V: b}, nil
}

// ── low-level readers ─────────────────────────────────────────────────

func (p *parser) readByte() (byte, error) {
	b, err := p.src.peekByte(p.pos)
	if err != nil {
		return 0, err
	}
	p.pos++
	return b, nil
}

func (p *parser) readN(n int) ([]byte, error) {
	b, err := p.src.slice(p.pos, n)
	if err != nil {
		return nil, err
	}
	p.pos += n
	return b, nil
}

func (p *parser) readI32() (int32, error) {
	b, err := p.readN(4)
	if err != nil {
		return 0, err
	}
	return int32(binary.LittleEndian.Uint32(b)), nil
}

func (p *parser) readU32() (uint32, error) {
	b, err := p.readN(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b), nil
}

func (p *parser) readI64() (int64, error) {
	b, err := p.readN(8)
	if err != nil {
		return 0, err
	}
	return int64(binary.LittleEndian.Uint64(b)), nil
}

func (p *parser) readU64() (uint64, error) {
	b, err := p.readN(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

func (p *parser) readF64() (float64, error) {
	b, err := p.readN(8)
	if err != nil {
		return 0, err
	}
	return math.Float64frombits(binary.LittleEndian.Uint64(b)), nil
}

// readVarint decodes a LEB128 unsigned int up to 31 bits; values above
// the length mask (0x7FFFFFFF) are rejected.
func (p *parser) readVarint() (int, error) {
	var n uint32
	var shift uint
	for i := 0; i < 5; i++ {
		b, err := p.readByte()
		if err != nil {
			return 0, err
		}
		n |= uint32(b&0x7F) << shift
		if b&0x80 == 0 {
			if n > lengthMask {
				return 0, fmt.Errorf("varint value %d exceeds max 0x7FFFFFFF at offset %d", n, p.pos)
			}
			return int(n), nil
		}
		shift += 7
	}
	return 0, fmt.Errorf("varint overflow at offset %d", p.pos)
}

// readIntLen reads an INT-length field and masks off the CONSTANT_ELEMENT_LENGTH
// flag bit (the length mask).
func (p *parser) readIntLen() (int, error) {
	v, err := p.readI32()
	if err != nil {
		return 0, err
	}
	return int(uint32(v) & lengthMask), nil
}

// Container parsing lives here, separated from the parser's public API and
// low-level byte reads for readability. It covers the container branches
// of readNext together with control-block decoding.
//
// All INT-length containers store `length` AFTER the full header, so:
//
//	containerEnd = headerStart + prefixLength + length
//
// The element count from the header drives iteration directly — no heuristic
// peeking required to detect end-of-data.

// containerHeader is the parsed header for ARRAY/INDEXED_ARRAY/OBJECT/HASHED_OBJECT.
// MAP and PAIR are parsed inline (MAP has an extra keyInfo field; PAIR has no count).
type containerHeader struct {
	headerStart  int // position of the signature byte
	dataStart    int // position immediately after the header (= start of payload)
	containerEnd int // position one past the last byte of the container
	count        int // number of children
	tablePtr     int // HASHED_OBJECT / INDEXED_ARRAY: relative offset from headerStart to the CompactIntTable (0 = no table)
}

// readIntContainerHeader reads the length, count, and any trailing tablePtr /
// tableSlot fields after the signature byte has already been consumed.
func (p *parser) readIntContainerHeader(prefix int) (containerHeader, error) {
	var h containerHeader
	h.headerStart = p.pos - 1 // signature byte was consumed before us

	length, err := p.readIntLen()
	if err != nil {
		return h, err
	}
	rawCount, err := p.readI32()
	if err != nil {
		return h, err
	}
	h.count = int(uint32(rawCount) & countMask)
	// Every element takes at least one byte, so a count beyond the body length
	// can only come from a corrupted header. Callers size slices from Len(), so
	// a flipped bit in the count would otherwise ask them for megabytes.
	if h.count > length {
		return h, fmt.Errorf("container count %d exceeds its body length %d at offset %d", h.count, length, h.headerStart)
	}

	// Already consumed: sig(1) + length(4) + count(4) = 9.
	// For preambleLong (HASHED_OBJECT / INDEXED_ARRAY), the next 4 bytes
	// are the tablePtr (relative to headerStart), followed by 4 bytes of
	// tableSlot flags. Capture tablePtr for later hash lookup; skip the
	// rest of the prefix (tableSlot + keyInfo for MAP).
	skip := prefix - 9
	if skip >= 4 {
		tp, err := p.readI32()
		if err != nil {
			return h, err
		}
		h.tablePtr = int(tp)
		skip -= 4
	}
	if skip > 0 {
		if _, err := p.readN(skip); err != nil {
			return h, err
		}
	}

	h.dataStart = p.pos
	h.containerEnd = h.headerStart + prefix + length
	if known := p.src.length(); known >= 0 && (h.containerEnd > known || h.containerEnd < h.dataStart) {
		return h, fmt.Errorf("container length %d exceeds buffer at offset %d", length, h.headerStart)
	}
	return h, nil
}

func (p *parser) readArray(indexed bool) (Value, error) {
	prefix := preambleShort
	if indexed {
		prefix = preambleLong
	}
	h, err := p.readIntContainerHeader(prefix)
	if err != nil {
		return nil, err
	}
	p.pos = h.containerEnd
	return ArrayValue{buf: p.sourceBuf(), start: h.dataStart, end: h.containerEnd, count: h.count}, nil
}

func (p *parser) readObject(hashed bool) (Value, error) {
	prefix := preambleShort
	if hashed {
		prefix = preambleLong
	}
	h, err := p.readIntContainerHeader(prefix)
	if err != nil {
		return nil, err
	}
	p.pos = h.containerEnd
	return ObjectValue{buf: p.sourceBuf(), start: h.dataStart, end: h.containerEnd, count: h.count, hashed: hashed}, nil
}

func (p *parser) readPair() (Value, error) {
	if p.nesting >= maxDepth {
		return nil, fmt.Errorf("max nesting depth %d exceeded at offset %d", maxDepth, p.pos)
	}
	headerStart := p.pos - 1
	length, err := p.readIntLen()
	if err != nil {
		return nil, err
	}
	containerEnd := headerStart + preamblePair + length
	if known := p.src.length(); known >= 0 && (containerEnd > known || containerEnd < p.pos) {
		return nil, fmt.Errorf("PAIR length %d exceeds buffer at offset %d", length, headerStart)
	}

	p.nesting++
	left, err := p.readValue()
	if err != nil {
		p.nesting--
		return nil, fmt.Errorf("PAIR left: %w", err)
	}
	right, err := p.readValue()
	if err != nil {
		p.nesting--
		return nil, fmt.Errorf("PAIR right: %w", err)
	}
	p.nesting--

	p.pos = containerEnd
	return PairValue{Left: left, Right: right}, nil
}

func (p *parser) readMap() (Value, error) {
	headerStart := p.pos - 1
	length, err := p.readIntLen()
	if err != nil {
		return nil, err
	}
	rawCount, err := p.readI32()
	if err != nil {
		return nil, err
	}
	count := int(uint32(rawCount) & countMask)
	if count > length {
		return nil, fmt.Errorf("MAP count %d exceeds its body length %d at offset %d", count, length, headerStart)
	}
	// Skip tablePtr(4) + tableSlot(4).
	if _, err = p.readN(8); err != nil {
		return nil, err
	}
	keyInfo, err := p.readI32()
	if err != nil {
		return nil, err
	}
	keyType := byte(uint32(keyInfo) & 0xFF)

	containerEnd := headerStart + preambleMap + length
	if known := p.src.length(); known >= 0 && (containerEnd > known || containerEnd < p.pos) {
		return nil, fmt.Errorf("MAP length %d exceeds buffer at offset %d", length, headerStart)
	}

	dataStart := p.pos
	p.pos = containerEnd
	return MapValue{buf: p.sourceBuf(), start: dataStart, end: containerEnd, count: count, KeyType: keyType}, nil
}

// skipControlBlock advances past a control block (flags byte + optional
// collision ptr / hash code / ordinal).
func (p *parser) skipControlBlock() error {
	flags, err := p.readByte()
	if err != nil {
		return err
	}
	// Bits 0..2 carry HAS_COLL_PTR / HAS_HASH_CODE / HAS_ORDINAL.
	skip := 0
	if flags&cbFlagHasCollPtr != 0 {
		skip += 4
	}
	if flags&cbFlagHasHash != 0 {
		skip += 4
	}
	if flags&cbFlagHasOrdinal != 0 {
		skip += 4
	}
	if skip == 0 {
		return nil
	}
	_, err = p.readN(skip)
	return err
}

// readStringKey reads a string value used as an OBJECT field key.
// OBJECT fields are restricted to string keys, so anything else is an error.
// The returned string is a copy of the buffer bytes.
func (p *parser) readStringKey() (string, error) {
	b, err := p.readStringKeyBytes()
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// readStringKeyZeroCopy reads a string key as an unsafe.String that
// borrows from the buffer. Only valid until the underlying buffer is reused.
func (p *parser) readStringKeyZeroCopy() (string, error) {
	b, err := p.readStringKeyBytes()
	if err != nil {
		return "", err
	}
	return unsafe.String(unsafe.SliceData(b), len(b)), nil // #nosec G103 -- zero-copy view over the input buffer; the parser never mutates it
}

// readStringKeyBytes reads the raw bytes of a string key.
func (p *parser) readStringKeyBytes() ([]byte, error) {
	tag, err := p.readByte()
	if err != nil {
		return nil, err
	}
	switch tag {
	case NxTypeStringASCIIV, NxTypeStringUTF8V:
		n, err := p.readVarint()
		if err != nil {
			return nil, err
		}
		return p.readN(n)
	case NxTypeStringASCIIB, NxTypeStringUTF8B:
		n, err := p.readByte()
		if err != nil {
			return nil, err
		}
		return p.readN(int(n))
	default:
		return nil, fmt.Errorf("expected STRING signature, got 0x%02X", tag)
	}
}
