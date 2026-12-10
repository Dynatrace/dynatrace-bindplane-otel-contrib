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
	"fmt"
	"io"
	"net/netip"
	"strings"
	"time"
	"unsafe"
)

// bytesAsString converts a []byte into a string without copying. The
// resulting string aliases the slice's backing memory — it is only
// valid as long as that memory is.
func bytesAsString(b []byte) string {
	return unsafe.String(unsafe.SliceData(b), len(b)) // #nosec G103 -- zero-copy by design; aliasing documented above
}

// NxRefDeserializer is the zero-allocation pull-API for NobeX-encoded
// values. Each call to [NxRefDeserializer.Next] mutates the same
// reusable [NxRef] in place — no boxed value tree is constructed.
//
// # Usage
//
//	d := nobex.NewNxRefDeserializer(buf)
//	if _, err := d.ReadEnvelope(); err != nil { … }
//	for d.HasNext() {
//	    r, err := d.Next()
//	    if err != nil { … }
//	    switch r.Type() {
//	    case nobex.TypeObject:
//	        for it := r.Object(); it.HasNext(); {
//	            if err := it.Next(); err != nil { … }
//	            key := it.KeyUnsafe()
//	            v := it.Value()
//	            // … use key + v …
//	        }
//	    case nobex.TypeLong:
//	        fmt.Println(r.Long())
//	    }
//	}
//
// # Borrow rules
//
// Strings exposed via [NxRef.StrUnsafe] and iterator keys are borrowed from
// the underlying buffer (via unsafe.String) — they are valid only until
// the next call that mutates the same ref slot. Byte slices ([NxRef.BytesUnsafe],
// [NxRef.SmartscapeIDUnsafe]) are sub-slices into the buffer. Over a byte slice
// they stay valid as long as the caller keeps that slice unmodified; over a
// streaming source the window is reused, so they are only valid until the next
// [NxRefDeserializer.Next]. Clone (strings.Clone / copy) if retained beyond the
// borrowing window, and never use a borrowed string as a map key: its bytes may
// change underneath the map.
//
// Container iterators advance the parser cursor child-by-child and
// populate the deserializer's child ref slot. They can be abandoned
// mid-walk — the next top-level [Next] call seeks past the abandoned
// container automatically.
//
// # Concurrency
//
// NxRefDeserializer is not safe for concurrent use. Wrap it or pool
// instances if multiple goroutines need parallel decoding.
type NxRefDeserializer struct {
	p parser
	// refs holds one slot per depth used by container iteration. Object
	// and Array children live at parent-slot + 1; Map keys/values and
	// Pair left/right live at parent-slot + 1 and parent-slot + 2 —
	// so a chain of nested Maps or Pairs consumes two slots per level.
	// The array is therefore sized 2*maxDepth + 1 to cover the deepest
	// legal writer output (16 nested Maps ⇒ deepest value slot 32).
	// Hostile input that tries to exceed even that is caught by the
	// bounds guard in Object/Array/Map/Pair.
	refs [2*maxDepth + 1]NxRef
}

// NewNxRefDeserializer creates a deserializer over data. The buffer
// must remain valid for the lifetime of any ref produced by the
// deserializer.
func NewNxRefDeserializer(data []byte) *NxRefDeserializer {
	d := &NxRefDeserializer{p: parser{src: newSliceSource(data), pos: 0}}
	for i := range d.refs {
		d.refs[i].d = d
		d.refs[i].depth = i
	}
	return d
}

// Reset rebinds the deserializer to a new buffer and clears all
// internal state.
func (d *NxRefDeserializer) Reset(data []byte) {
	d.p = parser{src: newSliceSource(data), pos: 0}
	for i := range d.refs {
		d.refs[i] = NxRef{d: d, depth: i}
	}
}

// NewStreamingNxRefDeserializer creates a deserializer that pulls
// bytes from r through a sliding window.
//
// Peak resident memory is bounded by the largest single top-level
// value's encoded size — total stream size is irrelevant. The window
// starts at 64 KiB and grows only if a single value exceeds that
// (doubling until it fits); once grown, the buffer is retained for
// reuse by subsequent values. See the package doc's "Streaming source
// behavior" section for the full memory model, read granularity,
// limitations, and overhead.
//
// capBytes is the bomb guard: a hard ceiling on the *cumulative*
// bytes pulled from r (counting both windowed and discarded bytes).
// Once reached, further reads error with "streaming source exceeded
// byte cap". Pass 0 to disable (fine for trusted input; unsafe for
// untrusted zstd streams, which can legally expand to many GB from a
// small compressed payload).
//
// Strings and byte slices borrowed from [NxRef] remain valid only
// until the next call to [Next] — at that point the windowed source
// slides its pin and may release the underlying bytes. Clone
// (strings.Clone / copy) at the call site if retention is needed.
// Backward seeks are supported inside the current top-level value
// (this is what makes [NxRef.Get] and re-iteration work); once [Next]
// advances the pin, earlier bytes are gone.
//
// The source does not own or close r. The caller (or a wrapping type
// like birb.IRBReader) is responsible for closing the underlying
// reader.
func NewStreamingNxRefDeserializer(r io.Reader, capBytes int64) *NxRefDeserializer {
	d := &NxRefDeserializer{p: parser{src: newWindowedSource(r, capBytes), pos: 0}}
	for i := range d.refs {
		d.refs[i].d = d
		d.refs[i].depth = i
	}
	return d
}

// ResetStreaming rebinds the deserializer to a new [io.Reader] and
// clears all internal state. See [NewStreamingNxRefDeserializer] for
// the streaming-specific contract.
//
// When the deserializer is already in streaming mode, ResetStreaming
// reuses the existing window buffer instead of allocating a fresh
// one — cheap Reset in the pooled-deserializer hot path. If a past
// outlier grew the buffer above 1 MiB, it is dropped and re-allocated
// at the default size to bound retention. Callers transitioning from
// [Reset] (slice mode) to streaming pay one fresh allocation.
func (d *NxRefDeserializer) ResetStreaming(r io.Reader, capBytes int64) {
	if ws, ok := d.p.src.(*windowedSource); ok {
		ws.reset(r, capBytes)
	} else {
		d.p.src = newWindowedSource(r, capBytes)
	}
	d.p.pos = 0
	d.p.nesting = 0
	for i := range d.refs {
		d.refs[i] = NxRef{d: d, depth: i}
	}
}

// ReadEnvelope reads and validates the 8-byte NobeX header. Must be
// called exactly once before the first [Next] call when the underlying
// buffer is a full envelope-prefixed payload. Buffers that omit the
// envelope (e.g., the decompressed IRB record region) should call
// [Next] directly.
func (d *NxRefDeserializer) ReadEnvelope() (Version, error) {
	return d.p.readEnvelope()
}

// HasNext reports whether another top-level value is available after
// the current one. It returns false once the input is exhausted for
// both slice-backed and streaming sources:
//
//	for d.HasNext() {
//	    v, err := d.Next()
//	    if err != nil { … }
//	    // … use v …
//	}
//
// For a streaming source, HasNext may pull the next value's first byte
// from the underlying reader to determine whether more data exists. If
// that probe read fails (for example, the byte cap is tripped or the
// reader errors), HasNext conservatively returns true so the following
// [Next] surfaces the concrete error instead of the loop terminating
// silently.
func (d *NxRefDeserializer) HasNext() bool {
	more, err := d.p.src.hasMoreAt(d.endOfPrevious())
	if err != nil {
		// Defer the concrete error to Next.
		return true
	}
	return more
}

// Next reads the next top-level value and returns the deserializer's
// depth-0 ref populated with it. Returns [io.EOF] when no more data
// is available.
//
// Subsequent calls invalidate the returned ref and any borrowed strings
// it produced.
func (d *NxRefDeserializer) Next() (*NxRef, error) {
	startPos := d.endOfPrevious()
	d.p.pos = startPos
	// Notify the source that bytes before our cursor are no longer
	// needed. For sliceSource this is a no-op; for windowedSource it
	// lets the sliding window advance.
	d.p.src.pinUpTo(d.p.pos)
	if known := d.p.src.length(); known >= 0 && d.p.pos >= known {
		return nil, io.EOF
	}
	if err := d.readValueInto(&d.refs[0]); err != nil {
		// For streaming sources, distinguish clean end-of-stream
		// (no bytes consumed since the last successful Next) from
		// a truncated value mid-stream.
		if d.p.pos == startPos {
			if ws, ok := d.p.src.(*windowedSource); ok && ws.eof {
				return nil, io.EOF
			}
		}
		return nil, fmt.Errorf("nobex: %w", err)
	}
	return &d.refs[0], nil
}

// Offset returns the current byte offset in the underlying buffer.
func (d *NxRefDeserializer) Offset() int { return d.p.pos }

// endOfPrevious returns where the parser cursor should be positioned
// before reading the next top-level value. This is the previous ref's
// endOffset if a value has been read, otherwise the current cursor.
func (d *NxRefDeserializer) endOfPrevious() int {
	if d.refs[0].typ == 0 && d.refs[0].endOffset == 0 {
		return d.p.pos
	}
	return d.refs[0].endOffset
}

// readValueInto decodes the next value at p.pos and populates *out.
// It does not advance past a container's payload (the parser already
// skipped to containerEnd in the existing readArray/readObject/etc.
// helpers); for scalars, p.pos lands right after the value's last byte
// and is captured in out.endOffset.
func (d *NxRefDeserializer) readValueInto(out *NxRef) error {
	out.reset()
	out.d = d

	tag, err := d.p.readByte()
	if err != nil {
		return err
	}
	return d.decodeTagInto(tag, out)
}

//nolint:cyclop,gocyclo // full type-switch over wire tags; splitting hurts readability
func (d *NxRefDeserializer) decodeTagInto(tag byte, out *NxRef) error {
	switch tag {
	// ── Fixed builtin scalars ──
	case NxTypeNull:
		out.typ = TypeNull
		out.endOffset = d.p.pos
		return nil
	case NxTypeBoolFalse:
		out.typ = TypeBool
		out.boolVal = false
		out.endOffset = d.p.pos
		return nil
	case NxTypeBoolTrue:
		out.typ = TypeBool
		out.boolVal = true
		out.endOffset = d.p.pos
		return nil
	case NxTypeInteger:
		v, err := d.p.readI32()
		if err != nil {
			return err
		}
		out.typ = TypeInt
		out.intVal = v
		out.endOffset = d.p.pos
		return nil
	case NxTypeLong:
		v, err := d.p.readI64()
		if err != nil {
			return err
		}
		out.typ = TypeLong
		out.longVal = v
		out.endOffset = d.p.pos
		return nil
	case NxTypeDouble:
		v, err := d.p.readF64()
		if err != nil {
			return err
		}
		out.typ = TypeDouble
		out.doubleVal = v
		out.endOffset = d.p.pos
		return nil
	case NxTypeTimestamp:
		v, err := d.p.readI64()
		if err != nil {
			return err
		}
		out.typ = TypeTimestamp
		out.longVal = v
		out.endOffset = d.p.pos
		return nil
	case NxTypeDuration:
		v, err := d.p.readI64()
		if err != nil {
			return err
		}
		out.typ = TypeDuration
		out.longVal = v
		out.endOffset = d.p.pos
		return nil
	case NxTypeTimeframe:
		startNs, err := d.p.readI64()
		if err != nil {
			return err
		}
		endNs, err := d.p.readI64()
		if err != nil {
			return err
		}
		out.typ = TypeTimeframe
		out.longVal = startNs
		out.longVal2 = endNs
		out.endOffset = d.p.pos
		return nil
	case NxTypeGeopoint:
		lat, err := d.p.readF64()
		if err != nil {
			return err
		}
		lon, err := d.p.readF64()
		if err != nil {
			return err
		}
		out.typ = TypeGeopoint
		out.doubleVal = lat
		out.doubleVal2 = lon
		out.endOffset = d.p.pos
		return nil
	case NxTypeIPv4:
		v4, err := d.p.readU32()
		if err != nil {
			return err
		}
		out.typ = TypeIPv4
		out.ipv4 = [4]byte{byte(v4 >> 24), byte(v4 >> 16), byte(v4 >> 8), byte(v4)}
		out.endOffset = d.p.pos
		return nil
	case NxTypeIPv6:
		hi, err := d.p.readU64()
		if err != nil {
			return err
		}
		lo, err := d.p.readU64()
		if err != nil {
			return err
		}
		out.typ = TypeIPv6
		out.idHi = hi
		out.idLo = lo
		out.endOffset = d.p.pos
		return nil
	case NxTypeSummaryStats:
		minVal, err := d.p.readF64()
		if err != nil {
			return err
		}
		maxVal, err := d.p.readF64()
		if err != nil {
			return err
		}
		sum, err := d.p.readF64()
		if err != nil {
			return err
		}
		count, err := d.p.readI64()
		if err != nil {
			return err
		}
		out.typ = TypeSummaryStats
		out.doubleVal = minVal
		out.doubleVal2 = maxVal
		out.doubleVal3 = sum
		out.countVal = count
		out.endOffset = d.p.pos
		return nil
	case NxTypeID64:
		v, err := d.p.readU64()
		if err != nil {
			return err
		}
		out.typ = TypeID64
		out.idLo = v
		out.endOffset = d.p.pos
		return nil
	case NxTypeID128:
		hi, err := d.p.readU64()
		if err != nil {
			return err
		}
		lo, err := d.p.readU64()
		if err != nil {
			return err
		}
		out.typ = TypeID128
		out.idHi = hi
		out.idLo = lo
		out.endOffset = d.p.pos
		return nil
	case NxTypeAny:
		if d.p.nesting >= maxDepth {
			return fmt.Errorf("max nesting depth %d exceeded at offset %d", maxDepth, d.p.pos)
		}
		d.p.nesting++
		err := d.readValueInto(out)
		d.p.nesting--
		return err

	// ── Variable-length scalars (varint length) ──
	case NxTypeStringASCIIV, NxTypeStringUTF8V:
		return d.readStringVarintInto(out)
	case NxTypeBlobV:
		return d.readBlobVarintInto(out)
	case NxTypeIntArrayV:
		return d.readIntArrayVarintInto(out)
	case NxTypeSmartscapeIDV:
		return d.readSmartscapeVarintInto(out)

	// ── Variable-length scalars (byte length) ──
	case NxTypeStringASCIIB, NxTypeStringUTF8B:
		return d.readStringByteInto(out)
	case NxTypeBlobB:
		return d.readBlobByteInto(out)
	case NxTypeIntArrayB:
		return d.readIntArrayByteInto(out)
	case NxTypeSmartscapeIDB:
		return d.readSmartscapeByteInto(out)

	// ── Containers ──
	case NxTypeArray, NxTypeIndexedArray:
		return d.readArrayInto(out, tag == NxTypeIndexedArray)
	case NxTypeObject, NxTypeHashedObject:
		return d.readObjectInto(out, tag == NxTypeHashedObject)
	case NxTypePair:
		return d.readPairInto(out)
	case NxTypeMap:
		return d.readMapInto(out)
	}
	return fmt.Errorf("unknown tag 0x%02X at offset %d", tag, d.p.pos-1)
}

// ── String / blob / intarray ─────────────────────────────────────────

func (d *NxRefDeserializer) readStringVarintInto(out *NxRef) error {
	n, err := d.p.readVarint()
	if err != nil {
		return err
	}
	return d.populateString(out, n)
}

func (d *NxRefDeserializer) readStringByteInto(out *NxRef) error {
	n, err := d.p.readByte()
	if err != nil {
		return err
	}
	return d.populateString(out, int(n))
}

func (d *NxRefDeserializer) populateString(out *NxRef, n int) error {
	b, err := d.p.readN(n)
	if err != nil {
		return err
	}
	out.typ = TypeString
	out.stringVal = bytesAsString(b)
	out.endOffset = d.p.pos
	return nil
}

func (d *NxRefDeserializer) readBlobVarintInto(out *NxRef) error {
	n, err := d.p.readVarint()
	if err != nil {
		return err
	}
	return d.populateBlob(out, n)
}

func (d *NxRefDeserializer) readBlobByteInto(out *NxRef) error {
	n, err := d.p.readByte()
	if err != nil {
		return err
	}
	return d.populateBlob(out, int(n))
}

func (d *NxRefDeserializer) populateBlob(out *NxRef, n int) error {
	b, err := d.p.readN(n)
	if err != nil {
		return err
	}
	out.typ = TypeBlob
	out.bytesVal = b
	out.endOffset = d.p.pos
	return nil
}

func (d *NxRefDeserializer) readIntArrayVarintInto(out *NxRef) error {
	n, err := d.p.readVarint()
	if err != nil {
		return err
	}
	return d.populateIntArray(out, n)
}

func (d *NxRefDeserializer) readIntArrayByteInto(out *NxRef) error {
	n, err := d.p.readByte()
	if err != nil {
		return err
	}
	return d.populateIntArray(out, int(n))
}

func (d *NxRefDeserializer) populateIntArray(out *NxRef, byteLen int) error {
	if byteLen%4 != 0 {
		return fmt.Errorf("INT_ARRAY byte length %d not multiple of 4 at offset %d", byteLen, d.p.pos)
	}
	chunk, err := d.p.src.slice(d.p.pos, byteLen)
	if err != nil {
		return fmt.Errorf("INT_ARRAY truncated at offset %d: %w", d.p.pos, err)
	}
	count := byteLen / 4
	// Endianness conversion (and slice ownership) requires an allocation.
	arr := make([]int32, count)
	for i := range arr {
		arr[i] = int32(binary.LittleEndian.Uint32(chunk[i*4:]))
	}
	d.p.pos += byteLen
	out.typ = TypeIntArray
	out.intArrayVal = arr
	out.endOffset = d.p.pos
	return nil
}

func (d *NxRefDeserializer) readSmartscapeVarintInto(out *NxRef) error {
	n, err := d.p.readVarint()
	if err != nil {
		return err
	}
	return d.populateSmartscape(out, n)
}

func (d *NxRefDeserializer) readSmartscapeByteInto(out *NxRef) error {
	n, err := d.p.readByte()
	if err != nil {
		return err
	}
	return d.populateSmartscape(out, int(n))
}

func (d *NxRefDeserializer) populateSmartscape(out *NxRef, n int) error {
	b, err := d.p.readN(n)
	if err != nil {
		return err
	}
	out.typ = TypeSmartscapeID
	out.bytesVal = b
	out.endOffset = d.p.pos
	return nil
}

// ── Containers ───────────────────────────────────────────────────────

func (d *NxRefDeserializer) readArrayInto(out *NxRef, indexed bool) error {
	prefix := preambleShort
	if indexed {
		prefix = preambleLong
	}
	h, err := d.p.readIntContainerHeader(prefix)
	if err != nil {
		return err
	}
	out.typ = TypeArray
	out.containerStart = h.dataStart
	out.containerEnd = h.containerEnd
	out.containerCount = h.count
	out.endOffset = h.containerEnd
	d.p.pos = h.containerEnd // skip past — iterator will seek back
	return nil
}

func (d *NxRefDeserializer) readObjectInto(out *NxRef, hashed bool) error {
	prefix := preambleShort
	if hashed {
		prefix = preambleLong
	}
	h, err := d.p.readIntContainerHeader(prefix)
	if err != nil {
		return err
	}
	out.typ = TypeObject
	out.containerStart = h.dataStart
	out.containerEnd = h.containerEnd
	out.containerCount = h.count
	out.headerStart = h.headerStart
	out.tablePtr = h.tablePtr
	out.hashed = hashed
	out.endOffset = h.containerEnd
	d.p.pos = h.containerEnd
	return nil
}

func (d *NxRefDeserializer) readPairInto(out *NxRef) error {
	headerStart := d.p.pos - 1
	length, err := d.p.readIntLen()
	if err != nil {
		return err
	}
	containerEnd := headerStart + preamblePair + length
	if known := d.p.src.length(); known >= 0 && (containerEnd > known || containerEnd < d.p.pos) {
		return fmt.Errorf("PAIR length %d exceeds buffer at offset %d", length, headerStart)
	}
	out.typ = TypePair
	out.containerStart = d.p.pos
	out.containerEnd = containerEnd
	out.containerCount = 2
	out.endOffset = containerEnd
	d.p.pos = containerEnd
	return nil
}

func (d *NxRefDeserializer) readMapInto(out *NxRef) error {
	headerStart := d.p.pos - 1
	length, err := d.p.readIntLen()
	if err != nil {
		return err
	}
	rawCount, err := d.p.readI32()
	if err != nil {
		return err
	}
	count := int(uint32(rawCount) & countMask)
	if count > length {
		return fmt.Errorf("MAP count %d exceeds its body length %d at offset %d", count, length, headerStart)
	}
	if _, err = d.p.readN(8); err != nil {
		return err
	}
	keyInfo, err := d.p.readI32()
	if err != nil {
		return err
	}
	keyType := byte(uint32(keyInfo) & 0xFF)
	containerEnd := headerStart + preambleMap + length
	if known := d.p.src.length(); known >= 0 && (containerEnd > known || containerEnd < d.p.pos) {
		return fmt.Errorf("MAP length %d exceeds buffer at offset %d", length, headerStart)
	}
	out.typ = TypeMap
	out.containerStart = d.p.pos
	out.containerEnd = containerEnd
	out.containerCount = count
	out.keyType = keyType
	out.isMap = true
	out.endOffset = containerEnd
	d.p.pos = containerEnd
	return nil
}

// ── NxRef ────────────────────────────────────────────────────────────

// NxRef is a borrowed view of one NobeX value. Only the field
// corresponding to [NxRef.Type] is valid — the others hold leftover
// state from previous reads and must not be inspected.
//
// All borrowed data (strings, byte slices) is valid only until the next
// call that mutates the same ref slot. Clone if retention is needed.
type NxRef struct {
	d         *NxRefDeserializer
	depth     int // 0 = top-level; iterators target depth+1
	typ       Type
	endOffset int // p.pos one past the last byte of this value

	// Scalar storage — at most one field is meaningful per typ.
	boolVal     bool
	intVal      int32
	longVal     int64 // also TIMESTAMP/DURATION ns, TIMEFRAME start
	longVal2    int64 // TIMEFRAME end
	doubleVal   float64
	doubleVal2  float64 // GEOPOINT lon, SUMMARY_STATS max
	doubleVal3  float64 // SUMMARY_STATS sum
	countVal    int64   // SUMMARY_STATS count
	idHi        uint64  // ID128 hi, IPv6 hi
	idLo        uint64  // ID64, ID128 lo, IPv6 lo
	ipv4        [4]byte
	stringVal   string  // STRING — borrowed via unsafe.String
	bytesVal    []byte  // BLOB, SMARTSCAPE_ID — sub-slice into buf
	intArrayVal []int32 // INT_ARRAY — freshly allocated

	// Container metadata — populated when typ is a container type.
	containerStart int
	containerEnd   int
	containerCount int
	headerStart    int // absolute position of the container's signature byte; hash-table offsets are relative to this
	tablePtr       int // HASHED_OBJECT: relative offset from headerStart to the CompactIntTable (0 = empty table)
	keyType        byte
	hashed         bool
	isMap          bool
}

// reset clears any leftover state from a previous decode. Called by
// readValueInto before populating.
func (r *NxRef) reset() {
	d := r.d
	depth := r.depth
	*r = NxRef{d: d, depth: depth}
}

// Type returns the wire-format type of the ref.
func (r *NxRef) Type() Type { return r.typ }

// Bool returns the bool value. Valid when [Type] == [TypeBool].
func (r *NxRef) Bool() bool { return r.boolVal }

// Int returns the int32 value. Valid when [Type] == [TypeInt].
func (r *NxRef) Int() int32 { return r.intVal }

// Long returns the int64 value. Valid when [Type] == [TypeLong].
func (r *NxRef) Long() int64 { return r.longVal }

// Double returns the float64 value. Valid when [Type] == [TypeDouble].
func (r *NxRef) Double() float64 { return r.doubleVal }

// Str returns the string value as a Go-owned copy (cloned from the parser
// buffer), safe to retain past the next ref mutation. Valid when
// [Type] == [TypeString]. Named Str (not String) to avoid colliding with
// [fmt.Stringer]. Use [NxRef.StrUnsafe] to avoid the copy when the value
// does not outlive the next ref-mutating call.
func (r *NxRef) Str() string { return strings.Clone(r.stringVal) }

// StrUnsafe returns the string value, borrowed from the parser buffer.
// Valid when [Type] == [TypeString], only until the next ref mutation. On a
// streaming source the window is reused, so the string's bytes can change once
// the deserializer moves on; do not keep it, and do not use it as a map key.
// Named StrUnsafe (not String) to avoid colliding with [fmt.Stringer].
// Use [NxRef.Str] for a copy that is safe to retain.
func (r *NxRef) StrUnsafe() string { return r.stringVal }

// Bytes returns the blob bytes as a Go-owned copy, safe to retain.
// Valid when [Type] == [TypeBlob]. Use [NxRef.BytesUnsafe] to avoid the
// copy when the slice does not outlive the parser buffer.
func (r *NxRef) Bytes() []byte { return bytes.Clone(r.bytesVal) }

// BytesUnsafe returns the blob bytes as a sub-slice into the parser buffer.
// Valid when [Type] == [TypeBlob]. Over a byte slice it stays valid while that
// slice is unmodified; over a streaming source only until the next
// [NxRefDeserializer.Next], because the window is reused. Use [NxRef.Bytes]
// for a copy that is safe to retain.
func (r *NxRef) BytesUnsafe() []byte { return r.bytesVal }

// SmartscapeID returns the Smartscape ID bytes as a Go-owned copy, safe to
// retain. Valid when [Type] == [TypeSmartscapeID]. Use
// [NxRef.SmartscapeIDUnsafe] to avoid the copy.
func (r *NxRef) SmartscapeID() []byte { return bytes.Clone(r.bytesVal) }

// SmartscapeIDUnsafe returns the Smartscape ID bytes (sub-slice into the
// parser buffer). Valid when [Type] == [TypeSmartscapeID]. Use
// [NxRef.SmartscapeID] for a copy that is safe to retain.
func (r *NxRef) SmartscapeIDUnsafe() []byte { return r.bytesVal }

// IntArray returns the int32 slice. Freshly allocated due to endianness
// conversion. Valid when [Type] == [TypeIntArray].
func (r *NxRef) IntArray() []int32 { return r.intArrayVal }

// Timestamp returns the timestamp as time.Time (UTC).
// Valid when [Type] == [TypeTimestamp].
func (r *NxRef) Timestamp() time.Time { return time.Unix(0, r.longVal).UTC() }

// TimestampNanos returns the raw nanosecond value of a TIMESTAMP without
// constructing a time.Time. Valid when [Type] == [TypeTimestamp].
func (r *NxRef) TimestampNanos() int64 { return r.longVal }

// Duration returns the duration. Valid when [Type] == [TypeDuration].
func (r *NxRef) Duration() time.Duration { return time.Duration(r.longVal) }

// DurationNanos returns the raw nanosecond value of a DURATION.
// Valid when [Type] == [TypeDuration].
func (r *NxRef) DurationNanos() int64 { return r.longVal }

// Timeframe returns the (start, end) pair as time.Times.
// Valid when [Type] == [TypeTimeframe].
func (r *NxRef) Timeframe() (start, end time.Time) {
	return time.Unix(0, r.longVal).UTC(), time.Unix(0, r.longVal2).UTC()
}

// TimeframeNanos returns the raw (start, end) nanosecond values.
// Valid when [Type] == [TypeTimeframe].
func (r *NxRef) TimeframeNanos() (start, end int64) { return r.longVal, r.longVal2 }

// Geopoint returns the (lat, lon) pair.
// Valid when [Type] == [TypeGeopoint].
func (r *NxRef) Geopoint() (lat, lon float64) { return r.doubleVal, r.doubleVal2 }

// IPv4 returns the IPv4 address. Valid when [Type] == [TypeIPv4].
func (r *NxRef) IPv4() netip.Addr { return netip.AddrFrom4(r.ipv4) }

// IPv6 returns the IPv6 address. Valid when [Type] == [TypeIPv6].
func (r *NxRef) IPv6() netip.Addr {
	var ip6 [16]byte
	binary.BigEndian.PutUint64(ip6[:8], r.idHi)
	binary.BigEndian.PutUint64(ip6[8:], r.idLo)
	return netip.AddrFrom16(ip6)
}

// SummaryStats returns the (min, max, sum, count) tuple.
// Valid when [Type] == [TypeSummaryStats].
func (r *NxRef) SummaryStats() (minVal, maxVal, sum float64, count int64) {
	return r.doubleVal, r.doubleVal2, r.doubleVal3, r.countVal
}

// ID64 returns the 64-bit id. Valid when [Type] == [TypeID64].
func (r *NxRef) ID64() uint64 { return r.idLo }

// ID128 returns the (hi, lo) tuple of the 128-bit id.
// Valid when [Type] == [TypeID128].
func (r *NxRef) ID128() (hi, lo uint64) { return r.idHi, r.idLo }

// Count returns the number of children in a container. Returns 0 for
// non-container types.
func (r *NxRef) Count() int { return r.containerCount }

// KeyType returns the wire signature byte identifying the key type of
// a [TypeMap] value (one of [MapKeyString], [MapKeyInt], [MapKeyLong]).
// Returns 0 for non-map values.
func (r *NxRef) KeyType() byte { return r.keyType }

// ── Container iterators ──────────────────────────────────────────────

// Object returns an iterator over the fields of r. Panics if [Type] is
// not [TypeObject]. The iterator is returned by value so each call has
// independent state — nested iterations don't interfere.
//
// The iterator targets the deserializer's ref slot at depth r.depth+1.
// Each [NxObjectIter.Next] populates that slot with the next field's
// value; [NxObjectIter.KeyUnsafe] borrows the key from the buffer.
//
// If the object is nested past the deserializer's ref-slot capacity
// (see the NxRefDeserializer.refs comment), the iterator is returned
// in a poisoned state — [NxObjectIter.HasNext] reports false and
// [NxObjectIter.Next] returns a max-depth error rather than panicking
// on an out-of-bounds slot access.
func (r *NxRef) Object() NxObjectIter {
	if r.typ != TypeObject {
		panic("nobex: NxRef.Object called on non-object ref")
	}
	if r.depth+1 >= len(r.d.refs) {
		return NxObjectIter{err: errRefDepthExceeded(r.depth + 1)}
	}
	return NxObjectIter{
		d:         r.d,
		childRef:  &r.d.refs[r.depth+1],
		cursor:    r.containerStart,
		remaining: r.containerCount,
		hashed:    r.hashed,
	}
}

// Get returns the value of the named field, or (nil, false) if no such
// field exists in this object.
//
// Complexity depends on the object's on-wire encoding:
//
//   - HASHED_OBJECT: amortized O(1). Get consults the on-wire hash
//     table and walks the collision chain.
//   - Plain OBJECT (no hash table): O(n) linear scan.
//
// Ingest records produced by Dynatrace are HASHED_OBJECT in practice,
// so the fast path is the common case. Callers do not
// need to know which encoding is in use.
//
// When retrieving multiple fields, a single walk that captures
// everything needed (see "Access patterns" in the package doc) still
// beats N calls to Get on plain OBJECT — and on HASHED_OBJECT it
// matches Get's total cost while also enabling "copy the rest" in the
// same pass. Prefer Get for one-off / migration-style lookups.
//
// The returned ref borrows from the deserializer's depth+1 slot and is
// invalidated by any subsequent call that mutates that slot — the same
// borrow contract as [NxObjectIter.Value]. Clone borrowed strings before
// making another Get or advancing an outer iterator.
//
// If the container is malformed and lookup errors partway through, Get
// reports (nil, false) as if the key were absent. Callers that need to
// distinguish "missing" from "corrupt" should walk the object with
// [NxRef.Object] and observe the error from [NxObjectIter.Next].
//
// Panics if [Type] is not [TypeObject].
func (r *NxRef) Get(key string) (*NxRef, bool) {
	if r.typ != TypeObject {
		panic("nobex: NxRef.Get called on non-object ref")
	}
	if r.hashed && r.tablePtr > 0 {
		return r.d.lookupHashed(r, key)
	}
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			return nil, false
		}
		if it.KeyUnsafe() == key {
			return it.Value(), true
		}
	}
	return nil, false
}

// Array returns an iterator over the elements of r. Panics if [Type] is
// not [TypeArray]. Returned by value so each call has independent state.
//
// If the array is nested past the deserializer's ref-slot capacity,
// the iterator is returned in a poisoned state — see the [NxRef.Object]
// documentation for the depth-limit behavior.
func (r *NxRef) Array() NxArrayIter {
	if r.typ != TypeArray {
		panic("nobex: NxRef.Array called on non-array ref")
	}
	if r.depth+1 >= len(r.d.refs) {
		return NxArrayIter{err: errRefDepthExceeded(r.depth + 1)}
	}
	return NxArrayIter{
		d:         r.d,
		childRef:  &r.d.refs[r.depth+1],
		cursor:    r.containerStart,
		remaining: r.containerCount,
	}
}

// Map returns an iterator over the entries of r. Panics if [Type] is
// not [TypeMap]. Each iteration step populates two ref slots: one for
// the key (accessed via [NxMapIter.Key]) and one for the value
// (accessed via [NxMapIter.Value]). Returned by value so each call has
// independent state.
//
// Map consumes two ref slots per nesting level (key and value), so a
// deeply nested Map chain exhausts the deserializer's ref-slot pool
// faster than an Object chain. If the two required slots don't fit,
// the iterator is returned in a poisoned state — see the [NxRef.Object]
// documentation for the depth-limit behavior.
func (r *NxRef) Map() NxMapIter {
	if r.typ != TypeMap {
		panic("nobex: NxRef.Map called on non-map ref")
	}
	if r.depth+2 >= len(r.d.refs) {
		return NxMapIter{err: errRefDepthExceeded(r.depth + 2)}
	}
	return NxMapIter{
		d:         r.d,
		keyRef:    &r.d.refs[r.depth+1],
		valRef:    &r.d.refs[r.depth+2],
		cursor:    r.containerStart,
		remaining: r.containerCount,
	}
}

// Pair returns the (Left, Right) values of r. Panics if [Type] is not
// [TypePair]. Both refs are populated and remain valid until the parent
// ref is next mutated. left targets depth+1, right targets depth+2.
//
// Pair consumes two ref slots per nesting level; if the two required
// slots exceed the deserializer's ref-slot capacity, Pair returns a
// max-depth error rather than panicking on an out-of-bounds access.
func (r *NxRef) Pair() (left, right *NxRef, err error) {
	if r.typ != TypePair {
		panic("nobex: NxRef.Pair called on non-pair ref")
	}
	if r.depth+2 >= len(r.d.refs) {
		return nil, nil, errRefDepthExceeded(r.depth + 2)
	}
	left = &r.d.refs[r.depth+1]
	right = &r.d.refs[r.depth+2]
	r.d.p.pos = r.containerStart
	if err := r.d.readValueInto(left); err != nil {
		return nil, nil, fmt.Errorf("PAIR left: %w", err)
	}
	if err := r.d.readValueInto(right); err != nil {
		return nil, nil, fmt.Errorf("PAIR right: %w", err)
	}
	return left, right, nil
}

// errRefDepthExceeded is returned by container iterator constructors
// when the required child ref slot would exceed the deserializer's
// fixed-size ref pool. This can only happen on hostile input: the
// writer enforces a nesting cap that keeps well-formed output within
// the pool.
func errRefDepthExceeded(neededSlot int) error {
	return fmt.Errorf("nobex: ref-slot depth %d exceeds capacity %d — hostile or corrupt input",
		neededSlot, 2*maxDepth+1)
}

// ── NxObjectIter ─────────────────────────────────────────────────────

// NxObjectIter walks the fields of an [NxRef] whose type is [TypeObject].
// Returned by [NxRef.Object]. Not safe for concurrent use; only one
// iterator per depth slot may be active at a time.
type NxObjectIter struct {
	d         *NxRefDeserializer
	childRef  *NxRef
	cursor    int
	remaining int
	hashed    bool
	key       string
	err       error // non-nil when construction failed (e.g. ref-slot depth exceeded)
}

// HasNext reports whether more fields remain. Returns false on a
// poisoned iterator (see [NxRef.Object]) — the poison error surfaces
// on the next call to [NxObjectIter.Next].
func (it *NxObjectIter) HasNext() bool { return it.err == nil && it.remaining > 0 }

// Next advances to the next field: reads its key (into [Key]) and value
// (into the iterator's child ref slot). Returns [io.EOF] when the
// object has been fully iterated, or the poison error if the iterator
// was constructed past the deserializer's ref-slot capacity.
func (it *NxObjectIter) Next() error {
	if it.err != nil {
		return it.err
	}
	if it.remaining <= 0 {
		return io.EOF
	}
	it.d.p.pos = it.cursor
	if it.hashed {
		if err := it.d.p.skipControlBlock(); err != nil {
			return err
		}
	}
	key, err := it.d.p.readStringKeyZeroCopy()
	if err != nil {
		return err
	}
	it.key = key
	if err := it.d.readValueInto(it.childRef); err != nil {
		return err
	}
	it.cursor = it.d.p.pos
	it.remaining--
	return nil
}

// Key returns the current field's name as a Go-owned copy (cloned from the
// parser buffer), safe to retain. Use [NxObjectIter.KeyUnsafe] to avoid the
// copy when the key does not outlive the next iterator/ref mutation.
func (it *NxObjectIter) Key() string { return strings.Clone(it.key) }

// KeyUnsafe returns the current field's name (borrowed from the parser
// buffer). Valid only until the next call to [Next] (or any other call
// that mutates the iterator's depth slot). Use [NxObjectIter.Key] for a
// copy that is safe to retain.
func (it *NxObjectIter) KeyUnsafe() string { return it.key }

// Value returns the deserializer's child ref slot populated with the
// current field's value.
func (it *NxObjectIter) Value() *NxRef { return it.childRef }

// ── NxArrayIter ──────────────────────────────────────────────────────

// NxArrayIter walks the elements of an [NxRef] whose type is [TypeArray].
type NxArrayIter struct {
	d         *NxRefDeserializer
	childRef  *NxRef
	cursor    int
	remaining int
	err       error // non-nil when construction failed
}

// HasNext reports whether more elements remain. Returns false on a
// poisoned iterator; the poison error surfaces on the next call to
// [NxArrayIter.Next].
func (it *NxArrayIter) HasNext() bool { return it.err == nil && it.remaining > 0 }

// Next advances to the next element and populates the iterator's
// child ref slot. Returns the poison error if the iterator was
// constructed past the deserializer's ref-slot capacity.
func (it *NxArrayIter) Next() error {
	if it.err != nil {
		return it.err
	}
	if it.remaining <= 0 {
		return io.EOF
	}
	it.d.p.pos = it.cursor
	if err := it.d.readValueInto(it.childRef); err != nil {
		return err
	}
	it.cursor = it.d.p.pos
	it.remaining--
	return nil
}

// Value returns the deserializer's child ref slot populated with the
// current element.
func (it *NxArrayIter) Value() *NxRef { return it.childRef }

// ── NxMapIter ────────────────────────────────────────────────────────

// NxMapIter walks the entries of an [NxRef] whose type is [TypeMap].
// Map entries appear on the wire as alternating key,value scalars (no
// per-entry pair brackets).
type NxMapIter struct {
	d         *NxRefDeserializer
	keyRef    *NxRef
	valRef    *NxRef
	cursor    int
	remaining int
	err       error // non-nil when construction failed (ref-slot depth exceeded)
}

// HasNext reports whether more entries remain. Returns false on a
// poisoned iterator; the poison error surfaces on the next call to
// [NxMapIter.Next].
func (it *NxMapIter) HasNext() bool { return it.err == nil && it.remaining > 0 }

// Next advances to the next entry: reads the key into [Key] and the
// value into [Value]. Each entry is preceded by a control block on the
// wire (the MAP entry control block) — same as HASHED_OBJECT
// fields — which is skipped before the key/value read. Returns the
// poison error if the iterator was constructed past the
// deserializer's ref-slot capacity.
func (it *NxMapIter) Next() error {
	if it.err != nil {
		return it.err
	}
	if it.remaining <= 0 {
		return io.EOF
	}
	it.d.p.pos = it.cursor
	if err := it.d.p.skipControlBlock(); err != nil {
		return err
	}
	if err := it.d.readValueInto(it.keyRef); err != nil {
		return err
	}
	if err := it.d.readValueInto(it.valRef); err != nil {
		return err
	}
	it.cursor = it.d.p.pos
	it.remaining--
	return nil
}

// Key returns the ref slot populated with the entry's key.
func (it *NxMapIter) Key() *NxRef { return it.keyRef }

// Value returns the ref slot populated with the entry's value.
func (it *NxMapIter) Value() *NxRef { return it.valRef }
