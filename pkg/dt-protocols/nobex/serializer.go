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
	"sync"
)

// Serialize encodes a [Value] into a complete NobeX binary payload with the
// given envelope header.
//
// Containers use a two-pass approach: a
// zeroed preamble is reserved first, children are written, optional metadata
// (hash table / index table) is appended, and the preamble is back-patched
// with the actual signature, length, count, table pointer, and length flags.
func Serialize(env Version, v Value, opts ...Option) ([]byte, error) {
	// Fast path: avoid taking &cfg when no options are supplied, which
	// otherwise forces the cfg struct to escape to the heap.
	if len(opts) == 0 {
		return serialize(env, v, defaultConfig())
	}
	cfg := defaultConfig()
	for _, o := range opts {
		cfg = o(cfg)
	}
	return serialize(env, v, cfg)
}

func serialize(env Version, v Value, cfg config) ([]byte, error) {
	s := acquireSerializer(cfg)
	s.writeEnvelope(env)
	if err := s.writeValue(v); err != nil {
		releaseSerializer(s, cfg.maxRetainCap)
		return nil, err
	}
	out := make([]byte, s.pos)
	copy(out, s.buf[:s.pos])
	releaseSerializer(s, cfg.maxRetainCap)
	return out, nil
}

// serializerPool keeps frame/hash-table scratch storage warm between calls,
// avoiding ~1.5 KiB of frame zeroing per Serialize and ~256 B per lazy
// HASHED_OBJECT hash table.
var serializerPool = sync.Pool{
	New: func() any { return &serializer{} },
}

func acquireSerializer(cfg config) *serializer {
	s := serializerPool.Get().(*serializer)
	s.opts = cfg.buildOpts
	if cap(s.buf) < cfg.initialCap {
		s.buf = make([]byte, cfg.initialCap)
	} else {
		s.buf = s.buf[:cap(s.buf)]
	}
	s.pos = 0
	s.depth = 0
	return s
}

func releaseSerializer(s *serializer, retainCap int) {
	// Trim per-depth index buffers we grew during this call.
	for i := 0; i < maxDepth; i++ {
		s.indexBufs[i] = s.indexBufs[i][:0]
	}
	// Drop oversized buffers to prevent one large payload from permanently inflating pool memory
	if retainCap == 0 || (retainCap > 0 && cap(s.buf) > retainCap) {
		s.buf = nil
	}
	serializerPool.Put(s)
}

// Option configures serialization behavior. Returning the modified config
// by value (rather than mutating via pointer) lets the config stay on the
// stack — taking its address would force a heap allocation per call.
type Option func(config) config

// WithBuildingOptions overrides the default [BuildingOptions].
func WithBuildingOptions(bo BuildingOptions) Option {
	return func(c config) config { c.buildOpts = bo; return c }
}

// WithInitialCapacity sets the initial output buffer capacity. Sizing to fit
// the payload up-front avoids the doubling reallocations of [grow].
func WithInitialCapacity(n int) Option {
	return func(c config) config {
		if n > 0 {
			c.initialCap = n
		}
		return c
	}
}

// WithMaxRetainedCapacity sets the threshold above which buffers are
// dropped from the internal pool on Release instead of being retained.
// 0 disables retention (drop every buffer); -1 disables the cap (retain
// any size). Default: 1 MiB. Producers regularly emitting payloads
// larger than 1 MiB should raise this to avoid per-call reallocation.
func WithMaxRetainedCapacity(n int) Option {
	return func(c config) config {
		c.maxRetainCap = n
		return c
	}
}

type config struct {
	buildOpts    BuildingOptions
	initialCap   int
	maxRetainCap int // 0 = drop everything, -1 = retain unlimited, default 1<<20
}

// defaultMaxRetainedBuffer is the default upper bound on serializer buffers
// kept in the sync.Pool. Tunable via [WithMaxRetainedCapacity].
const defaultMaxRetainedBuffer = 1 << 20 // 1 MiB

func defaultConfig() config {
	return config{buildOpts: OptDefault, initialCap: 256, maxRetainCap: defaultMaxRetainedBuffer}
}

// ── serializer ────────────────────────────────────────────────────────
// Buffer-backed writer with a fixed-size frame stack. Frame storage is
// pre-allocated so that pointers into [frames] remain stable across nested
// writes.
//
// maxDepth is defined in nxtype.go.

type serializer struct {
	buf    []byte
	pos    int
	opts   BuildingOptions
	frames [maxDepth]containerFrame
	depth  int

	// Per-depth scratch buffers. Hash tables are heap-allocated only
	// when first needed at a given depth (avoids zeroing ~4 KiB up-front for
	// payloads that don't use HASHED_OBJECT/MAP).
	hashTbls  [maxDepth]*[hashCapacity]int32
	indexBufs [maxDepth][]int
}

// containerFrame tracks state for one open container.
type containerFrame struct {
	start     int  // buffer position where the container starts (signature byte)
	preamble  int  // prefix length (signature + header fields)
	count     int  // number of children added
	elemSig   byte // canonical element signature
	elemAny   bool // true once mixed types have been seen (→ ANY)
	prevPos   int  // end of previous element; constant-length tracking
	constLen  int  // 0=unset, >0=uniform, -1=mixed
	tableUsed bool // true if a hash/index table was written
	tablePtr  int  // relative position of the hash / index table
}

// ── envelope ──────────────────────────────────────────────────────────

func (s *serializer) writeEnvelope(env Version) {
	s.grow(versionHeaderSize)
	s.buf[s.pos] = MagicByte0
	s.buf[s.pos+1] = MagicByte1
	s.buf[s.pos+2] = MagicByte2
	s.buf[s.pos+3] = MagicByte3
	binary.LittleEndian.PutUint16(s.buf[s.pos+4:], env.Major)
	binary.LittleEndian.PutUint16(s.buf[s.pos+6:], env.Minor)
	s.pos += versionHeaderSize
}

// ── value dispatch ────────────────────────────────────────────────────

func (s *serializer) writeValue(v Value) error {
	switch val := v.(type) {
	case NullValue:
		s.writeByte(NxTypeNull)
	case BoolValue:
		if val.V {
			s.writeByte(NxTypeBoolTrue)
		} else {
			s.writeByte(NxTypeBoolFalse)
		}
	case IntValue:
		s.writeByte(NxTypeInteger)
		s.writeInt32(val.V)
	case LongValue:
		s.writeByte(NxTypeLong)
		s.writeInt64(val.V)
	case DoubleValue:
		s.writeByte(NxTypeDouble)
		s.writeFloat64(val.V)
	case TimestampValue:
		s.writeByte(NxTypeTimestamp)
		s.writeInt64(val.V.UnixNano())
	case DurationValue:
		s.writeByte(NxTypeDuration)
		s.writeInt64(val.V.Nanoseconds())
	case TimeframeValue:
		s.writeByte(NxTypeTimeframe)
		s.writeInt64(val.Start.UnixNano())
		s.writeInt64(val.End.UnixNano())
	case GeopointValue:
		s.writeByte(NxTypeGeopoint)
		s.writeFloat64(val.Lat)
		s.writeFloat64(val.Lon)
	case IPv4Value:
		if !val.V.Is4() {
			return fmt.Errorf("nobex: IPv4Value contains non-IPv4 address: %v", val.V)
		}
		// IPv4 is written as int32 LE (big-endian IP packed into LE bytes).
		s.writeByte(NxTypeIPv4)
		b := val.V.As4() // big-endian bytes
		ipInt := uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3])
		s.writeInt32(int32(ipInt))
	case IPv6Value:
		if !val.V.Is6() {
			return fmt.Errorf("nobex: IPv6Value contains non-IPv6 address: %v", val.V)
		}
		// IPv6 is written as two int64 LE (hi, lo).
		s.writeByte(NxTypeIPv6)
		b := val.V.As16() // big-endian bytes
		var hi, lo uint64
		for i := 0; i < 8; i++ {
			hi = hi<<8 | uint64(b[i])
			lo = lo<<8 | uint64(b[8+i])
		}
		s.writeUint64(hi)
		s.writeUint64(lo)
	case SummaryStatsValue:
		s.writeByte(NxTypeSummaryStats)
		s.writeFloat64(val.Min)
		s.writeFloat64(val.Max)
		s.writeFloat64(val.Sum)
		s.writeInt64(val.Count)
	case ID64Value:
		s.writeByte(NxTypeID64)
		s.writeUint64(val.V)
	case ID128Value:
		s.writeByte(NxTypeID128)
		s.writeUint64(val.Hi)
		s.writeUint64(val.Lo)
	case StringValue:
		s.writeString(val.V)
	case BlobValue:
		s.writeBlob(val.V)
	case IntArrayValue:
		s.writeIntArray(val.V)
	case SmartscapeIDValue:
		s.writeSmartscapeID(val.V)
	case ArrayValue:
		return s.writeArray(val)
	case ObjectValue:
		return s.writeObject(val)
	case MapValue:
		return s.writeMap(val)
	case PairValue:
		return s.writePair(val)
	default:
		return fmt.Errorf("nobex: unsupported value type %T", v)
	}
	return nil
}

// ── strings / blobs / variable-length primitives ──────────────────────
// Length encoding:
// payloads ≤ 0x7F use BYTE_LENGTH_ENCODED (1-byte prefix); longer payloads
// use VARINT_LENGTH_ENCODED (LEB128 prefix).

func (s *serializer) writeString(str string) {
	ascii := isASCII(str)
	if len(str) <= bytelenThreshold {
		if ascii {
			s.writeByte(NxTypeStringASCIIB)
		} else {
			s.writeByte(NxTypeStringUTF8B)
		}
		s.writeByte(byte(len(str)))
	} else {
		if ascii {
			s.writeByte(NxTypeStringASCIIV)
		} else {
			s.writeByte(NxTypeStringUTF8V)
		}
		s.writeVarint(len(str))
	}
	s.writeRawString(str)
}

func (s *serializer) writeBlob(b []byte) {
	if len(b) <= bytelenThreshold {
		s.writeByte(NxTypeBlobB)
		s.writeByte(byte(len(b)))
	} else {
		s.writeByte(NxTypeBlobV)
		s.writeVarint(len(b))
	}
	s.writeRaw(b)
}

func (s *serializer) writeIntArray(arr []int32) {
	payloadLen := len(arr) * 4
	if payloadLen <= bytelenThreshold {
		s.writeByte(NxTypeIntArrayB)
		s.writeByte(byte(payloadLen))
	} else {
		s.writeByte(NxTypeIntArrayV)
		s.writeVarint(payloadLen)
	}
	s.grow(payloadLen)
	for _, v := range arr {
		binary.LittleEndian.PutUint32(s.buf[s.pos:], uint32(v))
		s.pos += 4
	}
}

func (s *serializer) writeSmartscapeID(b []byte) {
	if len(b) <= bytelenThreshold {
		s.writeByte(NxTypeSmartscapeIDB)
		s.writeByte(byte(len(b)))
	} else {
		s.writeByte(NxTypeSmartscapeIDV)
		s.writeVarint(len(b))
	}
	s.writeRaw(b)
}

// ── low-level writers ─────────────────────────────────────────────────

// grow ensures s.buf has at least s.pos+n bytes available for direct
// indexing. The buffer is kept at len == cap so individual writes can use
// `s.buf[s.pos] = ...` without re-slicing.
func (s *serializer) grow(n int) {
	needed := s.pos + n
	if needed <= len(s.buf) {
		return
	}
	newLen := len(s.buf) * 2
	if newLen < 256 {
		newLen = 256
	}
	for newLen < needed {
		newLen *= 2
	}
	nb := make([]byte, newLen)
	copy(nb, s.buf[:s.pos])
	s.buf = nb
}

func (s *serializer) writeByte(b byte) {
	s.grow(1)
	s.buf[s.pos] = b
	s.pos++
}

func (s *serializer) writeRaw(b []byte) {
	s.grow(len(b))
	copy(s.buf[s.pos:], b)
	s.pos += len(b)
}

// writeRawString copies the string bytes directly into the buffer without
// allocating an intermediate []byte (saves one alloc per string vs `[]byte(s)`).
func (s *serializer) writeRawString(str string) {
	s.grow(len(str))
	copy(s.buf[s.pos:], str)
	s.pos += len(str)
}

func (s *serializer) writeInt32(v int32) {
	s.grow(4)
	binary.LittleEndian.PutUint32(s.buf[s.pos:], uint32(v))
	s.pos += 4
}

func (s *serializer) writeUint16(v uint16) {
	s.grow(2)
	binary.LittleEndian.PutUint16(s.buf[s.pos:], v)
	s.pos += 2
}

func (s *serializer) writeInt64(v int64) {
	s.grow(8)
	binary.LittleEndian.PutUint64(s.buf[s.pos:], uint64(v))
	s.pos += 8
}

func (s *serializer) writeUint64(v uint64) {
	s.grow(8)
	binary.LittleEndian.PutUint64(s.buf[s.pos:], v)
	s.pos += 8
}

func (s *serializer) writeFloat64(v float64) {
	s.writeUint64(math.Float64bits(v))
}

// writeVarint writes a LEB128-encoded unsigned integer.
func (s *serializer) writeVarint(v int) {
	for v > 0x7F {
		s.writeByte(byte(v&0x7F) | 0x80)
		v >>= 7
	}
	s.writeByte(byte(v))
}

// putInt32At writes an int32 LE at an absolute buffer position (back-patching).
func (s *serializer) putInt32At(pos int, v int32) {
	binary.LittleEndian.PutUint32(s.buf[pos:], uint32(v))
}

// Container encoding lives here, separated from the serializer's public API
// and low-level byte writes for readability. This covers the array and
// object element events, the hash/index table builders, and the
// back-patching epilogue run at end-of-container.

// defaultHashTableDimension is the format's default hash table dimension.
const defaultHashTableDimension = 6

// ── container writers ─────────────────────────────────────────────────
// Two-pass strategy:
//   1. Reserve a zeroed preamble (sig + length + count + ...).
//   2. Write all children (recording element type and constant-length state).
//   3. Optionally append a hash/index table.
//   4. Back-patch sig, length (with flags), count (with element type), tablePtr.
//
// Lengths stored on the wire are `pos - start - prefixLength`, i.e. bytes
// AFTER the full header.

func (s *serializer) writeArray(arr ArrayValue) error {
	if s.depth >= maxDepth {
		return fmt.Errorf("nobex: max nesting depth %d exceeded", maxDepth)
	}
	indexed := s.opts&OptIndexArrays != 0
	preamble := preambleShort
	if indexed {
		preamble = preambleLong
	}
	idx := s.pushFrame(preamble)

	if indexed {
		s.indexBufs[idx] = s.indexBufs[idx][:0]
	}

	for elem := range arr.All() {
		s.element(idx, elem)
		if indexed {
			s.indexBufs[idx] = append(s.indexBufs[idx], s.pos-s.frames[idx].start)
		}
		if err := s.writeValue(elem); err != nil {
			return err
		}
	}
	s.finishElements(idx)

	if indexed {
		s.writeIndexTable(idx)
		return s.finishContainer(idx, NxTypeIndexedArray)
	}
	return s.finishContainer(idx, NxTypeArray)
}

func (s *serializer) writeObject(obj ObjectValue) error {
	if s.depth >= maxDepth {
		return fmt.Errorf("nobex: max nesting depth %d exceeded", maxDepth)
	}
	hashed := s.opts&OptHashObjects != 0
	preamble := preambleShort
	if hashed {
		preamble = preambleLong
	}
	idx := s.pushFrame(preamble)

	var cbFlags byte
	if hashed && s.opts&OptStoreHashCodes != 0 {
		cbFlags = cbFlagHasHash
	}
	if hashed {
		s.clearHashTable(idx)
	}

	for key, val := range obj.All() {
		s.element(idx, val)

		if hashed {
			keyHash := nxHashCodeString(key)
			s.writeControlBlock(idx, cbFlags, keyHash)
		}

		s.writeString(key)
		if err := s.writeValue(val); err != nil {
			return err
		}
	}
	s.finishElements(idx)

	if hashed {
		s.writeHashTable(idx)
		return s.finishContainer(idx, NxTypeHashedObject)
	}
	return s.finishContainer(idx, NxTypeObject)
}

func (s *serializer) writeMap(m MapValue) error {
	if s.depth >= maxDepth {
		return fmt.Errorf("nobex: max nesting depth %d exceeded", maxDepth)
	}
	idx := s.pushFrame(preambleMap)
	s.clearHashTable(idx)

	// Resolve key type: explicit override, otherwise inferred from first entry.
	// The format requires the key type to be declared at
	// writeStartMap time (always non-null); there is no "auto-infer" concept.
	// MapKeyAuto (0) is a Go-only convenience: infer from the first entry.
	// An empty map with MapKeyAuto has nothing to infer from — that is a caller
	// error equivalent to starting a map with no key type.
	keyType := m.KeyType
	if keyType == 0 {
		for k := range m.All() {
			keyType = canonicalElementSig(k)
			break
		}
		if keyType == 0 {
			return fmt.Errorf("nobex: MAP has no entries and KeyType is MapKeyAuto (0); " +
				"set KeyType explicitly (MapKeyString, MapKeyInt, or MapKeyLong)")
		}
	}

	var cbFlags byte
	if s.opts&OptStoreHashCodes != 0 {
		cbFlags = cbFlagHasHash
	}

	for k, v := range m.All() {
		s.element(idx, v)

		actualKeySig := canonicalElementSig(k)
		if !mapKeyTypeCompatible(keyType, actualKeySig) {
			return fmt.Errorf("nobex: MAP key type 0x%02X incompatible with entry key 0x%02X",
				keyType, actualKeySig)
		}
		keyHash, ok := mapKeyHash(k)
		if !ok {
			return fmt.Errorf("nobex: unsupported MAP key type %T", k)
		}
		s.writeControlBlock(idx, cbFlags, keyHash)

		if err := s.writeValue(k); err != nil {
			return err
		}
		if err := s.writeValue(v); err != nil {
			return err
		}
	}
	s.finishElements(idx)

	s.writeHashTable(idx)

	// Back-patch MAP header (extends finishContainer with keyType).
	f := &s.frames[idx]
	length := s.pos - f.start - f.preamble
	if err := checkLength(length); err != nil {
		return err
	}
	count, err := packCount(f)
	if err != nil {
		return err
	}
	s.buf[f.start] = NxTypeMap
	s.putInt32At(f.start+headerOffsetLength, packLengthAndFlags(length, f))
	s.putInt32At(f.start+headerOffsetCount, count)
	if f.tableUsed {
		s.putInt32At(f.start+headerOffsetTablePtr, int32(f.tablePtr))
	}
	// keyInfo: low 8 bits = keyType, next 8 bits = default hash table dimension (6).
	keyInfo := uint32(keyType) | (uint32(defaultHashTableDimension) << 8)
	s.putInt32At(f.start+headerOffsetKeyInfo, int32(keyInfo))

	s.popFrame()
	return nil
}

func (s *serializer) writePair(p PairValue) error {
	if s.depth >= maxDepth {
		return fmt.Errorf("nobex: max nesting depth %d exceeded", maxDepth)
	}
	idx := s.pushFrame(preamblePair)

	s.element(idx, p.Left)
	if err := s.writeValue(p.Left); err != nil {
		return err
	}
	s.element(idx, p.Right)
	if err := s.writeValue(p.Right); err != nil {
		return err
	}
	s.finishElements(idx)

	f := &s.frames[idx]
	length := s.pos - f.start - f.preamble
	if err := checkLength(length); err != nil {
		return err
	}
	s.buf[f.start] = NxTypePair
	s.putInt32At(f.start+headerOffsetLength, packLengthAndFlags(length, f))
	s.popFrame()
	return nil
}

// ── frame helpers ─────────────────────────────────────────────────────

// pushFrame reserves a zeroed preamble and returns the frame index. The buffer
// is pooled between calls, so we must explicitly zero the preamble bytes —
// only the length, signature, and tablePtr fields are written during
// back-patching; the count/tableSlot fields rely on this zero initialization.
func (s *serializer) pushFrame(preamble int) int {
	idx := s.depth
	f := &s.frames[idx]
	*f = containerFrame{
		start:    s.pos,
		preamble: preamble,
		prevPos:  s.pos + preamble, // measurement starts at end of preamble
	}
	s.grow(preamble)
	for i := 0; i < preamble; i++ {
		s.buf[s.pos+i] = 0
	}
	s.pos += preamble
	s.depth++
	return idx
}

func (s *serializer) popFrame() {
	s.depth--
}

func (s *serializer) clearHashTable(idx int) {
	t := s.hashTbls[idx]
	if t == nil {
		t = &[hashCapacity]int32{}
		s.hashTbls[idx] = t
		return
	}
	for i := range t {
		t[i] = 0
	}
}

// element is called once per child, before the child's bytes are written.
// It updates the canonical element type and tracks constant-element length.
func (s *serializer) element(idx int, v Value) {
	s.elementWithSig(idx, canonicalElementSig(v))
}

// elementWithSig is the byte-sig variant of element, used by the streaming
// serializer where the canonical signature is known before any Value exists
// (e.g. at StartObject/StartArray/StartPair/StartMap).
func (s *serializer) elementWithSig(idx int, sig byte) {
	s.elementStart(idx)
	s.elementSigByte(idx, sig)
}

// elementStart marks the start of a new entry: captures the length of the
// previous entry for constant-length tracking and advances the entry counter.
// Must be called when s.pos is at the entry-start boundary.
func (s *serializer) elementStart(idx int) {
	f := &s.frames[idx]
	if f.count > 0 {
		l := s.pos - f.prevPos
		if f.constLen == 0 {
			f.constLen = l
		} else if f.constLen != l {
			f.constLen = -1
		}
	}
	f.prevPos = s.pos
	f.count++
}

// elementSigByte records the canonical element signature for the current
// entry. Safe to call at any point during the entry (it does not touch
// prevPos or count).
func (s *serializer) elementSigByte(idx int, sig byte) {
	f := &s.frames[idx]
	if f.elemAny {
		return
	}
	if f.count <= 1 {
		f.elemSig = sig
	} else if f.elemSig != sig {
		f.elemAny = true
	}
}

// finishElements captures the length of the last element, recorded when
// the container is closed after its last child.
func (s *serializer) finishElements(idx int) {
	f := &s.frames[idx]
	if f.count == 0 {
		return
	}
	l := s.pos - f.prevPos
	if f.constLen == 0 {
		f.constLen = l
	} else if f.constLen != l {
		f.constLen = -1
	}
}

// ── trailing-table writers ────────────────────────────────────────────

// writeControlBlock writes the per-field control block for HASHED_OBJECT/MAP
// and updates the in-progress hash table slot.
func (s *serializer) writeControlBlock(idx int, cbFlags byte, keyHash int32) {
	f := &s.frames[idx]
	t := s.hashTbls[idx]
	slot := calculateBinaryHashCode(keyHash)
	newPos := int32(s.pos - f.start)
	oldPos := t[slot]
	t[slot] = newPos

	flags := cbFlags
	if oldPos != 0 {
		flags |= cbFlagHasCollPtr
	}
	s.writeByte(flags)
	if flags&cbFlagHasCollPtr != 0 {
		s.writeInt32(oldPos)
	}
	if flags&cbFlagHasHash != 0 {
		s.writeInt32(keyHash)
	}
}

// writeHashTable appends the trailing CompactIntTable for HASHED_OBJECT/MAP.
func (s *serializer) writeHashTable(idx int) {
	f := &s.frames[idx]
	if f.count == 0 {
		return // empty containers: tablePtr stays 0, no table bytes written.
	}
	tablePtr := s.pos - f.start
	t := s.hashTbls[idx]

	var mask uint64
	for i := 0; i < hashCapacity; i++ {
		if t[i] != 0 {
			mask |= 1 << uint(i)
		}
	}
	s.writeUint64(mask)

	// The compact int table is sized by `length` (the table pointer).
	sizeIdx := sizeIndexFor(tablePtr)
	s.writeByte(sizeIdx)
	for i := 0; i < hashCapacity; i++ {
		v := t[i]
		if v != 0 {
			s.writeSmallInt(sizeIdx, int(v))
		}
	}
	f.tableUsed = true
	f.tablePtr = tablePtr
}

// writeIndexTable appends the trailing SmallIntTable for INDEXED_ARRAY.
func (s *serializer) writeIndexTable(idx int) {
	f := &s.frames[idx]
	pos := s.indexBufs[idx]
	if len(pos) == 0 {
		return
	}
	tablePtr := s.pos - f.start
	sizeIdx := sizeIndexFor(tablePtr)
	s.writeByte(sizeIdx)
	for _, v := range pos {
		s.writeSmallInt(sizeIdx, v)
	}
	f.tableUsed = true
	f.tablePtr = tablePtr
}

// finishContainer back-patches the header for ARRAY/INDEXED_ARRAY/OBJECT/HASHED_OBJECT.
// MAP and PAIR are handled inline because they have extra header fields or no count.
func (s *serializer) finishContainer(idx int, tag byte) error {
	f := &s.frames[idx]
	length := s.pos - f.start - f.preamble
	if err := checkLength(length); err != nil {
		return err
	}
	count, err := packCount(f)
	if err != nil {
		return err
	}
	s.buf[f.start] = tag
	s.putInt32At(f.start+headerOffsetLength, packLengthAndFlags(length, f))
	s.putInt32At(f.start+headerOffsetCount, count)
	if f.preamble >= preambleLong && f.tableUsed {
		s.putInt32At(f.start+headerOffsetTablePtr, int32(f.tablePtr))
	}
	s.popFrame()
	return nil
}

// ── header-field packers ──────────────────────────────────────────────

// checkLength validates that a container's body length fits in the wire
// format's 31-bit length field. Must be called before back-patching.
func checkLength(length int) error {
	if uint32(length) > lengthMask {
		return fmt.Errorf("nobex: container length %d exceeds maximum 0x%X", length, lengthMask)
	}
	return nil
}

// checkCount validates that a container's element count fits in the wire
// format's 24-bit count field. Must be called before back-patching.
func checkCount(count int) error {
	if uint32(count) > countMask {
		return fmt.Errorf("nobex: container element count %d exceeds maximum %d", count, countMask)
	}
	return nil
}

// packLengthAndFlags encodes length plus the constant-element-length flag.
func packLengthAndFlags(length int, f *containerFrame) int32 {
	v := uint32(length) & lengthMask
	if f.constLen > 0 {
		v |= lengthFlagConstant
	}
	return int32(v)
}

// packCount encodes count in the low 24 bits and the canonical element-type
// signature in the high 8 bits. Returns an error if count exceeds the 24-bit
// maximum.
func packCount(f *containerFrame) (int32, error) {
	if err := checkCount(f.count); err != nil {
		return 0, err
	}
	sig := f.elemSig
	if f.count == 0 || f.elemAny || sig == 0 {
		sig = NxTypeAny // 0x1F
	}
	return int32(uint32(sig)<<countElemTypeShift | uint32(f.count)&countMask), nil
}

// canonicalElementSig returns the canonical signature recorded in the COUNT
// field's high byte.
//
// Canonicalization rules:
//   - BOOLEAN_TRUE  → BOOLEAN_FALSE
//   - STRING_UTF8   → STRING_ASCII   (signature = varint variant)
//   - INDEXED_ARRAY → ARRAY
//   - HASHED_OBJECT → OBJECT
func canonicalElementSig(v Value) byte {
	switch v.(type) {
	case NullValue:
		return NxTypeNull
	case BoolValue:
		return NxTypeBoolFalse
	case IntValue:
		return NxTypeInteger
	case LongValue:
		return NxTypeLong
	case DoubleValue:
		return NxTypeDouble
	case TimeframeValue:
		return NxTypeTimeframe
	case TimestampValue:
		return NxTypeTimestamp
	case DurationValue:
		return NxTypeDuration
	case GeopointValue:
		return NxTypeGeopoint
	case IPv4Value:
		return NxTypeIPv4
	case IPv6Value:
		return NxTypeIPv6
	case SummaryStatsValue:
		return NxTypeSummaryStats
	case ID64Value:
		return NxTypeID64
	case ID128Value:
		return NxTypeID128
	case StringValue:
		return NxTypeStringASCIIV
	case BlobValue:
		return NxTypeBlobV
	case IntArrayValue:
		return NxTypeIntArrayV
	case SmartscapeIDValue:
		return NxTypeSmartscapeIDV
	case ArrayValue:
		return NxTypeArray
	case ObjectValue:
		return NxTypeObject
	case MapValue:
		return NxTypeMap
	case PairValue:
		return NxTypePair
	default:
		return NxTypeAny
	}
}

// ── MAP key helpers ───────────────────────────────────────────────────

// mapKeyHash returns the hash code for a MAP key.
// Supported key types are STRING, INTEGER and LONG.
func mapKeyHash(v Value) (int32, bool) {
	switch k := v.(type) {
	case StringValue:
		return nxHashCodeString(k.V), true
	case IntValue:
		return hashCodeForInteger(k.V), true
	case LongValue:
		return hashCodeForLong(k.V), true
	default:
		return 0, false
	}
}

// mapKeyTypeCompatible implements the permissive string check: a MAP
// declared with STRING_UTF8 key type also accepts STRING_ASCII keys.
func mapKeyTypeCompatible(declared, actual byte) bool {
	if declared == actual {
		return true
	}
	if declared == NxTypeStringUTF8V && actual == NxTypeStringASCIIV {
		return true
	}
	return false
}

// ── SmallIntTable helpers ─────────────────────────────────────────────

// sizeIndexFor picks the smallest entry width (1/2/4 bytes) that can hold
// values up to `maxValue`.
func sizeIndexFor(maxValue int) byte {
	switch {
	case maxValue <= 0xFF:
		return 0
	case maxValue <= 0xFFFF:
		return 1
	default:
		return 2
	}
}

func (s *serializer) writeSmallInt(sizeIdx byte, v int) {
	switch sizeIdx {
	case 0:
		s.writeByte(byte(v))
	case 1:
		s.writeUint16(uint16(v))
	default:
		s.writeInt32(int32(v))
	}
}
