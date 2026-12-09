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
	"fmt"
	"net/netip"
	"time"
)

// NxStreamingSerializer is a streaming NobeX serializer that allows field-by-field writing
// without building a [Value] tree first.
//
// Typical usage:
//
//	enc := nobex.NewNxStreamingSerializer()
//	enc.WriteEnvelope(nobex.DefaultVersion())
//	enc.StartObject()
//	enc.FieldName("severity")
//	enc.WriteString("INFO")
//	enc.FieldName("message")
//	enc.WriteString("User logged in")
//	enc.EndContainer()
//	if err := enc.Finish(); err != nil { ... }
//	data := enc.BytesUnsafe()
//
// The encoder validates call ordering via an internal state machine:
//   - Inside an object: must alternate [FieldName] / value writes
//   - Inside a pair: exactly two values
//   - [EndContainer] must balance each Start*
//   - [Finish] rejects unbalanced nesting
//
// Use [NxStreamingSerializer.Reset] to reuse the encoder for another payload (the internal
// buffer is retained, avoiding re-allocation).
type NxStreamingSerializer struct {
	s        serializer
	finished bool

	// State machine per open container: tracks what's expected next.
	states []encoderState
}

type encoderState struct {
	kind     containerKind
	wantName bool // object: true = expect FieldName next
	children int  // pair: count of children written

	// map state
	keyType byte // declared map key type (NxTypeStringASCIIV / NxTypeInteger / NxTypeLong)
	needKey bool // true = next scalar is the entry key, false = the entry value
}

type containerKind byte

const (
	kindRoot   containerKind = iota
	kindObject               // object or hashed object
	kindArray
	kindPair
	kindMap
)

// NewNxStreamingSerializer creates a new streaming encoder with the given options.
// The encoder starts with a pre-allocated buffer; use [WithInitialCapacity]
// and [WithBuildingOptions] to tune behavior.
func NewNxStreamingSerializer(opts ...Option) *NxStreamingSerializer {
	cfg := defaultConfig()
	for _, o := range opts {
		cfg = o(cfg)
	}
	e := &NxStreamingSerializer{}
	e.s.opts = cfg.buildOpts
	if cfg.initialCap > 0 {
		e.s.buf = make([]byte, cfg.initialCap)
	} else {
		e.s.buf = make([]byte, 256)
	}
	e.s.pos = 0
	return e
}

// Reset prepares the encoder for reuse, keeping the underlying buffer.
func (e *NxStreamingSerializer) Reset() {
	e.s.pos = 0
	e.s.depth = 0
	e.finished = false
	e.states = e.states[:0]
	for i := 0; i < maxDepth; i++ {
		e.s.indexBufs[i] = e.s.indexBufs[i][:0]
	}
}

// Bytes returns the encoded payload as a Go-owned copy, safe to retain past
// the next [Reset] or [NxStreamingSerializer] method call. Must be called
// after [Finish]. Use [NxStreamingSerializer.BytesUnsafe] to avoid the copy.
func (e *NxStreamingSerializer) Bytes() []byte {
	return bytes.Clone(e.BytesUnsafe())
}

// BytesUnsafe returns the encoded payload. Must be called after [Finish].
// The returned slice is valid until the next [Reset] or [NxStreamingSerializer] method call.
// Use [NxStreamingSerializer.Bytes] for a copy that is safe to retain.
func (e *NxStreamingSerializer) BytesUnsafe() []byte {
	return e.s.buf[:e.s.pos]
}

// Finish validates that all containers are balanced and marks the encoder
// as complete.
func (e *NxStreamingSerializer) Finish() error {
	if e.finished {
		return fmt.Errorf("nobex: Finish already called")
	}
	if len(e.states) > 0 {
		return fmt.Errorf("nobex: Finish called with %d unclosed container(s)", len(e.states))
	}
	if e.s.pos == 0 {
		return fmt.Errorf("nobex: Finish called on empty encoder")
	}
	e.finished = true
	return nil
}

// WriteTo writes the completed payload to w. Must be called after [Finish].
func (e *NxStreamingSerializer) WriteTo(w interface{ Write([]byte) (int, error) }) (int, error) {
	if !e.finished {
		return 0, fmt.Errorf("nobex: WriteTo called before Finish")
	}
	return w.Write(e.s.buf[:e.s.pos])
}

// ── Envelope ──────────────────────────────────────────────────────────

// WriteEnvelope writes the 8-byte NobeX header.
func (e *NxStreamingSerializer) WriteEnvelope(v Version) error {
	if e.finished {
		return errFinished
	}
	e.s.writeEnvelope(v)
	return nil
}

// ── Container start/end ───────────────────────────────────────────────

// StartObject opens a new object container.
// Use [FieldName] before each value. Close with [EndContainer].
func (e *NxStreamingSerializer) StartObject() error {
	if err := e.checkValueAllowed(); err != nil {
		return err
	}
	if err := e.checkContainerStartAllowed(); err != nil {
		return err
	}
	e.advanceParentState(NxTypeObject)

	hashed := e.s.opts&OptHashObjects != 0
	preamble := preambleShort
	if hashed {
		preamble = preambleLong
	}

	if e.s.depth >= maxDepth {
		return fmt.Errorf("nobex: max nesting depth %d exceeded", maxDepth)
	}
	idx := e.s.pushFrame(preamble)
	if hashed {
		e.s.clearHashTable(idx)
	}
	e.states = append(e.states, encoderState{kind: kindObject, wantName: true})
	return nil
}

// StartArray opens a new array container. Close with [EndContainer].
func (e *NxStreamingSerializer) StartArray() error {
	if err := e.checkValueAllowed(); err != nil {
		return err
	}
	if err := e.checkContainerStartAllowed(); err != nil {
		return err
	}
	e.advanceParentState(NxTypeArray)

	indexed := e.s.opts&OptIndexArrays != 0
	preamble := preambleShort
	if indexed {
		preamble = preambleLong
	}

	if e.s.depth >= maxDepth {
		return fmt.Errorf("nobex: max nesting depth %d exceeded", maxDepth)
	}
	idx := e.s.pushFrame(preamble)
	if indexed {
		e.s.indexBufs[idx] = e.s.indexBufs[idx][:0]
	}
	e.states = append(e.states, encoderState{kind: kindArray})
	return nil
}

// StartPair opens a pair container. Exactly two values must be written
// before [EndContainer].
func (e *NxStreamingSerializer) StartPair() error {
	if err := e.checkValueAllowed(); err != nil {
		return err
	}
	if err := e.checkContainerStartAllowed(); err != nil {
		return err
	}
	e.advanceParentState(NxTypePair)
	if e.s.depth >= maxDepth {
		return fmt.Errorf("nobex: max nesting depth %d exceeded", maxDepth)
	}
	e.s.pushFrame(preamblePair)
	e.states = append(e.states, encoderState{kind: kindPair})
	return nil
}

// StartMap opens a map container with the given key type signature.
// Keys and values alternate. Close with [EndContainer].
//
// Only scalar key types are supported: STRING_ASCII / STRING_UTF8 (use
// [NxTypeStringASCIIV]), INTEGER ([NxTypeInteger]), and LONG ([NxTypeLong]).
func (e *NxStreamingSerializer) StartMap(keyType byte) error {
	if err := e.checkValueAllowed(); err != nil {
		return err
	}
	if err := e.checkContainerStartAllowed(); err != nil {
		return err
	}
	e.advanceParentState(NxTypeMap)
	if e.s.depth >= maxDepth {
		return fmt.Errorf("nobex: max nesting depth %d exceeded", maxDepth)
	}
	idx := e.s.pushFrame(preambleMap)
	e.s.clearHashTable(idx)
	e.states = append(e.states, encoderState{kind: kindMap, keyType: keyType, needKey: true})
	return nil
}

// FieldName writes an object field name. Must be called before each value
// inside an object. Writes the control block (if hashing) and the key string.
func (e *NxStreamingSerializer) FieldName(key string) error {
	if e.finished {
		return errFinished
	}
	if len(e.states) == 0 {
		return fmt.Errorf("nobex: FieldName called outside a container")
	}
	st := &e.states[len(e.states)-1]
	if st.kind != kindObject {
		return fmt.Errorf("nobex: FieldName called inside %s (only valid in object)", kindName(st.kind))
	}
	if !st.wantName {
		return fmt.Errorf("nobex: FieldName called but a value is expected")
	}

	idx := e.s.depth - 1
	hashed := e.s.opts&OptHashObjects != 0
	if hashed {
		var cbFlags byte
		if e.s.opts&OptStoreHashCodes != 0 {
			cbFlags = cbFlagHasHash
		}
		keyHash := nxHashCodeString(key)
		e.s.writeControlBlock(idx, cbFlags, keyHash)
	}
	e.s.writeString(key)
	st.wantName = false
	return nil
}

// EndContainer closes the current container (object, array, pair, or map).
func (e *NxStreamingSerializer) EndContainer() error {
	if e.finished {
		return errFinished
	}
	if len(e.states) == 0 {
		return fmt.Errorf("nobex: EndContainer called with no open container")
	}
	st := e.states[len(e.states)-1]
	if st.kind == kindObject && !st.wantName {
		return fmt.Errorf("nobex: EndContainer called after FieldName without a value")
	}
	if st.kind == kindPair && st.children != 2 {
		return fmt.Errorf("nobex: EndContainer on pair with %d children (need exactly 2)", st.children)
	}
	if st.kind == kindMap && !st.needKey {
		return fmt.Errorf("nobex: EndContainer called on map after key without a value")
	}

	idx := e.s.depth - 1
	e.s.finishElements(idx)
	e.states = e.states[:len(e.states)-1]

	switch st.kind {
	case kindObject:
		hashed := e.s.opts&OptHashObjects != 0
		if hashed {
			e.s.writeHashTable(idx)
			return e.s.finishContainer(idx, NxTypeHashedObject)
		}
		return e.s.finishContainer(idx, NxTypeObject)

	case kindArray:
		indexed := e.s.opts&OptIndexArrays != 0
		if indexed {
			e.s.writeIndexTable(idx)
			return e.s.finishContainer(idx, NxTypeIndexedArray)
		}
		return e.s.finishContainer(idx, NxTypeArray)

	case kindPair:
		f := &e.s.frames[idx]
		length := e.s.pos - f.start - f.preamble
		e.s.buf[f.start] = NxTypePair
		e.s.putInt32At(f.start+headerOffsetLength, packLengthAndFlags(length, f))
		e.s.popFrame()
		return nil

	case kindMap:
		e.s.writeHashTable(idx)
		f := &e.s.frames[idx]
		length := e.s.pos - f.start - f.preamble
		e.s.buf[f.start] = NxTypeMap
		e.s.putInt32At(f.start+headerOffsetLength, packLengthAndFlags(length, f))

		count, err := packCount(f)
		if err != nil {
			return err
		}
		e.s.putInt32At(f.start+headerOffsetCount, count)

		if f.tableUsed {
			e.s.putInt32At(f.start+headerOffsetTablePtr, int32(f.tablePtr))
		}
		// keyInfo: low 8 bits = keyType, next 8 bits = default hash table dimension (6).
		keyInfo := uint32(st.keyType) | (uint32(defaultHashTableDimension) << 8)
		e.s.putInt32At(f.start+headerOffsetKeyInfo, int32(keyInfo))
		e.s.popFrame()
		return nil

	default:
		return fmt.Errorf("nobex: unknown container kind %d", st.kind)
	}
}

// ── Scalar writers ────────────────────────────────────────────────────
// Each Write* method validates state, writes the wire bytes, and updates
// parent container tracking (element type, constant-length flag, index slot).

// WriteNull writes a NULL value.
func (e *NxStreamingSerializer) WriteNull() error {
	return e.writeScalar(func() { e.s.writeByte(NxTypeNull) }, NullValue{})
}

// WriteBool writes a BOOLEAN value.
func (e *NxStreamingSerializer) WriteBool(v bool) error {
	return e.writeScalar(func() {
		if v {
			e.s.writeByte(NxTypeBoolTrue)
		} else {
			e.s.writeByte(NxTypeBoolFalse)
		}
	}, BoolValue{V: v})
}

// WriteInt writes an INTEGER (int32) value.
func (e *NxStreamingSerializer) WriteInt(v int32) error {
	return e.writeScalar(func() { e.s.writeByte(NxTypeInteger); e.s.writeInt32(v) }, IntValue{V: v})
}

// WriteLong writes a LONG (int64) value.
func (e *NxStreamingSerializer) WriteLong(v int64) error {
	return e.writeScalar(func() { e.s.writeByte(NxTypeLong); e.s.writeInt64(v) }, LongValue{V: v})
}

// WriteDouble writes a DOUBLE (float64) value.
func (e *NxStreamingSerializer) WriteDouble(v float64) error {
	return e.writeScalar(func() { e.s.writeByte(NxTypeDouble); e.s.writeFloat64(v) }, DoubleValue{V: v})
}

// WriteTimestamp writes a TIMESTAMP value (nanoseconds since Unix epoch).
func (e *NxStreamingSerializer) WriteTimestamp(v time.Time) error {
	return e.writeScalar(func() { e.s.writeByte(NxTypeTimestamp); e.s.writeInt64(v.UnixNano()) }, TimestampValue{V: v})
}

// WriteDuration writes a DURATION value (nanoseconds).
func (e *NxStreamingSerializer) WriteDuration(v time.Duration) error {
	return e.writeScalar(func() { e.s.writeByte(NxTypeDuration); e.s.writeInt64(v.Nanoseconds()) }, DurationValue{V: v})
}

// WriteTimeframe writes a TIMEFRAME value (start and end as nanosecond timestamps).
func (e *NxStreamingSerializer) WriteTimeframe(start, end time.Time) error {
	return e.writeScalar(func() {
		e.s.writeByte(NxTypeTimeframe)
		e.s.writeInt64(start.UnixNano())
		e.s.writeInt64(end.UnixNano())
	}, TimeframeValue{Start: start, End: end})
}

// WriteGeopoint writes a GEOPOINT value (latitude, longitude as float64).
func (e *NxStreamingSerializer) WriteGeopoint(lat, lon float64) error {
	return e.writeScalar(func() {
		e.s.writeByte(NxTypeGeopoint)
		e.s.writeFloat64(lat)
		e.s.writeFloat64(lon)
	}, GeopointValue{Lat: lat, Lon: lon})
}

// WriteIPv4 writes an IPADDRESS_V4 value.
func (e *NxStreamingSerializer) WriteIPv4(addr netip.Addr) error {
	return e.writeScalar(func() {
		e.s.writeByte(NxTypeIPv4)
		b := addr.As4()
		ipInt := uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3])
		e.s.writeInt32(int32(ipInt))
	}, IPv4Value{V: addr})
}

// WriteIPv6 writes an IPADDRESS_V6 value.
func (e *NxStreamingSerializer) WriteIPv6(addr netip.Addr) error {
	return e.writeScalar(func() {
		e.s.writeByte(NxTypeIPv6)
		b := addr.As16()
		var hi, lo uint64
		for i := 0; i < 8; i++ {
			hi = hi<<8 | uint64(b[i])
			lo = lo<<8 | uint64(b[8+i])
		}
		e.s.writeUint64(hi)
		e.s.writeUint64(lo)
	}, IPv6Value{V: addr})
}

// WriteSummaryStats writes a SUMMARY_STATS value (minVal, maxVal, sum as float64; count as int64).
func (e *NxStreamingSerializer) WriteSummaryStats(minVal, maxVal, sum float64, count int64) error {
	return e.writeScalar(func() {
		e.s.writeByte(NxTypeSummaryStats)
		e.s.writeFloat64(minVal)
		e.s.writeFloat64(maxVal)
		e.s.writeFloat64(sum)
		e.s.writeInt64(count)
	}, SummaryStatsValue{Min: minVal, Max: maxVal, Sum: sum, Count: count})
}

// WriteID64 writes an ID_64 value.
func (e *NxStreamingSerializer) WriteID64(v uint64) error {
	return e.writeScalar(func() { e.s.writeByte(NxTypeID64); e.s.writeUint64(v) }, ID64Value{V: v})
}

// WriteID128 writes an ID_128 value (hi and lo as uint64).
func (e *NxStreamingSerializer) WriteID128(hi, lo uint64) error {
	return e.writeScalar(func() { e.s.writeByte(NxTypeID128); e.s.writeUint64(hi); e.s.writeUint64(lo) }, ID128Value{Hi: hi, Lo: lo})
}

// WriteString writes a STRING value (ASCII or UTF-8; encoding selected automatically).
func (e *NxStreamingSerializer) WriteString(v string) error {
	return e.writeScalar(func() { e.s.writeString(v) }, StringValue{V: v})
}

// WriteBlob writes a BLOB value (raw binary data).
func (e *NxStreamingSerializer) WriteBlob(v []byte) error {
	return e.writeScalar(func() { e.s.writeBlob(v) }, BlobValue{V: v})
}

// WriteIntArray writes an INT_ARRAY value.
func (e *NxStreamingSerializer) WriteIntArray(v []int32) error {
	return e.writeScalar(func() { e.s.writeIntArray(v) }, IntArrayValue{V: v})
}

// WriteSmartscapeID writes a SMARTSCAPE_ID value.
func (e *NxStreamingSerializer) WriteSmartscapeID(v []byte) error {
	return e.writeScalar(func() { e.s.writeSmartscapeID(v) }, SmartscapeIDValue{V: v})
}

// WriteRawValue copies already-serialized NobeX bytes for a single value
// directly into the output buffer. This enables zero-copy forwarding of
// values that were previously parsed or received from another source.
//
// The caller is responsible for ensuring raw contains exactly one valid
// NobeX value (no envelope). No validation is performed.
func (e *NxStreamingSerializer) WriteRawValue(raw []byte) error {
	if err := e.checkValueAllowed(); err != nil {
		return err
	}
	e.recordValueInParent(NxTypeAny)
	e.s.writeRaw(raw)
	return nil
}

// WriteValue writes a complete [Value] tree using the value-tree serializer.
// This is a convenience for mixing streaming and tree-based serialization.
func (e *NxStreamingSerializer) WriteValue(v Value) error {
	if err := e.checkValueAllowed(); err != nil {
		return err
	}
	e.recordValueInParent(canonicalElementSig(v))
	return e.s.writeValue(v)
}

// ── state machine helpers ─────────────────────────────────────────────

var errFinished = fmt.Errorf("nobex: write after Finish")

func (e *NxStreamingSerializer) checkValueAllowed() error {
	if e.finished {
		return errFinished
	}
	if len(e.states) == 0 {
		return nil // top-level value
	}
	st := &e.states[len(e.states)-1]
	switch st.kind {
	case kindObject:
		if st.wantName {
			return fmt.Errorf("nobex: value written inside object without preceding FieldName")
		}
	case kindPair:
		if st.children >= 2 {
			return fmt.Errorf("nobex: pair already has 2 children")
		}
	}
	return nil
}

// checkContainerStartAllowed errors when a container start would be used
// as a MAP key. Only scalar key types are supported (STRING,
// INTEGER, LONG); containers as keys would need an open-ended hashing
// scheme we don't implement.
func (e *NxStreamingSerializer) checkContainerStartAllowed() error {
	if len(e.states) == 0 {
		return nil
	}
	st := &e.states[len(e.states)-1]
	if st.kind == kindMap && st.needKey {
		return fmt.Errorf("nobex: MAP keys must be scalars (STRING, INTEGER, LONG) — container starts not allowed at key position")
	}
	return nil
}

// advanceParentState updates the parent container's state after a child
// container has been started. Scalar writes go through writeScalar instead.
func (e *NxStreamingSerializer) advanceParentState(childSig byte) {
	if len(e.states) == 0 {
		return
	}
	st := &e.states[len(e.states)-1]
	idx := e.s.depth - 1
	switch st.kind {
	case kindObject:
		e.s.elementWithSig(idx, childSig)
		st.wantName = true
	case kindArray:
		e.s.elementWithSig(idx, childSig)
		if e.s.opts&OptIndexArrays != 0 {
			e.s.indexBufs[idx] = append(e.s.indexBufs[idx], e.s.pos-e.s.frames[idx].start)
		}
	case kindPair:
		e.s.elementWithSig(idx, childSig)
		st.children++
	case kindMap:
		// Container child of a map can only be a value (key position is
		// rejected by checkContainerStartAllowed). The entry boundary was
		// already opened by elementStart at the key write; here we just
		// record the value's canonical sig and flip back to "need key".
		e.s.elementSigByte(idx, childSig)
		st.needKey = true
	}
}

// recordValueInParent updates the parent container's element tracking after a
// raw / value-tree write. Treats the write as a single value (entry start +
// sig recording) — see WriteRawValue / WriteValue.
func (e *NxStreamingSerializer) recordValueInParent(sig byte) {
	if len(e.states) == 0 {
		return
	}
	st := &e.states[len(e.states)-1]
	idx := e.s.depth - 1
	switch st.kind {
	case kindObject:
		e.s.elementWithSig(idx, sig)
		st.wantName = true
	case kindArray:
		if e.s.opts&OptIndexArrays != 0 {
			e.s.indexBufs[idx] = append(e.s.indexBufs[idx], e.s.pos-e.s.frames[idx].start)
		}
		e.s.elementWithSig(idx, sig)
	case kindPair:
		e.s.elementWithSig(idx, sig)
		st.children++
	case kindMap:
		// Raw / value-tree writes inside a map are treated as scalar values
		// (a key path through this API would be unusual). Caller must respect
		// needKey alternation themselves.
		if st.needKey {
			e.s.elementStart(idx)
			st.needKey = false
		} else {
			e.s.elementSigByte(idx, sig)
			st.needKey = true
		}
	}
}

// writeScalar validates state, writes bytes, and updates parent tracking.
// MAP entries are special-cased: keys go through the entry-start path
// (control block + key bytes); values record the canonical signature and
// complete the entry.
func (e *NxStreamingSerializer) writeScalar(write func(), v Value) error {
	if err := e.checkValueAllowed(); err != nil {
		return err
	}

	// MAP key/value alternation: keys need a control block + entry boundary
	// before the bytes; values record the canonical signature and complete
	// the entry. Tree path is in serializer.writeMap; this mirrors it.
	if len(e.states) > 0 {
		st := &e.states[len(e.states)-1]
		if st.kind == kindMap {
			idx := e.s.depth - 1
			if st.needKey {
				keySig := canonicalElementSig(v)
				if !mapKeyTypeCompatible(st.keyType, keySig) {
					return fmt.Errorf("nobex: MAP key type 0x%02X incompatible with entry key 0x%02X", st.keyType, keySig)
				}
				keyHash, ok := mapKeyHash(v)
				if !ok {
					return fmt.Errorf("nobex: unsupported MAP key type %T", v)
				}
				// Entry start: capture previous entry's size before any of
				// this entry's bytes (control block) hit the buffer.
				e.s.elementStart(idx)
				var cbFlags byte
				if e.s.opts&OptStoreHashCodes != 0 {
					cbFlags = cbFlagHasHash
				}
				e.s.writeControlBlock(idx, cbFlags, keyHash)
				write()
				st.needKey = false
				return nil
			}
			// Value path: record sig, write bytes, flip needKey.
			e.s.elementSigByte(idx, canonicalElementSig(v))
			write()
			st.needKey = true
			return nil
		}

		// Non-map containers: indexed-array slot tracking, then standard
		// entry recording before bytes are written.
		if st.kind == kindArray && e.s.opts&OptIndexArrays != 0 {
			idx := e.s.depth - 1
			e.s.indexBufs[idx] = append(e.s.indexBufs[idx], e.s.pos-e.s.frames[idx].start)
		}
		idx := e.s.depth - 1
		e.s.element(idx, v)
	}

	write()

	if len(e.states) > 0 {
		st := &e.states[len(e.states)-1]
		switch st.kind {
		case kindObject:
			st.wantName = true
		case kindPair:
			st.children++
		}
	}
	return nil
}

func kindName(k containerKind) string {
	switch k {
	case kindRoot:
		return "root"
	case kindObject:
		return "object"
	case kindArray:
		return "array"
	case kindPair:
		return "pair"
	case kindMap:
		return "map"
	default:
		return "unknown"
	}
}

// estimateSize returns a rough upper-bound byte count for serializing v.
// Used internally by [Serialize] to pre-allocate the buffer when the caller
// did not supply [WithInitialCapacity].
func estimateSize(v Value) int {
	switch val := v.(type) {
	case NullValue, BoolValue:
		return 1
	case IntValue:
		return 5
	case LongValue, DoubleValue, TimestampValue, DurationValue, ID64Value:
		return 9
	case TimeframeValue, GeopointValue, IPv6Value, ID128Value:
		return 17
	case IPv4Value:
		return 5
	case SummaryStatsValue:
		return 33
	case StringValue:
		return 2 + len(val.V) // tag + length + data
	case BlobValue:
		return 2 + len(val.V)
	case IntArrayValue:
		return 2 + len(val.V)*4
	case SmartscapeIDValue:
		return 2 + len(val.V)
	case ArrayValue:
		n := preambleLong // worst case preamble
		for _, e := range val.Elements {
			n += estimateSize(e)
		}
		return n + 16 // index table overhead
	case ObjectValue:
		n := preambleLong
		for _, f := range val.Fields {
			n += 5 + len(f.Key) + estimateSize(f.Value) + 5 // control block + key + value
		}
		return n + 9*hashCapacity // hash table overhead
	case MapValue:
		n := preambleMap
		for _, e := range val.Entries {
			n += estimateSize(e.Key) + estimateSize(e.Value) + 5
		}
		return n + 9*hashCapacity
	case PairValue:
		return preamblePair + estimateSize(val.Left) + estimateSize(val.Right)
	default:
		return 64
	}
}
