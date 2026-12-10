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
	"iter"
	"math/bits"
	"net/netip"
	"time"
)

// Type identifies the kind of a [Value].
//
// The enum values here are NOT the wire ordinals — see nxtype.go for the
// wire-format type-signature constants. This enum is purely for convenient
// Go type-switching when you have a [Value] in hand.
type Type uint8

// Type constants returned by each concrete value's [Value.Type] method.
const (
	TypeNull         Type = iota // NullValue
	TypeBool                     // BoolValue
	TypeInt                      // IntValue — int32
	TypeLong                     // LongValue — int64
	TypeDouble                   // DoubleValue — float64
	TypeTimestamp                // TimestampValue
	TypeDuration                 // DurationValue
	TypeTimeframe                // TimeframeValue
	TypeGeopoint                 // GeopointValue
	TypeIPv4                     // IPv4Value
	TypeIPv6                     // IPv6Value
	TypeSummaryStats             // SummaryStatsValue
	TypeID64                     // ID64Value
	TypeID128                    // ID128Value
	TypeString                   // StringValue
	TypeBlob                     // BlobValue
	TypeIntArray                 // IntArrayValue
	TypeSmartscapeID             // SmartscapeIDValue
	TypeArray                    // ArrayValue
	TypeObject                   // ObjectValue
	TypeMap                      // MapValue
	TypePair                     // PairValue
)

// Value is the in-memory representation of a decoded NobeX value.
// Use a type switch to access the concrete data.
type Value interface {
	Type() Type
}

// Field is one key-value entry inside an [ObjectValue].
// Key order matches wire order — NobeX HASHED_OBJECT preserves insertion order.
type Field struct {
	Key   string
	Value Value
}

// MapEntry is one key-value pair inside a [MapValue].
// Unlike [Field], keys can be any [Value] type, not just strings.
type MapEntry struct {
	Key   Value
	Value Value
}

// ── Concrete value types ──────────────────────────────────────────────
// Each type corresponds to one or more NobeX wire signatures (see nxtype.go).

// NullValue represents NobeX NULL (tag 0x01).
type NullValue struct{}

// BoolValue represents NobeX BOOLEAN_TRUE (0x03) / BOOLEAN_FALSE (0x02).
type BoolValue struct{ V bool }

// IntValue represents NobeX INTEGER (tag 0x04) — a 32-bit signed integer.
type IntValue struct{ V int32 }

// LongValue represents NobeX LONG (tag 0x05) — a 64-bit signed integer.
type LongValue struct{ V int64 }

// DoubleValue represents NobeX DOUBLE (tag 0x06) — an IEEE 754 float64.
type DoubleValue struct{ V float64 }

// TimestampValue represents NobeX TIMESTAMP (tag 0x08).
// Wire format: int64 LE nanoseconds since Unix epoch.
type TimestampValue struct{ V time.Time }

// DurationValue represents NobeX DURATION (tag 0x09).
// Wire format: int64 LE nanoseconds.
type DurationValue struct{ V time.Duration }

// TimeframeValue represents NobeX TIMEFRAME (tag 0x07).
// Wire format: two int64 LE values (start ns, end ns since Unix epoch).
type TimeframeValue struct {
	Start time.Time
	End   time.Time
}

// GeopointValue represents NobeX GEOPOINT (tag 0x0A).
// Wire format: two float64 LE values (latitude, longitude).
type GeopointValue struct {
	Lat float64
	Lon float64
}

// IPv4Value represents NobeX IPADDRESS_V4 (tag 0x0B) — 4 raw bytes.
type IPv4Value struct{ V netip.Addr }

// IPv6Value represents NobeX IPADDRESS_V6 (tag 0x0C) — 16 raw bytes.
type IPv6Value struct{ V netip.Addr }

// SummaryStatsValue represents NobeX SUMMARY_STATS (tag 0x0D).
// Wire format: float64 min + float64 max + float64 sum + int64 count = 32 bytes.
type SummaryStatsValue struct {
	Min   float64
	Max   float64
	Sum   float64
	Count int64
}

// ID64Value represents NobeX ID_64 (tag 0x0E) — an 8-byte identifier.
type ID64Value struct{ V uint64 }

// ID128Value represents NobeX ID_128 (tag 0x0F) — a 16-byte identifier.
type ID128Value struct {
	Hi uint64
	Lo uint64
}

// StringValue represents NobeX STRING_ASCII and STRING_UTF8.
// Both varint-length (tags 0xC1/0xC2) and byte-length (0xE1/0xE2) variants
// deserialize into the same Go type. The serializer selects the tag
// automatically based on content (ASCII vs UTF-8) and length (≤127 → byte-length).
type StringValue struct{ V string }

// BlobValue represents NobeX BLOB (tags 0xC3/0xE3) — raw binary data.
type BlobValue struct{ V []byte }

// IntArrayValue represents NobeX INT_ARRAY (tags 0xC0/0xE0).
// Wire format: length prefix + N consecutive int32 LE values.
type IntArrayValue struct{ V []int32 }

// SmartscapeIDValue represents NobeX SMARTSCAPE_ID (tags 0xC4/0xE4).
//
// Wire layout: [string bytes] [int64 LE numeric] — the numeric identifier
// occupies the last 8 bytes; the string part fills everything before it.
type SmartscapeIDValue struct{ V []byte }

// NewSmartscapeID constructs a SmartscapeIDValue from its numeric and string components.
func NewSmartscapeID(numeric int64, s string) SmartscapeIDValue {
	b := make([]byte, len(s)+8)
	copy(b, s)
	binary.LittleEndian.PutUint64(b[len(s):], uint64(numeric))
	return SmartscapeIDValue{V: b}
}

// Numeric returns the 64-bit numeric identifier stored in this SmartscapeID.
// Returns 0 for payloads shorter than 8 bytes.
func (s SmartscapeIDValue) Numeric() int64 {
	if len(s.V) < 8 {
		return 0
	}
	return int64(binary.LittleEndian.Uint64(s.V[len(s.V)-8:]))
}

// StringPart returns the string component of this SmartscapeID as a Go string.
// The returned string is a copy, independent of any parsed source buffer.
// Returns an empty string for payloads shorter than 8 bytes.
func (s SmartscapeIDValue) StringPart() string {
	if len(s.V) < 8 {
		return ""
	}
	return string(s.V[:len(s.V)-8])
}

// ArrayValue represents NobeX ARRAY (tag 0xA0) or INDEXED_ARRAY (0xA1).
// The serializer writes INDEXED_ARRAY when [OptIndexArrays] is set,
// appending an index table for O(1) element access. Both tags
// deserialize into the same Go type.
//
// When returned by [NxDeserializer.Next], the value holds a lazy reference to the source
// buffer; elements are decoded on demand. The source buffer must remain valid
// for the lifetime of this value and any values derived from iteration.
//
// For construction (serialization input), populate [Elements] directly.
type ArrayValue struct {
	Elements []Value // non-nil: constructed; use for serialization input

	// Lazy representation set by the parser. buf != nil indicates this path.
	buf   []byte
	start int // offset of first element byte
	end   int // offset one past the last container byte
	count int
}

// Len returns the number of elements.
func (a ArrayValue) Len() int {
	if a.buf != nil {
		return a.count
	}
	return len(a.Elements)
}

// All iterates over all elements in order.
//
// # Depth limit
//
// Each call to All on a lazily-decoded container starts a fresh internal
// parser with nesting depth 0. The [maxDepth] guard therefore resets at
// every container boundary: chaining All calls across deeply nested lazy
// values does not accumulate depth and cannot trigger the limit. Callers
// that need the depth limit enforced across their own recursive traversal
// must track depth themselves. [NxRefDeserializer] does not have this gap:
// it enforces the limit across the whole traversal.
//
// # Error handling
//
// Parse errors encountered during lazy iteration are silently swallowed —
// the iterator just stops early. Use [ArrayValue.ForEach] when you need to
// distinguish "iteration complete" from "iteration aborted due to malformed
// bytes".
func (a ArrayValue) All() iter.Seq[Value] {
	if a.buf != nil {
		return func(yield func(Value) bool) {
			p := &parser{src: newSliceSource(a.buf), pos: a.start}
			for range a.count {
				val, err := p.readValue()
				if err != nil || !yield(val) {
					return
				}
			}
		}
	}
	return func(yield func(Value) bool) {
		for _, v := range a.Elements {
			if !yield(v) {
				return
			}
		}
	}
}

// ForEach calls fn for each element in order, surfacing parse errors. The
// loop stops on the first error (from parsing or from fn) and returns it.
func (a ArrayValue) ForEach(fn func(Value) error) error {
	if a.buf != nil {
		p := &parser{src: newSliceSource(a.buf), pos: a.start}
		for i := 0; i < a.count; i++ {
			val, err := p.readValue()
			if err != nil {
				return fmt.Errorf("nobex: array element %d: %w", i, err)
			}
			if err := fn(val); err != nil {
				return err
			}
		}
		return nil
	}
	for _, v := range a.Elements {
		if err := fn(v); err != nil {
			return err
		}
	}
	return nil
}

// ObjectValue represents NobeX OBJECT (tag 0xA2) or HASHED_OBJECT (0xA3).
// Fields are ordered — insertion order is preserved.
//
// The serializer writes HASHED_OBJECT when [OptHashObjects] is set,
// prepending a control block per field and appending a hash table
// for O(1) key lookup. Both tags deserialize into the same Go type.
//
// When returned by [NxDeserializer.Next], the value holds a lazy reference to the source
// buffer; fields are decoded on demand. The source buffer must remain valid
// for the lifetime of this value and any values derived from iteration.
//
// For construction (serialization input), populate [Fields] directly.
type ObjectValue struct {
	Fields []Field // non-nil: constructed; use for serialization input

	// Lazy representation set by the parser. buf != nil indicates this path.
	buf    []byte
	start  int // offset of first field byte (after header)
	end    int // offset one past the last container byte
	count  int
	hashed bool // true = control blocks precede each field
}

// Len returns the number of fields.
func (o ObjectValue) Len() int {
	if o.buf != nil {
		return o.count
	}
	return len(o.Fields)
}

// All iterates over all fields in insertion order, yielding (key, value) pairs.
//
// See [ArrayValue.All] for the depth-limit and error-handling caveats that
// apply to all lazy-container iterators. The same constraints apply here:
// each call starts a fresh parser with depth 0, and parse errors stop
// iteration silently. Use [ObjectValue.ForEach] to surface errors.
func (o ObjectValue) All() iter.Seq2[string, Value] {
	if o.buf != nil {
		return func(yield func(string, Value) bool) {
			p := &parser{src: newSliceSource(o.buf), pos: o.start}
			for range o.count {
				if o.hashed {
					if err := p.skipControlBlock(); err != nil {
						return
					}
				}
				key, err := p.readStringKey()
				if err != nil {
					return
				}
				val, err := p.readValue()
				if err != nil || !yield(key, val) {
					return
				}
			}
		}
	}
	return func(yield func(string, Value) bool) {
		for _, f := range o.Fields {
			if !yield(f.Key, f.Value) {
				return
			}
		}
	}
}

// ForEach calls fn for each field in insertion order, surfacing parse
// errors. The loop stops on the first error (from parsing or from fn)
// and returns it.
func (o ObjectValue) ForEach(fn func(key string, v Value) error) error {
	if o.buf != nil {
		p := &parser{src: newSliceSource(o.buf), pos: o.start}
		for i := 0; i < o.count; i++ {
			if o.hashed {
				if err := p.skipControlBlock(); err != nil {
					return fmt.Errorf("nobex: object field %d control block: %w", i, err)
				}
			}
			key, err := p.readStringKey()
			if err != nil {
				return fmt.Errorf("nobex: object field %d key: %w", i, err)
			}
			val, err := p.readValue()
			if err != nil {
				return fmt.Errorf("nobex: object field %d (%q) value: %w", i, key, err)
			}
			if err := fn(key, val); err != nil {
				return err
			}
		}
		return nil
	}
	for _, f := range o.Fields {
		if err := fn(f.Key, f.Value); err != nil {
			return err
		}
	}
	return nil
}

// Get returns the value for the given key. For a lazy HASHED_OBJECT parsed
// from a buffer the embedded hash table is consulted (O(1) amortized with
// linear collision chains). All other cases fall back to an O(n) scan.
func (o ObjectValue) Get(key string) (Value, bool) {
	if o.buf != nil && o.hashed {
		return o.hashedGet(key)
	}
	for k, v := range o.All() {
		if k == key {
			return v, true
		}
	}
	return nil, false
}

// hashedGet performs O(1) key lookup using the CompactIntTable embedded by
// the serializer at the end of every HASHED_OBJECT container.
func (o ObjectValue) hashedGet(key string) (Value, bool) {
	objectStart := o.start - preambleLong
	if objectStart < 0 || objectStart+headerOffsetTablePtr+4 > len(o.buf) {
		return nil, false
	}
	tablePtr := int(binary.LittleEndian.Uint32(o.buf[objectStart+headerOffsetTablePtr:]))
	if tablePtr == 0 {
		return nil, false // empty object — no table was written
	}
	tableStart := objectStart + tablePtr
	if tableStart+9 > len(o.buf) {
		return nil, false
	}

	slot := calculateBinaryHashCode(nxHashCodeString(key))
	mask := binary.LittleEndian.Uint64(o.buf[tableStart:])
	if mask&(1<<uint(slot)) == 0 {
		return nil, false // slot empty — key definitely absent
	}

	// Entry index = popcount of mask bits below our slot.
	entryIdx := bits.OnesCount64(mask & ((1 << uint(slot)) - 1))
	sizeIdx := o.buf[tableStart+8]
	if sizeIdx > 2 {
		return nil, false
	}
	entrySize := 1 << sizeIdx // 1, 2, or 4 bytes per entry
	entryOff := tableStart + 9 + entryIdx*entrySize
	if entryOff+entrySize > len(o.buf) {
		return nil, false
	}

	var cbPos int // offset from objectStart to the control block
	switch sizeIdx {
	case 0:
		cbPos = int(o.buf[entryOff])
	case 1:
		cbPos = int(binary.LittleEndian.Uint16(o.buf[entryOff:]))
	default:
		cbPos = int(binary.LittleEndian.Uint32(o.buf[entryOff:]))
	}

	// Walk the collision chain: each control block may point back to a
	// previous one via cbFlagHasCollPtr.
	// Guard: a valid chain can have at most o.count entries (one per field).
	// Without this cap a crafted payload with a self-referential or cyclic
	// collision pointer would loop forever.
	for chainLen := 0; cbPos != 0; chainLen++ {
		if chainLen >= o.count {
			return nil, false
		}
		absPos := objectStart + cbPos
		if absPos >= len(o.buf) {
			return nil, false
		}
		flags := o.buf[absPos]
		absPos++

		var collPtr int
		if flags&cbFlagHasCollPtr != 0 {
			if absPos+4 > len(o.buf) {
				return nil, false
			}
			collPtr = int(binary.LittleEndian.Uint32(o.buf[absPos:]))
			absPos += 4
		}
		if flags&cbFlagHasHash != 0 {
			absPos += 4
		}
		if flags&cbFlagHasOrdinal != 0 {
			absPos += 4
		}

		p := &parser{src: newSliceSource(o.buf), pos: absPos}
		k, err := p.readStringKey()
		if err != nil {
			return nil, false
		}
		v, err := p.readValue()
		if err != nil {
			return nil, false
		}
		if k == key {
			return v, true
		}
		cbPos = collPtr
	}
	return nil, false
}

// MapValue represents NobeX MAP (tag 0xA5).
// Unlike [ObjectValue], map keys can be any [Value] type.
//
// When returned by [NxDeserializer.Next], the value holds a lazy reference to the source
// buffer; entries are decoded on demand. The source buffer must remain valid
// for the lifetime of this value and any values derived from iteration.
//
// For construction (serialization input), populate [Entries] (and [KeyType]) directly.
type MapValue struct {
	Entries []MapEntry // non-nil: constructed; use for serialization input
	KeyType byte       // wire key type tag (0 = inferred from first entry on serialization)

	// Lazy representation set by the parser. buf != nil indicates this path.
	buf   []byte
	start int
	end   int
	count int
}

// Len returns the number of entries.
func (m MapValue) Len() int {
	if m.buf != nil {
		return m.count
	}
	return len(m.Entries)
}

// All iterates over all entries in insertion order, yielding (key, value) pairs.
//
// See [ArrayValue.All] for the depth-limit and error-handling caveats that
// apply to all lazy-container iterators. The same constraints apply here:
// each call starts a fresh parser with depth 0, and parse errors stop
// iteration silently. Use [MapValue.ForEach] to surface errors.
func (m MapValue) All() iter.Seq2[Value, Value] {
	if m.buf != nil {
		return func(yield func(Value, Value) bool) {
			p := &parser{src: newSliceSource(m.buf), pos: m.start}
			for range m.count {
				if err := p.skipControlBlock(); err != nil {
					return
				}
				k, err := p.readValue()
				if err != nil {
					return
				}
				v, err := p.readValue()
				if err != nil || !yield(k, v) {
					return
				}
			}
		}
	}
	return func(yield func(Value, Value) bool) {
		for _, e := range m.Entries {
			if !yield(e.Key, e.Value) {
				return
			}
		}
	}
}

// ForEach calls fn for each entry in insertion order, surfacing parse
// errors. The loop stops on the first error (from parsing or from fn)
// and returns it.
func (m MapValue) ForEach(fn func(k, v Value) error) error {
	if m.buf != nil {
		p := &parser{src: newSliceSource(m.buf), pos: m.start}
		for i := 0; i < m.count; i++ {
			if err := p.skipControlBlock(); err != nil {
				return fmt.Errorf("nobex: map entry %d control block: %w", i, err)
			}
			k, err := p.readValue()
			if err != nil {
				return fmt.Errorf("nobex: map entry %d key: %w", i, err)
			}
			v, err := p.readValue()
			if err != nil {
				return fmt.Errorf("nobex: map entry %d value: %w", i, err)
			}
			if err := fn(k, v); err != nil {
				return err
			}
		}
		return nil
	}
	for _, e := range m.Entries {
		if err := fn(e.Key, e.Value); err != nil {
			return err
		}
	}
	return nil
}

// PairValue represents NobeX PAIR (tag 0xA4) — exactly two values.
// Always fully decoded by the parser (two values; no benefit to lazy decoding).
type PairValue struct {
	Left  Value
	Right Value
}

// ── Type() implementations ────────────────────────────────────────────
// Each method satisfies the [Value] interface.

// Type returns TypeNull.
func (NullValue) Type() Type { return TypeNull }

// Type returns TypeBool.
func (BoolValue) Type() Type { return TypeBool }

// Type returns TypeInt.
func (IntValue) Type() Type { return TypeInt }

// Type returns TypeLong.
func (LongValue) Type() Type { return TypeLong }

// Type returns TypeDouble.
func (DoubleValue) Type() Type { return TypeDouble }

// Type returns TypeTimestamp.
func (TimestampValue) Type() Type { return TypeTimestamp }

// Type returns TypeDuration.
func (DurationValue) Type() Type { return TypeDuration }

// Type returns TypeTimeframe.
func (TimeframeValue) Type() Type { return TypeTimeframe }

// Type returns TypeGeopoint.
func (GeopointValue) Type() Type { return TypeGeopoint }

// Type returns TypeIPv4.
func (IPv4Value) Type() Type { return TypeIPv4 }

// Type returns TypeIPv6.
func (IPv6Value) Type() Type { return TypeIPv6 }

// Type returns TypeSummaryStats.
func (SummaryStatsValue) Type() Type { return TypeSummaryStats }

// Type returns TypeID64.
func (ID64Value) Type() Type { return TypeID64 }

// Type returns TypeID128.
func (ID128Value) Type() Type { return TypeID128 }

// Type returns TypeString.
func (StringValue) Type() Type { return TypeString }

// Type returns TypeBlob.
func (BlobValue) Type() Type { return TypeBlob }

// Type returns TypeIntArray.
func (IntArrayValue) Type() Type { return TypeIntArray }

// Type returns TypeSmartscapeID.
func (SmartscapeIDValue) Type() Type { return TypeSmartscapeID }

// Type returns TypeArray.
func (ArrayValue) Type() Type { return TypeArray }

// Type returns TypeObject.
func (ObjectValue) Type() Type { return TypeObject }

// Type returns TypeMap.
func (MapValue) Type() Type { return TypeMap }

// Type returns TypePair.
func (PairValue) Type() Type { return TypePair }
