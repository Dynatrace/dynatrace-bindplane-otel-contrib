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
	"math/bits"
)

// Size-index encoding for the on-wire CompactIntTable: BYTE, SHORT, INT.
const (
	sizeIndexByte  byte = 0
	sizeIndexShort byte = 1
	sizeIndexInt   byte = 2
)

// lookupHashed finds a field in a HASHED_OBJECT via the on-wire
// CompactIntTable + collision-chain traversal. Returns the value's
// ref (borrowed from d.refs[r.depth+1]) and true on match; (nil, false)
// on any of: empty table, hash-slot miss, key comparison mismatch after
// walking the whole chain, or malformed wire data.
//
// The caller is [NxRef.Get] on a HASHED_OBJECT ref; plain OBJECT still
// uses the linear-scan path.
//
// Streaming sources: the whole container body is pulled into the
// window upfront so the hash-table / collision-chain walk can seek
// freely inside it without sliding past bytes it may still need.
// For sliceSource the preload is a no-op.
func (d *NxRefDeserializer) lookupHashed(r *NxRef, key string) (*NxRef, bool) {
	if r.tablePtr <= 0 {
		return nil, false // empty container: writeEmptyTablePtr wrote 0
	}
	// Force the whole container's bytes into the streaming window so
	// the hash-table walk can seek freely inside it. No-op for
	// sliceSource. Streaming already keeps everything since pinUpTo
	// (called only by [NxRefDeserializer.Next]) is the sole path that
	// releases memory.
	if _, err := d.p.src.slice(r.containerStart, r.containerEnd-r.containerStart); err != nil {
		return nil, false
	}
	keyHash := nxHashCodeString(key)
	slot := calculateBinaryHashCode(keyHash)

	tableAbs := r.headerStart + r.tablePtr
	pos, ok := d.readCompactTableSlot(tableAbs, slot)
	if !ok || pos <= 0 {
		return nil, false
	}
	return d.findKeyInChain(r, key, pos)
}

// readCompactTableSlot reads slot `slot` (0..hashCapacity-1) from the
// on-wire CompactIntTable at tableAbs. Returns (value, true) on a
// present slot, (0, true) on a mask-miss (not populated), or (0, false)
// on a wire error (truncated, invalid size index).
//
// Wire format:
//
//	occupancy_mask uint64_le  // bit `i` set iff slot `i` is populated
//	size_index     uint8      // 0=byte, 1=short, 2=int; controls slot width
//	values[popcount(mask)]    // packed unsigned integers of the given width
//
// To retrieve slot `i`, count the populated bits below `i` — that gives
// the compact index into `values`.
func (d *NxRefDeserializer) readCompactTableSlot(tableAbs int, slot byte) (int, bool) {
	head, err := d.p.src.slice(tableAbs, 9)
	if err != nil {
		return 0, false
	}
	mask := binary.LittleEndian.Uint64(head[:8])
	sizeIdx := head[8]

	slotBit := uint64(1) << slot
	if mask&slotBit == 0 {
		return 0, true // slot not populated in this table
	}
	compactIdx := bits.OnesCount64(mask & (slotBit - 1))

	var width int
	switch sizeIdx {
	case sizeIndexByte:
		width = 1
	case sizeIndexShort:
		width = 2
	case sizeIndexInt:
		width = 4
	default:
		return 0, false // malformed size index
	}

	valAbs := tableAbs + 9 + compactIdx*width
	valBytes, err := d.p.src.slice(valAbs, width)
	if err != nil {
		return 0, false
	}
	switch width {
	case 1:
		return int(valBytes[0]), true
	case 2:
		return int(binary.LittleEndian.Uint16(valBytes)), true
	default: // 4
		return int(binary.LittleEndian.Uint32(valBytes)), true
	}
}

// findKeyInChain walks the collision chain starting at `pos` (relative
// to r.headerStart) looking for a control-block/key/value tuple whose
// key matches the query. On match, populates d.refs[r.depth+1] with
// the value and returns (that ref, true).
//
// Uses Floyd's tortoise-and-hare cycle detection to bound the walk in
// case of malformed input where the collision chain forms a loop
func (d *NxRefDeserializer) findKeyInChain(r *NxRef, key string, pos int) (*NxRef, bool) {
	base := r.headerStart
	posHare := pos
	for {
		// Read the control block flags at (base + pos). The collision
		// pointer (if present) is always at offset +1 from the flags byte.
		cbAbs := base + pos
		if cbAbs < r.containerStart || cbAbs >= r.containerEnd {
			return nil, false
		}
		flagsSlice, err := d.p.src.slice(cbAbs, 1)
		if err != nil {
			return nil, false
		}
		flags := flagsSlice[0]

		var collisionPtr int
		if flags&cbFlagHasCollPtr != 0 {
			cpSlice, err := d.p.src.slice(cbAbs+1, 4)
			if err != nil {
				return nil, false
			}
			collisionPtr = int(int32(binary.LittleEndian.Uint32(cpSlice)))
		}

		// Skip past the control block to the key.
		cbLen := controlBlockSize(flags)
		keyAbs := cbAbs + cbLen
		if !d.keyMatchesAt(keyAbs, key) {
			// Try the next entry in the collision chain.
			pos = collisionPtr
			if pos <= 0 {
				return nil, false
			}
			var stop bool
			posHare, stop = advanceHare(d, base, pos, posHare, r.containerStart, r.containerEnd)
			if stop {
				return nil, false
			}
			continue
		}
		// Match. Decode the value into the child slot; leave the parser
		// pos advanced (harmless — d.Next() rewinds to refs[0].endOffset).
		d.p.pos = keyAbs
		if _, err := d.p.readStringKeyZeroCopy(); err != nil {
			return nil, false
		}
		child := &d.refs[r.depth+1]
		if err := d.readValueInto(child); err != nil {
			return nil, false
		}
		return child, true
	}
}

// keyMatchesAt reads the string key stored at absolute buffer position
// keyAbs and returns true iff its bytes are exactly `want`. Runs one
// scratch slice into the buffer — no allocation.
func (d *NxRefDeserializer) keyMatchesAt(keyAbs int, want string) bool {
	savedPos := d.p.pos
	d.p.pos = keyAbs
	got, err := d.p.readStringKeyZeroCopy()
	d.p.pos = savedPos
	if err != nil {
		return false
	}
	return got == want
}

// controlBlockSize returns the wire size of a control block whose
// flags byte carries the given bits (the control block's SKIP bits).
func controlBlockSize(flags byte) int {
	size := 1 // flags byte itself
	if flags&cbFlagHasCollPtr != 0 {
		size += 4
	}
	if flags&cbFlagHasHash != 0 {
		size += 4
	}
	if flags&cbFlagHasOrdinal != 0 {
		size += 4
	}
	return size
}

// advanceHare is one step of Floyd's tortoise-and-hare over the
// collision chain. The hare advances two positions per tortoise step;
// if it catches the tortoise, we have a cycle. The equality check happens once after
// the two hops, not once per hop (a mid-hop match is normal: the
// hare's next position IS what the tortoise just moved to).
//
// Returns (newHare, stop) — stop=true means we hit end-of-chain from
// the hare's side (0 result) or detected a cycle (equality with the
// tortoise's new position); either way the caller should abort.
func advanceHare(d *NxRefDeserializer, base, tortoise, hare, containerStart, containerEnd int) (int, bool) {
	if hare == 0 {
		return 0, false
	}
	// Hop 1.
	next, ok := readCollisionPtr(d, base+hare, containerStart, containerEnd)
	if !ok {
		return 0, true
	}
	if next == 0 {
		return 0, false // end of hare's chain — safe to keep going
	}
	hare = next
	// Hop 2.
	next, ok = readCollisionPtr(d, base+hare, containerStart, containerEnd)
	if !ok {
		return 0, true
	}
	if next == 0 {
		return 0, false
	}
	hare = next
	if hare == tortoise {
		return 0, true // cycle detected — bail
	}
	return hare, false
}

// readCollisionPtr reads the collision pointer stored in the control
// block at cbAbs. Returns (0, true) if the field has no collision
// pointer (end of chain), (ptr, true) on success, (0, false) on a
// wire error / out-of-bounds.
func readCollisionPtr(d *NxRefDeserializer, cbAbs, containerStart, containerEnd int) (int, bool) {
	if cbAbs < containerStart || cbAbs >= containerEnd {
		return 0, false
	}
	flagsSlice, err := d.p.src.slice(cbAbs, 1)
	if err != nil {
		return 0, false
	}
	flags := flagsSlice[0]
	if flags&cbFlagHasCollPtr == 0 {
		return 0, true // no collision ptr = end of chain
	}
	cpSlice, err := d.p.src.slice(cbAbs+1, 4)
	if err != nil {
		return 0, false
	}
	return int(int32(binary.LittleEndian.Uint32(cpSlice))), true
}
