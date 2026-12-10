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
	"errors"
	"fmt"
	"io"
	"math"
)

// defaultWindowCapacity is the initial size of the windowedSource
// buffer. It grows as needed when a single value exceeds this size
// (rare in practice — IRB records are typically a few KB).
const defaultWindowCapacity = 64 << 10 // 64 KiB

// retainedBufferCap bounds the size of a windowedSource buffer that
// survives a [windowedSource.reset]. If the buffer grew past this
// (from an outlier record), the next reset drops it back to
// [defaultWindowCapacity]. Keeps steady-state memory bounded for
// pooled deserializers that occasionally see large records.
const retainedBufferCap = 1 << 20 // 1 MiB

// scratchBufferSize is the chunk size for read-and-discard on the
// underlying [io.Reader] when the parser skipped over bytes the
// window never buffered. The reader is sequential (io.Reader has no
// Seek), so unread bytes have to be pulled and thrown away to keep
// the reader positioned correctly for the next top-level value. See
// [windowedSource.discardFromReader].
//
// 4 KiB is chosen to amortize per-Read overhead and stay well within
// L1 cache. Values much smaller waste Read calls; much larger cost
// memory with no throughput gain — reader.Read is throttled by
// decompression, not buffer size.
const scratchBufferSize = 4096

// byteSource is the parser's abstract view of its input. Two
// implementations exist:
//
//   - [sliceSource] is backed by a fixed [][]byte. Random access is
//     free.
//   - [windowedSource] is backed by an [io.Reader] (typically a zstd
//     streaming decoder) and maintains a sliding window of recently
//     decompressed bytes. Forward-only consumption with bounded peak
//     memory regardless of decompressed size.
//
// All byteSource implementations expose the same parser-facing API:
// peek a byte, take a slice of N bytes, query the known length, and
// advance the "pin" past the bytes that are no longer needed.
type byteSource interface {
	// peekByte returns the byte at logical position pos. The cursor is
	// not advanced; the parser tracks position itself.
	peekByte(pos int) (byte, error)

	// slice returns a slice of n bytes starting at logical position
	// pos. The returned slice's backing memory is guaranteed valid
	// until [pinUpTo] is called with a position past pos+n (or until
	// the source is reset).
	slice(pos, n int) ([]byte, error)

	// length returns the total known length in bytes, or -1 if the
	// source is streaming and the end is not yet known.
	length() int

	// hasMoreAt reports whether at least one more byte is available at
	// logical position pos, reading from the underlying source if
	// necessary to decide. A (false, nil) return means a clean
	// end-of-input was reached at pos. A non-nil error is a genuine
	// read/cap failure encountered while probing (never a clean EOF).
	hasMoreAt(pos int) (bool, error)

	// pinUpTo declares that bytes at logical positions strictly less
	// than pos are no longer needed; the source may release them.
	// No-op for [sliceSource]; for [windowedSource] it lets the
	// sliding window advance.
	pinUpTo(pos int)
}

// sliceSource backs the parser with a fixed []byte. Random access is
// O(1); pinUpTo is a no-op (the buffer stays whole). The existing
// lazy [Value] tree iteration paths can reach the backing slice via
// the [sliceSource.bytes] accessor.
type sliceSource struct {
	buf []byte
}

// newSliceSource constructs a sliceSource over data. The returned
// source borrows data; callers must keep it valid for the lifetime
// of the source.
func newSliceSource(data []byte) *sliceSource {
	return &sliceSource{buf: data}
}

func (s *sliceSource) peekByte(pos int) (byte, error) {
	if pos < 0 || pos >= len(s.buf) {
		return 0, fmt.Errorf("unexpected EOF at offset %d", pos)
	}
	return s.buf[pos], nil
}

func (s *sliceSource) slice(pos, n int) ([]byte, error) {
	if n < 0 {
		return nil, fmt.Errorf("negative read length %d at offset %d", n, pos)
	}
	// Written as n > len-pos rather than pos+n > len: both come from the wire
	// and their sum can wrap around, which would let the read through to a slice
	// expression that panics.
	if pos < 0 || n > len(s.buf)-pos {
		return nil, fmt.Errorf("unexpected EOF: need %d bytes at offset %d", n, pos)
	}
	return s.buf[pos : pos+n], nil
}

func (s *sliceSource) length() int { return len(s.buf) }

// hasMoreAt reports whether pos still lands inside the backing slice.
func (s *sliceSource) hasMoreAt(pos int) (bool, error) {
	return pos >= 0 && pos < len(s.buf), nil
}

func (s *sliceSource) pinUpTo(int) {
	// No-op: the underlying slice never shrinks.
}

// bytes returns the backing slice. Only valid for sliceSource — used
// by the lazy [Value] tree containers to construct child parsers over
// the same buffer.
func (s *sliceSource) bytes() []byte { return s.buf }

// windowedSource backs the parser with an [io.Reader] (typically a
// zstd streaming decoder) and maintains a sliding window of recently
// produced bytes. Forward-only: backward seeks past the window's base
// return an error. Peak memory is bounded by the largest single
// top-level value's payload, not by the total stream size.
//
// This is a streaming, read-only view over the payload, with two
// notable properties:
//
//   - The "uncompressed size" cap is enforced at the cumulative
//     bytes-read level rather than as an absolute upper bound on
//     positional access (used for index-time bounds checks).
//   - The window grows dynamically when a single scalar exceeds the
//     initial capacity, then shrinks via [windowedSource.pinUpTo].
type windowedSource struct {
	r io.Reader

	// buf holds the current window. Bytes [base, base+filled) are
	// valid. Indices into buf are buf[i-base] for logical position i.
	buf    []byte
	base   int64 // logical position of buf[0]
	filled int   // number of valid bytes in buf

	// pendingSkip is the number of bytes that pinUpTo asked us to
	// drop, but which were beyond the current window. They will be
	// read-and-discarded on the next ensure() call.
	pendingSkip int64

	// scratch is the read-and-discard buffer used by
	// [windowedSource.discardFromReader]. Allocated lazily on the first
	// discard and kept across [windowedSource.reset], so sources that
	// never discard pay nothing and pooled sources allocate it once.
	scratch []byte

	// consumed is the cumulative number of bytes pulled from the
	// underlying io.Reader, including bytes that were read-and-
	// discarded. Compared against [cap] to enforce the bomb guard.
	consumed int64

	// cap is the hard ceiling on consumed bytes. Once consumed
	// reaches cap, no further reads are attempted; the next access
	// returns an error. 0 = unlimited.
	cap int64

	// eof is set once the reader returns io.EOF. Further reads are
	// fast-path skipped.
	eof bool
}

// newWindowedSource wraps reader in a sliding window. capBytes caps how
// many bytes will be pulled cumulatively from reader — exceeding it
// surfaces an error on the next read. 0 disables the cap.
func newWindowedSource(reader io.Reader, capBytes int64) *windowedSource {
	return &windowedSource{
		r:   reader,
		buf: make([]byte, defaultWindowCapacity),
		cap: capBytes,
	}
}

// reset rebinds an existing windowedSource to a new reader without
// discarding the buffer — the common case for pooled deserializers,
// where the previous window's capacity can amortize allocation across
// many Reset calls.
//
// If the buffer had grown past [retainedBufferCap] (from an outlier
// record), reset drops it and allocates a fresh [defaultWindowCapacity].
// This caps the steady-state memory of a pool that occasionally
// processes a large record.
func (w *windowedSource) reset(reader io.Reader, capBytes int64) {
	w.r = reader
	w.cap = capBytes
	w.base = 0
	w.filled = 0
	w.pendingSkip = 0
	w.consumed = 0
	w.eof = false
	if len(w.buf) > retainedBufferCap {
		w.buf = make([]byte, defaultWindowCapacity)
	}
}

func (w *windowedSource) peekByte(pos int) (byte, error) {
	if err := w.ensure(pos, 1); err != nil {
		return 0, err
	}
	return w.buf[int64(pos)-w.base], nil
}

func (w *windowedSource) slice(pos, n int) ([]byte, error) {
	if n < 0 {
		return nil, fmt.Errorf("negative read length %d at offset %d", n, pos)
	}
	if n == 0 {
		return nil, nil
	}
	if err := w.ensure(pos, n); err != nil {
		return nil, err
	}
	off := int64(pos) - w.base
	return w.buf[off : off+int64(n)], nil
}

// length returns -1: streaming sources don't know their end up front.
func (w *windowedSource) length() int { return -1 }

// hasMoreAt reports whether at least one more byte is available at
// logical position pos. It may pull from the underlying reader to
// decide. A (false, nil) return is a clean end-of-stream at pos; a
// non-nil error is a genuine read or byte-cap failure.
//
// The probe read is not wasteful: any byte pulled here lands in the
// window and is consumed by the following [windowedSource.slice] /
// [windowedSource.peekByte], and it is counted against the byte cap
// exactly once.
func (w *windowedSource) hasMoreAt(pos int) (bool, error) {
	// Already buffered a byte at pos?
	if int64(pos) < w.base+int64(w.filled) {
		return true, nil
	}
	// Reader drained and nothing buffered at pos: clean end.
	if w.eof {
		return false, nil
	}
	if err := w.ensure(pos, 1); err != nil {
		// ensure sets eof once the reader reports io.EOF. If it drained
		// cleanly without reaching pos+1, that's end-of-stream, not a
		// failure; any other error (e.g. byte cap) propagates.
		if w.eof {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// pinUpTo declares that bytes at logical positions strictly less than
// pos are no longer needed.
//
//   - If pos is within the current window, the window slides down
//     (memcpy the tail, advance base).
//   - If pos is beyond the current window, the window is dropped and
//     the surplus is queued in [pendingSkip]; the next ensure() call
//     reads-and-discards those bytes from the underlying reader.
func (w *windowedSource) pinUpTo(pos int) {
	target := int64(pos)
	if target <= w.base+w.pendingSkip {
		return
	}
	overlap := target - w.base
	if overlap > int64(w.filled) {
		// Pin target is past the current window. Drop the window and
		// queue the remaining gap as pendingSkip.
		w.pendingSkip += overlap - int64(w.filled)
		w.base += int64(w.filled)
		w.filled = 0
		return
	}
	// Pin target is within the window: slide the tail down to buf[0].
	if overlap > 0 {
		copy(w.buf, w.buf[overlap:w.filled])
		w.filled -= int(overlap)
		w.base = target
	}
}

// ensure guarantees bytes [pos, pos+n) are present in the window.
// Reads from the underlying reader as needed and applies the byte cap.
func (w *windowedSource) ensure(pos, n int) error {
	// 1. Drain any queued pinUpTo skip.
	if w.pendingSkip > 0 {
		if err := w.discardFromReader(w.pendingSkip); err != nil {
			return err
		}
		w.base += w.pendingSkip
		w.pendingSkip = 0
	}

	// 2. Backward seeks past the pinned base are forbidden.
	if int64(pos) < w.base {
		return fmt.Errorf("nobex: backward seek to %d below pinned base %d", pos, w.base)
	}

	// 3. Forward gaps are absorbed by growing the window, not by
	//    discarding — bytes between the current haveEnd and pos may
	//    still be needed for backward seeks within the current
	//    top-level value (hash-table lookup, re-iteration). The base
	//    advances only via [pinUpTo], which is called by
	//    [NxRefDeserializer.Next] between top-level values.
	haveEnd := w.base + int64(w.filled)

	// 4. Ensure the window covers [pos, pos+n).
	needEnd := int64(pos) + int64(n)
	if needEnd <= haveEnd {
		return nil
	}
	if needEnd-w.base > int64(math.MaxInt) {
		return fmt.Errorf("nobex: read of %d bytes at offset %d does not fit in memory", n, pos)
	}
	needFilled := int(needEnd - w.base)

	// The byte cap is checked against everything this read is going to
	// request, before any memory is committed. The length of a value comes
	// from the wire, so a few header bytes can claim gigabytes: the cap has to
	// refuse that without allocating for it.
	if err := w.checkCap(int64(needFilled - w.filled)); err != nil {
		return err
	}
	for w.filled < needFilled {
		if w.eof {
			break
		}
		// Grow the window with the bytes actually delivered, never ahead of
		// them: a value that claims more than the stream holds costs memory in
		// proportion to the stream, not to the claim. Doubling keeps the copies
		// amortized, and a read never grows the window past what it needs.
		if w.filled == len(w.buf) {
			newBuf := make([]byte, min(len(w.buf)*2, needFilled))
			copy(newBuf, w.buf[:w.filled])
			w.buf = newBuf
		}
		limit := min(len(w.buf), needFilled)
		nRead, err := w.r.Read(w.buf[w.filled:limit])
		w.filled += nRead
		w.consumed += int64(nRead)
		if errors.Is(err, io.EOF) {
			w.eof = true
			break
		}
		if err != nil {
			return err
		}
	}
	if w.filled < needFilled {
		return fmt.Errorf("nobex: unexpected EOF: need %d bytes at offset %d (got %d)",
			n, pos, w.filled-int(int64(pos)-w.base))
	}
	return nil
}

// discardFromReader pulls n bytes from the underlying reader and
// drops them. Called from [ensure] to drain [pendingSkip] — bytes
// the parser advanced past (typically an abandoned iterator's
// unread container body) that must still be consumed from the
// reader before the next top-level value can be read.
//
// This is a steady-state path for common readers: iterating a
// HASHED_OBJECT never reads its trailing hash table, so a caller that
// iterates such a value without calling [NxRef.Get] leaves the table
// for this function to drain on every top-level value. It also fires
// when a caller stops iterating a container mid-way and moves on via
// [NxRefDeserializer.Next].
func (w *windowedSource) discardFromReader(n int64) error {
	if n <= 0 {
		return nil
	}
	if err := w.checkCap(n); err != nil {
		return err
	}
	// The buffer is passed to an io.Reader (an interface call), so a
	// local array would escape to the heap and be allocated on every
	// call. Reuse a per-source buffer instead.
	if w.scratch == nil {
		w.scratch = make([]byte, scratchBufferSize)
	}
	scratch := w.scratch
	remaining := n
	for remaining > 0 {
		if w.eof {
			return fmt.Errorf("nobex: unexpected EOF while discarding %d bytes", n)
		}
		chunk := int64(len(scratch))
		if remaining < chunk {
			chunk = remaining
		}
		nRead, err := w.r.Read(scratch[:chunk])
		remaining -= int64(nRead)
		w.consumed += int64(nRead)
		if errors.Is(err, io.EOF) {
			w.eof = true
			if remaining > 0 {
				return fmt.Errorf("nobex: unexpected EOF while discarding (%d bytes still needed)", remaining)
			}
			return nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// checkCap returns an error if reading additional bytes would push
// consumed past the configured cap.
func (w *windowedSource) checkCap(additional int64) error {
	if w.cap <= 0 {
		return nil
	}
	if w.consumed+additional > w.cap {
		return fmt.Errorf("nobex: streaming source exceeded byte cap of %d (would read %d more)",
			w.cap, additional)
	}
	return nil
}
