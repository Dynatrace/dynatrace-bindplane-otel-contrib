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

package birb

import (
	"errors"
	"fmt"
	"io"

	"go.uber.org/zap"
)

// MaxBIRBSize is the ceiling on a full BIRB blob (TOC + payload + any
// optional trailing checksum) accepted by [WriteBulk].
const MaxBIRBSize = 32 * 1024 * 1024 // 32 MiB

// ErrBulkTooLarge is returned when the assembled bulk (TOC + payload +
// optional checksum trailer) would exceed [MaxBIRBSize].
var ErrBulkTooLarge = errors.New("birb: bulk exceeds max size")

// Compile-time interface assertions.
var (
	_ io.Reader   = (*EncodedBulk)(nil)
	_ io.WriterTo = (*EncodedBulk)(nil)
)

// WriteBulkOption configures a [WriteBulk] call.
type WriteBulkOption func(*writeBulkConfig)

type writeBulkConfig struct {
	checksum ChecksumType
	logger   *zap.Logger
}

// WriteWithChecksum appends a trailing checksum of the given type,
// computed over the whole bulk (TOC + payload) in a single pass while
// [WriteBulk] runs.
//
// Default: [ChecksumNone] (no trailer, matching the read-side default).
func WriteWithChecksum(ct ChecksumType) WriteBulkOption {
	return func(c *writeBulkConfig) { c.checksum = ct }
}

// WriteWithLogger sets the [*zap.Logger] used to report non-fatal
// anomalies that [WriteBulk] encounters.
// Passing nil is a no-op.
//
// Default: [zap.NewNop] (silent).
func WriteWithLogger(l *zap.Logger) WriteBulkOption {
	return func(c *writeBulkConfig) {
		if l != nil {
			c.logger = l
		}
	}
}

// WriteBulk assembles a BIRB from batches and returns an [EncodedBulk]
// that streams the on-wire bytes.
//
// The TOC entries are emitted in the order given; each entry's
// compressed_offset and compressed_length reflect the
// position of its IRB region in the payload section.
//
// The returned [EncodedBulk] borrows the input batches by reference —
// the caller must keep the []CompressedBatch and their IRBBytes
// slices alive (and not mutate them) until reading is complete.
//
// The assembled bulk (TOC + payload + optional trailing checksum)
// must fit in [MaxBIRBSize]; oversize bulks are rejected with
// [ErrBulkTooLarge].
func WriteBulk(batches []CompressedBatch, opts ...WriteBulkOption) (*EncodedBulk, error) {
	cfg := writeBulkConfig{checksum: ChecksumNone, logger: zap.NewNop()}
	for _, o := range opts {
		o(&cfg)
	}
	kept, err := validateBatches(batches, cfg.logger)
	if err != nil {
		return nil, err
	}

	bulkUUID := RandomUUID()
	tocBytes := writeTOC(kept, bulkUUID)

	// Assemble segments: TOC || IRBBytes_0 || ... || IRBBytes_n || [checksum].
	// Capacity is exactly known (1 for TOC + N for IRB regions + at most 1
	// for the checksum trailer), so no re-allocation while appending.
	segments := make([][]byte, 0, 1+len(kept)+1)
	segments = append(segments, tocBytes)
	total := len(tocBytes)
	for i := range kept {
		segments = append(segments, kept[i].IRBBytes)
		total += len(kept[i].IRBBytes)
	}
	if cfg.checksum != ChecksumNone {
		trailer := hashChecksum(cfg.checksum, segments...)
		if trailer == nil {
			return nil, fmt.Errorf("birb: unsupported checksum type %d", cfg.checksum)
		}
		segments = append(segments, trailer)
		total += len(trailer)
	}
	if total > MaxBIRBSize {
		return nil, fmt.Errorf(
			"%w: %d bytes > %d", ErrBulkTooLarge, total, MaxBIRBSize,
		)
	}

	return &EncodedBulk{
		bulkUUID: bulkUUID,
		segments: segments,
		total:    total,
		remain:   total,
	}, nil
}

// validateBatches walks batches, filtering out non-fatal anomalies and
// rejecting the rest. Batches with an empty IRBBytes are dropped from
// the returned slice with a warning; over-cap regions are fatal
// (matching the reader-side [MaxCompressedBatchBytes] bound).
//
// Returns the surviving batches in their original order. When every
// batch is filtered out, the result is an empty slice and no error —
// callers get a bulk whose TOC has zero entries. The whole-bulk
// [MaxBIRBSize] cap is enforced by [WriteBulk] after assembling the
// segments, so this function only checks per-batch invariants.
func validateBatches(batches []CompressedBatch, logger *zap.Logger) ([]CompressedBatch, error) {
	kept := make([]CompressedBatch, 0, len(batches))
	for i, b := range batches {
		if len(b.IRBBytes) == 0 {
			logger.Warn("birb: skipping batch with empty IRB region",
				zap.Int("batch_index", i),
				zap.String("tenant", b.Tenant.UUID()),
			)
			continue
		}
		if len(b.IRBBytes) > MaxCompressedBatchBytes {
			return nil, fmt.Errorf("%w: batch %d has %d bytes > %d",
				ErrBatchTooLarge, i, len(b.IRBBytes), MaxCompressedBatchBytes)
		}
		kept = append(kept, b)
	}
	return kept, nil
}

// EncodedBulk is the byte-encoded form of a BIRB produced by [WriteBulk],
// ready to be streamed straight into an HTTP request body or any other
// [io.Writer]. It carries the pre-built TOC bytes, each input
// CompressedBatch.IRBBytes by reference, and an optional trailing
// checksum.
//
// It implements [io.Reader] and [io.WriterTo], and exposes
// [EncodedBulk.Len] / [EncodedBulk.Size] so callers driving an HTTP
// request body can set Content-Length up front and skip chunked
// encoding:
//
//	bulk, err := birb.WriteBulk(batches)
//	if err != nil { ... }
//	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, bulk)
//	req.ContentLength = bulk.Size()
//	resp, err := http.DefaultClient.Do(req)
//
// Not concurrency-safe.
type EncodedBulk struct {
	// bulkUUID is the v4 UUID stamped into the TOC header at
	// construction.
	bulkUUID [16]byte
	// segments hold, in order: the TOC bytes, each CompressedBatch's
	// IRBBytes (borrowed), and the optional checksum trailer.
	segments [][]byte
	// seg is the index of the current segment; off is the byte offset
	// within segments[seg] of the next unread byte.
	seg int
	off int
	// total is the on-wire size; remain is the bytes not yet emitted.
	total  int
	remain int
}

// BulkUUID returns the v4 UUID stamped into this bulk's TOC header.
func (b *EncodedBulk) BulkUUID() [16]byte { return b.bulkUUID }

// Read implements [io.Reader]. Returns io.EOF once all segments have
// been fully drained. When the final bytes are returned, io.EOF is
// signaled eagerly in the same call.
func (b *EncodedBulk) Read(p []byte) (int, error) {
	if b.remain == 0 {
		return 0, io.EOF
	}
	written := 0
	for len(p) > 0 && b.seg < len(b.segments) {
		seg := b.segments[b.seg]
		if b.off >= len(seg) {
			b.seg++
			b.off = 0
			continue
		}
		m := copy(p, seg[b.off:])
		b.off += m
		written += m
		p = p[m:]
	}
	b.remain -= written
	if written == 0 {
		// All segments drained but remain was positive — internal
		// inconsistency. Surface as EOF to avoid infinite loops in
		// callers like io.Copy.
		b.remain = 0
		return 0, io.EOF
	}
	if b.remain == 0 {
		return written, io.EOF
	}
	return written, nil
}

// WriteTo implements [io.WriterTo]. Writes each remaining segment in
// one Write call — a single syscall per segment when w is a network
// or file writer, without materializing an intermediate buffer.
func (b *EncodedBulk) WriteTo(w io.Writer) (int64, error) {
	var total int64
	for b.seg < len(b.segments) {
		seg := b.segments[b.seg]
		if b.off >= len(seg) {
			b.seg++
			b.off = 0
			continue
		}
		n, err := w.Write(seg[b.off:])
		total += int64(n)
		b.off += n
		b.remain -= n
		if err != nil {
			return total, err
		}
		// Handle partial writes defensively: if w.Write returns n < len(p)
		// the remainder of the segment is retried before advancing.
		if b.off >= len(seg) {
			b.seg++
			b.off = 0
		}
	}
	return total, nil
}

// Reset rewinds the reader to the beginning so the bulk can be
// re-read (e.g. for an HTTP retry).
func (b *EncodedBulk) Reset() {
	b.seg = 0
	b.off = 0
	b.remain = b.total
}

// Len returns the number of unread bytes remaining.
func (b *EncodedBulk) Len() int { return b.remain }

// Size returns the total on-wire size of the encoded bulk in bytes.
// Constant across Reads.
func (b *EncodedBulk) Size() int64 { return int64(b.total) }
