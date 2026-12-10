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
)

// BulkVersion7 is the only supported bulk (BIRB) format version. Older
// layouts (v0–v6) are rejected with [ErrUnsupportedBulkVersion].
//
// The v7 layout is a 21-byte TOC header (version + batch count + bulk
// UUID) followed by 45-byte entries.
const BulkVersion7 byte = 7

// MaxCompressedBatchBytes is the ceiling on a single IRB region's stored
// (zstd-compressed) length. Regions declaring a larger compressed length
// are rejected by [BulkOfIngestRecordBatch.IRBRegion] to guard against
// hostile table-of-contents entries before any decompression happens.
const MaxCompressedBatchBytes = 16 * 1024 * 1024 // 16 MiB

// Errors returned when slicing IRB regions out of a bulk.
var (
	// ErrBatchRegionOutOfBounds is returned when a TOC entry's
	// compressed offset/length fall outside the bulk's payload section.
	ErrBatchRegionOutOfBounds = errors.New("birb: batch region out of bounds")

	// ErrBatchTooLarge is returned when a TOC entry's compressed length
	// exceeds [MaxCompressedBatchBytes].
	ErrBatchTooLarge = errors.New("birb: batch compressed length exceeds cap")
)

// BulkOfIngestRecordBatch (BIRB) is a decoded bulk: its table of contents
// paired with the raw payload section that holds the zstd-compressed IRB
// regions the entries point into.
type BulkOfIngestRecordBatch struct {
	// TOC is the decoded table of contents.
	TOC TableOfContents

	// payload is the bytes following the TOC
	payload []byte
}

// ReadBulkOption configures a [ReadBulk] call.
type ReadBulkOption func(*readBulkConfig)

type readBulkConfig struct {
	checksum ChecksumType
}

// WithChecksum makes [ReadBulk] verify a trailing checksum of the given
// type over the whole blob before parsing, then exclude the checksum
// bytes from the payload section. Verification failure returns
// [ErrChecksumMismatch]. The default is [ChecksumNone] (no verification).
func WithChecksum(ct ChecksumType) ReadBulkOption {
	return func(c *readBulkConfig) { c.checksum = ct }
}

// ReadBulk decodes a raw BIRB blob into its table of contents and the
// payload section that holds the compressed IRB regions. It validates
// the TOC (see [ReadTableOfContents]) and retains the payload bytes that
// follow it.
//
// A trailing checksum is verified and stripped only when requested via
// [WithChecksum]; otherwise any trailing bytes are treated as opaque
// payload and never interpreted.
//
// The returned reader borrows data; the caller must keep data valid for
// the reader's lifetime and must not mutate it.
func ReadBulk(data []byte, opts ...ReadBulkOption) (*BulkOfIngestRecordBatch, error) {
	var cfg readBulkConfig
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.checksum != ChecksumNone {
		if err := VerifyChecksum(data, cfg.checksum); err != nil {
			return nil, err
		}
		data = data[:len(data)-cfg.checksum.Length()]
	}
	toc, payloadOffset, err := readTOC(data)
	if err != nil {
		return nil, err
	}
	return &BulkOfIngestRecordBatch{TOC: toc, payload: data[payloadOffset:]}, nil
}

// IRBRegion returns the raw (zstd-compressed) bytes of the IRB region
// referenced by entry, sliced from the bulk's payload section. The
// returned slice aliases the underlying data and must not be mutated.
//
// It returns [ErrBatchTooLarge] if the declared compressed length
// exceeds [MaxCompressedBatchBytes], or [ErrBatchRegionOutOfBounds] if
// the offset/length fall outside the payload section.
func (b *BulkOfIngestRecordBatch) IRBRegion(entry TableOfContentsEntry) ([]byte, error) {
	off := entry.CompressedOffset
	length := entry.CompressedLength
	if off < 0 || length < 0 {
		return nil, fmt.Errorf("%w: offset=%d length=%d", ErrBatchRegionOutOfBounds, off, length)
	}
	if length > MaxCompressedBatchBytes {
		return nil, fmt.Errorf("%w: %d > %d", ErrBatchTooLarge, length, MaxCompressedBatchBytes)
	}
	end := off + length
	if end > len(b.payload) {
		return nil, fmt.Errorf(
			"%w: region [%d:%d] past payload of %d bytes",
			ErrBatchRegionOutOfBounds, off, end, len(b.payload))
	}
	return b.payload[off:end], nil
}

// OpenIRBEntry slices the IRB region for entry and opens it with [OpenIRB],
// tying the bulk and IRB readers together. The entry's [BatchUUID] is
// copied onto the returned reader's [IRBReader.Metadata] (as of now that
// field is carried by the TOC, not the NobeX metadata object).
//
// The caller MUST call [IRBReader.Close] on the returned reader.
func (b *BulkOfIngestRecordBatch) OpenIRBEntry(entry TableOfContentsEntry, opts ...IRBOption) (*IRBReader, error) {
	region, err := b.IRBRegion(entry)
	if err != nil {
		return nil, err
	}
	r, err := OpenIRB(region, opts...)
	if err != nil {
		return nil, err
	}
	r.Metadata.BatchUUID = entry.BatchUUID
	return r, nil
}
