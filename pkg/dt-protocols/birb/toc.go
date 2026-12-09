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
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// Errors returned when decoding a table of contents.
var (
	// ErrUnsupportedBulkVersion is returned when the bulk version byte
	// is not [BulkVersion7].
	ErrUnsupportedBulkVersion = errors.New("birb: unsupported bulk version")

	// ErrMalformedTOC is returned when the input is too short to hold
	// the table-of-contents header or the declared number of entries.
	ErrMalformedTOC = errors.New("birb: malformed table of contents")
)

// TableOfContentsEntry is the per-IRB metadata read from a bulk's table
// of contents. It locates the IRB's compressed bytes within the bulk
// payload and describes the batch they hold.
type TableOfContentsEntry struct {
	// TenantID is the encoded (long) ID of the Dynatrace environment.
	TenantID int64

	// IngestDomainType is the encoded (table, subtype) domain type of
	// the records in the referenced batch.
	IngestDomainType IngestDomainType

	// CompressedOffset is the start of the IRB region relative to the
	// beginning of the bulk's payload section (the bytes after the TOC).
	CompressedOffset int

	// CompressedLength is the number of stored (zstd-compressed) bytes
	// in the IRB region.
	CompressedLength int

	// UncompressedLength is the size of the region's payload after
	// decompression, as declared by the producer.
	UncompressedLength int

	// NumberOfRecords is the number of records in the batch.
	NumberOfRecords int

	// BatchUUID uniquely identifies the batch within the bulk.
	BatchUUID uuid.UUID

	// CombinedFlags is the raw per-entry flags byte. Compose from
	// [TOCEntryFlagRequiresProcessing] and [TOCEntryFlagUntrusted]; the
	// remaining bits are reserved.
	CombinedFlags byte
}

// Named flag bits carried in [TableOfContentsEntry.CombinedFlags] and
// [CompressedBatch.CombinedFlags].
const (
	// TOCEntryFlagRequiresProcessing signals that the batch must be run
	// through pipeline processing.
	TOCEntryFlagRequiresProcessing byte = 1 << 0

	// TOCEntryFlagUntrusted signals that the enclosing BIRB was
	// produced by an external party and its contents must be treated
	// as untrusted.
	TOCEntryFlagUntrusted byte = 1 << 1
)

// TableOfContents is the decoded header of a BIRB blob: the format
// version, the bulk identifier, and the ordered IRB entries that
// describe the compressed batches following it.
type TableOfContents struct {
	// Version is the bulk format version byte.
	Version byte

	// BulkUUID uniquely identifies the bulk.
	BulkUUID uuid.UUID

	// Entries are the per-IRB table-of-contents entries in wire order.
	Entries []TableOfContentsEntry
}

// On-wire sizes of the v7 table of contents.
const (
	// tocHeaderSize is version(1) + batch_count(4) + bulk_uuid(16).
	tocHeaderSize = 21
	// tocEntrySize is the fixed size of one v7 entry: tenant(8) +
	// ingest_domain_type(4) + compressed_offset(4) + compressed_length(4)
	// + uncompressed_length(4) + batch_uuid(16) + flags(1) + records(4).
	tocEntrySize = 45
)

// EncodedSize returns the number of bytes the table of contents occupies
// on the wire (its header plus all entries), i.e. the offset at which
// the bulk's payload section begins.
func (t TableOfContents) EncodedSize() int {
	return tocHeaderSize + len(t.Entries)*tocEntrySize
}

// ReadTableOfContents decodes the table of contents from the front of a
// raw BIRB blob. It validates the bulk version and bounds-checks every
// read.
//
// Only the header and entries are consumed; the compressed payload that
// follows is left untouched. Use [ReadBulk] to also capture the payload
// and access individual IRB regions.
func ReadTableOfContents(data []byte) (TableOfContents, error) {
	toc, _, err := readTOC(data)
	return toc, err
}

// readTOC decodes the table of contents and returns it together with the
// number of bytes it occupies (the payload offset).
func readTOC(data []byte) (TableOfContents, int, error) {
	if len(data) < 1 {
		return TableOfContents{}, 0, fmt.Errorf("%w: empty input", ErrMalformedTOC)
	}
	version := data[0]
	if version != BulkVersion7 {
		return TableOfContents{}, 0, fmt.Errorf("%w: %d", ErrUnsupportedBulkVersion, version)
	}

	if len(data) < tocHeaderSize {
		return TableOfContents{}, 0, fmt.Errorf(
			"%w: %d bytes, need %d for header", ErrMalformedTOC, len(data), tocHeaderSize)
	}

	batchCount := int32(binary.LittleEndian.Uint32(data[1:5]))
	if batchCount < 0 {
		return TableOfContents{}, 0, fmt.Errorf(
			"%w: negative batch count %d", ErrMalformedTOC, batchCount)
	}
	bulkUUID := uuidFromLELongs(data[5:21])

	// Use 64-bit math so a hostile batch count cannot overflow the size
	// computation and slip past the bounds check into a huge allocation.
	need := int64(tocHeaderSize) + int64(batchCount)*int64(tocEntrySize)
	if int64(len(data)) < need {
		return TableOfContents{}, 0, fmt.Errorf(
			"%w: %d bytes, need %d for %d entries",
			ErrMalformedTOC, len(data), need, batchCount)
	}

	entries := make([]TableOfContentsEntry, batchCount)
	off := tocHeaderSize
	for i := range entries {
		entries[i] = readTOCEntry(data[off : off+tocEntrySize])
		off += tocEntrySize
	}

	return TableOfContents{Version: version, BulkUUID: bulkUUID, Entries: entries}, off, nil
}

// readTOCEntry decodes one fixed-size v7 entry. e must be exactly
// [tocEntrySize] bytes; the caller guarantees this. All multibyte
// integers are little-endian.
func readTOCEntry(e []byte) TableOfContentsEntry {
	return TableOfContentsEntry{
		TenantID:           int64(binary.LittleEndian.Uint64(e[0:8])),
		IngestDomainType:   IngestDomainType(int32(binary.LittleEndian.Uint32(e[8:12]))),
		CompressedOffset:   int(int32(binary.LittleEndian.Uint32(e[12:16]))),
		CompressedLength:   int(int32(binary.LittleEndian.Uint32(e[16:20]))),
		UncompressedLength: int(int32(binary.LittleEndian.Uint32(e[20:24]))),
		BatchUUID:          uuidFromLELongs(e[24:40]),
		CombinedFlags:      e[40],
		NumberOfRecords:    int(int32(binary.LittleEndian.Uint32(e[41:45]))),
	}
}

// uuidFromLELongs decodes a UUID stored as two little-endian 64-bit
// longs (most-significant bits first, then least-significant bits) into
// the standard big-endian [uuid.UUID] byte order. b must be 16 bytes.
func uuidFromLELongs(b []byte) uuid.UUID {
	msb := binary.LittleEndian.Uint64(b[0:8])
	lsb := binary.LittleEndian.Uint64(b[8:16])
	var raw [16]byte
	binary.BigEndian.PutUint64(raw[0:8], msb)
	binary.BigEndian.PutUint64(raw[8:16], lsb)
	return raw
}

// writeTOC serializes the table of contents for a bulk carrying
// batches into a fresh []byte.
func writeTOC(batches []CompressedBatch, bulkUUID [16]byte) []byte {
	size := tocHeaderSize + len(batches)*tocEntrySize
	buf := make([]byte, size)

	// Header: version(1) + numberOfBatches(4 LE) + bulk_uuid(16, two 8-byte LE longs).
	buf[0] = BulkVersion7
	binary.LittleEndian.PutUint32(buf[1:5], uint32(len(batches)))
	writeUUIDAsLELongs(buf[5:21], bulkUUID)

	// Entries: compressed_offset is relative to the start of the payload
	// section, which sits immediately after the TOC.
	off := int32(0)
	e := tocHeaderSize
	for _, b := range batches {
		tid := b.Tenant.ID()
		binary.LittleEndian.PutUint64(buf[e+0:e+8], uint64(tid))
		binary.LittleEndian.PutUint32(buf[e+8:e+12], uint32(int32(b.IngestDomainType)))
		binary.LittleEndian.PutUint32(buf[e+12:e+16], uint32(off))
		binary.LittleEndian.PutUint32(buf[e+16:e+20], uint32(int32(len(b.IRBBytes))))
		binary.LittleEndian.PutUint32(buf[e+20:e+24], uint32(int32(b.UncompressedLength)))
		writeUUIDAsLELongs(buf[e+24:e+40], b.BatchUUID)
		buf[e+40] = b.CombinedFlags
		binary.LittleEndian.PutUint32(buf[e+41:e+45], uint32(int32(b.NumberOfRecords)))
		e += tocEntrySize
		off += int32(len(b.IRBBytes)) // cumulative payload overflow ruled out upstream
	}
	return buf
}

// writeUUIDAsLELongs writes u into dst[0:16] as two little-endian 8-byte
// longs (MSB then LSB), matching the layout parsed by [uuidFromLELongs].
func writeUUIDAsLELongs(dst []byte, u [16]byte) {
	msb := binary.BigEndian.Uint64(u[0:8])
	lsb := binary.BigEndian.Uint64(u[8:16])
	binary.LittleEndian.PutUint64(dst[0:8], msb)
	binary.LittleEndian.PutUint64(dst[8:16], lsb)
}
