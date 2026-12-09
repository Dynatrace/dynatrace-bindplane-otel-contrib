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

package birb_test

// Synthetic unit tests for the table-of-contents reader (toc.go),
// driven by hand-built v7 bytes rather than golden fixtures.

import (
	"encoding/binary"
	"errors"
	"strconv"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
)

// v7Entry is a synthetic v7 table-of-contents entry used to build test
// bytes. It mirrors the on-wire field order; encodeV7Entry serializes it.
type v7Entry struct {
	tenant             int64
	idt                int32
	compressedOffset   int32
	compressedLength   int32
	uncompressedLength int32
	batchMSB, batchLSB uint64
	flags              byte
	numberOfRecords    int32
}

// encodeV7Entry serializes one 45-byte v7 TOC entry (all integers
// little-endian, batch UUID as msb-long then lsb-long).
func encodeV7Entry(e v7Entry) []byte {
	b := make([]byte, 45)
	binary.LittleEndian.PutUint64(b[0:8], uint64(e.tenant))
	binary.LittleEndian.PutUint32(b[8:12], uint32(e.idt))
	binary.LittleEndian.PutUint32(b[12:16], uint32(e.compressedOffset))
	binary.LittleEndian.PutUint32(b[16:20], uint32(e.compressedLength))
	binary.LittleEndian.PutUint32(b[20:24], uint32(e.uncompressedLength))
	binary.LittleEndian.PutUint64(b[24:32], e.batchMSB)
	binary.LittleEndian.PutUint64(b[32:40], e.batchLSB)
	b[40] = e.flags
	binary.LittleEndian.PutUint32(b[41:45], uint32(e.numberOfRecords))
	return b
}

// encodeV7TOC builds a full v7 table of contents: a 21-byte header
// (version 7 + batch count + bulk UUID as two little-endian longs)
// followed by the encoded entries.
func encodeV7TOC(bulkMSB, bulkLSB uint64, entries ...v7Entry) []byte {
	b := make([]byte, 0, 21+len(entries)*45)
	b = append(b, birb.BulkVersion7)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(entries)))
	b = binary.LittleEndian.AppendUint64(b, bulkMSB)
	b = binary.LittleEndian.AppendUint64(b, bulkLSB)
	for _, e := range entries {
		b = append(b, encodeV7Entry(e)...)
	}
	return b
}

func TestReadTableOfContents_DecodesAllFields(t *testing.T) {
	t.Parallel()
	// Bulk / batch UUIDs are stored as two little-endian longs (msb, lsb)
	// but must decode to the standard big-endian UUID string.
	const bulkMSB, bulkLSB = 0x0102030405060708, 0x090a0b0c0d0e0f10
	const batchMSB, batchLSB = 0x1112131415161718, 0x191a1b1c1d1e1f20
	const wantBulkID = "01020304-0506-0708-090a-0b0c0d0e0f10"
	const wantBatchID = "11121314-1516-1718-191a-1b1c1d1e1f20"

	entry := v7Entry{
		tenant:             0x7967743033343235, // arbitrary encoded tenant
		idt:                int32(birb.IngestDomainTypeLogsGeneric),
		compressedOffset:   0,
		compressedLength:   394,
		uncompressedLength: 740,
		batchMSB:           batchMSB,
		batchLSB:           batchLSB,
		flags:              1,
		numberOfRecords:    2,
	}
	data := encodeV7TOC(bulkMSB, bulkLSB, entry)

	toc, err := birb.ReadTableOfContents(data)
	if err != nil {
		t.Fatalf("ReadTableOfContents: %v", err)
	}
	if toc.Version != birb.BulkVersion7 {
		t.Errorf("Version = %d, want %d", toc.Version, birb.BulkVersion7)
	}
	if got := toc.BulkUUID.String(); got != wantBulkID {
		t.Errorf("BulkID = %s, want %s", got, wantBulkID)
	}
	if got := toc.EncodedSize(); got != 66 {
		t.Errorf("EncodedSize() = %d, want 66", got)
	}
	if len(toc.Entries) != 1 {
		t.Fatalf("Entries = %d, want 1", len(toc.Entries))
	}

	e := toc.Entries[0]
	if e.TenantID != entry.tenant {
		t.Errorf("Tenant = %#x, want %#x", e.TenantID, entry.tenant)
	}
	if e.IngestDomainType != birb.IngestDomainTypeLogsGeneric {
		t.Errorf("IngestDomainType = %d, want %d", e.IngestDomainType, birb.IngestDomainTypeLogsGeneric)
	}
	if e.CompressedOffset != 0 || e.CompressedLength != 394 || e.UncompressedLength != 740 {
		t.Errorf("offset/length = %d/%d/%d, want 0/394/740",
			e.CompressedOffset, e.CompressedLength, e.UncompressedLength)
	}
	if e.NumberOfRecords != 2 {
		t.Errorf("NumberOfRecords = %d, want 2", e.NumberOfRecords)
	}
	if e.CombinedFlags != 1 {
		t.Errorf("CombinedFlags = %d, want 1", e.CombinedFlags)
	}
	if got := e.BatchUUID.String(); got != wantBatchID {
		t.Errorf("BatchUUID = %s, want %s", got, wantBatchID)
	}
}

func TestReadTableOfContents_MultipleEntriesPreserveOrder(t *testing.T) {
	t.Parallel()
	entries := []v7Entry{
		{tenant: 10, idt: int32(birb.IngestDomainTypeLogsGeneric), compressedOffset: 0, compressedLength: 100, numberOfRecords: 1},
		{tenant: 20, idt: int32(birb.IngestDomainTypeMetricsGeneric), compressedOffset: 100, compressedLength: 200, numberOfRecords: 2},
		{tenant: 30, idt: int32(birb.IngestDomainTypeSpansGeneric), compressedOffset: 300, compressedLength: 300, numberOfRecords: 3},
	}
	data := encodeV7TOC(0, 0, entries...)

	toc, err := birb.ReadTableOfContents(data)
	if err != nil {
		t.Fatalf("ReadTableOfContents: %v", err)
	}
	if len(toc.Entries) != 3 {
		t.Fatalf("Entries = %d, want 3", len(toc.Entries))
	}
	if got := toc.EncodedSize(); got != 21+3*45 {
		t.Errorf("EncodedSize() = %d, want %d", got, 21+3*45)
	}
	for i, want := range entries {
		got := toc.Entries[i]
		if got.TenantID != want.tenant ||
			got.IngestDomainType != birb.IngestDomainType(want.idt) ||
			got.CompressedOffset != int(want.compressedOffset) ||
			got.CompressedLength != int(want.compressedLength) ||
			got.NumberOfRecords != int(want.numberOfRecords) {
			t.Errorf("entry %d = %+v, want %+v", i, got, want)
		}
	}
}

// TestReadTableOfContents_SignedFields verifies little-endian decoding
// of the signed int32 entry fields — a hostile negative offset/length
// must round-trip as a negative Go int (later rejected by IRBRegion).
func TestReadTableOfContents_SignedFields(t *testing.T) {
	t.Parallel()
	data := encodeV7TOC(0, 0, v7Entry{
		tenant:           -1,
		compressedOffset: -5,
		compressedLength: -1,
		numberOfRecords:  -1,
	})
	toc, err := birb.ReadTableOfContents(data)
	if err != nil {
		t.Fatalf("ReadTableOfContents: %v", err)
	}
	e := toc.Entries[0]
	if e.TenantID != -1 {
		t.Errorf("Tenant = %d, want -1", e.TenantID)
	}
	if e.CompressedOffset != -5 || e.CompressedLength != -1 || e.NumberOfRecords != -1 {
		t.Errorf("offset/length/records = %d/%d/%d, want -5/-1/-1",
			e.CompressedOffset, e.CompressedLength, e.NumberOfRecords)
	}
}

func TestReadTableOfContents_UnsupportedVersion(t *testing.T) {
	t.Parallel()
	for _, version := range []byte{0, 1, 5, 6, 8, 255} {
		version := version
		t.Run("v"+strconv.Itoa(int(version)), func(t *testing.T) {
			t.Parallel()
			data := make([]byte, 66) // header + one entry worth of bytes
			data[0] = version
			if _, err := birb.ReadTableOfContents(data); !errors.Is(err, birb.ErrUnsupportedBulkVersion) {
				t.Fatalf("version %d: err = %v, want ErrUnsupportedBulkVersion", version, err)
			}
		})
	}
}

func TestReadTableOfContents_Malformed(t *testing.T) {
	t.Parallel()

	// count=2 but only one entry's worth of bytes follow the header.
	shortEntries := encodeV7TOC(0, 0, v7Entry{})
	binary.LittleEndian.PutUint32(shortEntries[1:5], 2)

	// count with the high bit set decodes to a negative int32.
	negCount := encodeV7TOC(0, 0)
	binary.LittleEndian.PutUint32(negCount[1:5], 0x80000000)

	cases := []struct {
		name  string
		input []byte
	}{
		{"empty", nil},
		{"version-only", []byte{birb.BulkVersion7}},
		{"header-truncated", make20WithV7()},
		{"entries-truncated", shortEntries},
		{"negative-batch-count", negCount},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := birb.ReadTableOfContents(tc.input); !errors.Is(err, birb.ErrMalformedTOC) {
				t.Fatalf("err = %v, want ErrMalformedTOC", err)
			}
		})
	}
}

func TestTableOfContents_EncodedSize(t *testing.T) {
	t.Parallel()
	for _, n := range []int{0, 1, 3, 10} {
		toc := birb.TableOfContents{
			Version: birb.BulkVersion7,
			Entries: make([]birb.TableOfContentsEntry, n),
		}
		if got, want := toc.EncodedSize(), 21+n*45; got != want {
			t.Errorf("EncodedSize() with %d entries = %d, want %d", n, got, want)
		}
	}
}

// make20WithV7 returns a 20-byte buffer (one short of the 21-byte header)
// stamped with a supported version so the failure is truncation, not an
// unsupported version.
func make20WithV7() []byte {
	b := make([]byte, 20)
	b[0] = birb.BulkVersion7
	return b
}
