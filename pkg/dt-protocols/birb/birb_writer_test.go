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

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// buildCompressedBatch constructs a single CompressedBatch via IRBWriter
// with pre-baked tenant / batch UUID / content. Shared test helper.
func buildCompressedBatch(t *testing.T, tenantUUID string, batchUUID [16]byte, content string) birb.CompressedBatch {
	t.Helper()
	dtTenant, _ := tenant.New(tenantUUID)
	md := birb.IngestRecordBatchMetadata{
		RecordType:   birb.IngestDomainTypeLogsGeneric,
		Tenant:       dtTenant,
		IngestSource: "test",
	}
	w, err := birb.NewIRBWriter(md, birb.WithIRBWriterBatchUUID(batchUUID))
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	payload := nobex.ObjectValue{Fields: []nobex.Field{
		{Key: "content", Value: nobex.StringValue{V: content}},
	}}
	if err := w.AddRecord(nobex.ObjectValue{}, payload); err != nil {
		t.Fatalf("AddRecord: %v", err)
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if len(batches) != 1 {
		t.Fatalf("expected 1 batch, got %d", len(batches))
	}
	return batches[0]
}

func TestWriteBulk_RoundTripSingleBatch(t *testing.T) {
	t.Parallel()

	batchID := [16]byte{0xF0, 0x0D, 0xCA, 0xFE, 0xBA, 0xBE, 0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55}
	b := buildCompressedBatch(t, "syn00001", batchID, "hello")

	r, err := birb.WriteBulk([]birb.CompressedBatch{b})
	if err != nil {
		t.Fatalf("WriteBulk: %v", err)
	}

	// Sanity: Size / Len reflect the total on-wire size.
	if got := r.Size(); got <= 21 {
		t.Errorf("Size = %d, want > 21 (TOC header + entry + IRB region)", got)
	}
	if int64(r.Len()) != r.Size() {
		t.Errorf("Len = %d, Size = %d, want equal before any Read", r.Len(), r.Size())
	}

	// Drain the reader.
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if int64(len(got)) != r.Size() {
		t.Errorf("read %d bytes, Size says %d", len(got), r.Size())
	}
	if r.Len() != 0 {
		t.Errorf("Len after drain = %d, want 0", r.Len())
	}

	// Re-parse through ReadBulk.
	bulk, err := birb.ReadBulk(got)
	if err != nil {
		t.Fatalf("ReadBulk: %v", err)
	}
	if bulk.TOC.Version != birb.BulkVersion7 {
		t.Errorf("TOC version = %d, want %d", bulk.TOC.Version, birb.BulkVersion7)
	}
	var zero [16]byte
	if bulk.TOC.BulkUUID == zero {
		t.Error("TOC bulk UUID is zero, want a generated v4 UUID")
	}
	if len(bulk.TOC.Entries) != 1 {
		t.Fatalf("TOC entries = %d, want 1", len(bulk.TOC.Entries))
	}
	entry := bulk.TOC.Entries[0]
	if entry.IngestDomainType != birb.IngestDomainTypeLogsGeneric {
		t.Errorf("entry IDT = %v, want %v", entry.IngestDomainType, birb.IngestDomainTypeLogsGeneric)
	}
	if entry.NumberOfRecords != 1 {
		t.Errorf("entry NumberOfRecords = %d, want 1", entry.NumberOfRecords)
	}
	if entry.BatchUUID != batchID {
		t.Errorf("entry BatchUUID = %x, want %x", entry.BatchUUID, batchID)
	}
	if entry.CompressedLength != len(b.IRBBytes) {
		t.Errorf("entry CompressedLength = %d, want %d", entry.CompressedLength, len(b.IRBBytes))
	}
	if entry.CompressedOffset != 0 {
		t.Errorf("entry CompressedOffset = %d, want 0 (single-batch bulk)", entry.CompressedOffset)
	}
	if want := birb.TOCEntryFlagRequiresProcessing | birb.TOCEntryFlagUntrusted; entry.CombinedFlags != want {
		t.Errorf("entry CombinedFlags = 0x%02x, want 0x%02x (requires_processing | untrusted)",
			entry.CombinedFlags, want)
	}

	// Open the IRB and confirm the round-tripped record.
	rr, err := bulk.OpenIRBEntry(entry)
	if err != nil {
		t.Fatalf("OpenIRBEntry: %v", err)
	}
	t.Cleanup(func() { _ = rr.Close() })
	if rr.Metadata.Tenant.UUID() != "syn00001" {
		t.Errorf("read tenant = %q, want %q", rr.Metadata.Tenant.UUID(), "syn00001")
	}
	if _, err := rr.Next(); err != nil { // record metadata
		t.Fatalf("Next(meta): %v", err)
	}
	payloadRef, err := rr.Next()
	if err != nil {
		t.Fatalf("Next(payload): %v", err)
	}
	if got := stringField(t, payloadRef, "content"); got != "hello" {
		t.Errorf("record content = %q, want %q", got, "hello")
	}
}

// stringField pulls a top-level string field out of an object ref, for
// bulk-level tests that want to spot-check a decoded record payload.
func stringField(t *testing.T, obj *nobex.NxRef, key string) string {
	t.Helper()
	for it := obj.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		if it.KeyUnsafe() == key {
			return it.Value().Str()
		}
	}
	return ""
}

func TestWriteBulk_MultipleBatchesOrderedInPayload(t *testing.T) {
	t.Parallel()

	batches := []birb.CompressedBatch{
		buildCompressedBatch(t, "syn00001", [16]byte{1}, "batch-A"),
		buildCompressedBatch(t, "syn00002", [16]byte{2}, "batch-B"),
		buildCompressedBatch(t, "syn00007", [16]byte{3}, "batch-C"),
	}
	r, err := birb.WriteBulk(batches)
	if err != nil {
		t.Fatalf("WriteBulk: %v", err)
	}
	blob, _ := io.ReadAll(r)

	bulk, err := birb.ReadBulk(blob)
	if err != nil {
		t.Fatalf("ReadBulk: %v", err)
	}
	if got := len(bulk.TOC.Entries); got != 3 {
		t.Fatalf("entries = %d, want 3", got)
	}

	// TOC entries must be in the order supplied, and compressed_offset must
	// advance by each entry's compressed_length (contiguous payload section).
	want := []struct {
		tenant  string
		content string
	}{
		{"syn00001", "batch-A"},
		{"syn00002", "batch-B"},
		{"syn00007", "batch-C"},
	}
	expectedOffset := 0
	for i, entry := range bulk.TOC.Entries {
		if entry.CompressedOffset != expectedOffset {
			t.Errorf("entry %d CompressedOffset = %d, want %d", i, entry.CompressedOffset, expectedOffset)
		}
		if entry.CompressedLength != len(batches[i].IRBBytes) {
			t.Errorf("entry %d CompressedLength = %d, want %d", i, entry.CompressedLength, len(batches[i].IRBBytes))
		}
		expectedOffset += entry.CompressedLength

		rr, err := bulk.OpenIRBEntry(entry)
		if err != nil {
			t.Fatalf("entry %d OpenIRBEntry: %v", i, err)
		}
		if rr.Metadata.Tenant.UUID() != want[i].tenant {
			t.Errorf("entry %d tenant = %q, want %q", i, rr.Metadata.Tenant.UUID(), want[i].tenant)
		}
		if _, err := rr.Next(); err != nil {
			t.Fatalf("entry %d Next(meta): %v", i, err)
		}
		payloadRef, err := rr.Next()
		if err != nil {
			t.Fatalf("entry %d Next(payload): %v", i, err)
		}
		if got := stringField(t, payloadRef, "content"); got != want[i].content {
			t.Errorf("entry %d content = %q, want %q", i, got, want[i].content)
		}
		_ = rr.Close()
	}
}

// TestWriteBulk_WithChecksum drives both trailing checksum types
// end-to-end: WriteBulk emits the checksum, ReadBulk(WithChecksum(…))
// verifies it. A byte-flip in the tail must produce ErrChecksumMismatch.
func TestWriteBulk_WithChecksum(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		ct   birb.ChecksumType
		size int // trailer size
	}{
		{"sha1", birb.ChecksumSHA1, 20},
		{"crc32c", birb.ChecksumCRC32C, 8},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			b := buildCompressedBatch(t, "syn00001", [16]byte{7}, "sum-me")
			plain, err := birb.WriteBulk([]birb.CompressedBatch{b})
			if err != nil {
				t.Fatalf("WriteBulk plain: %v", err)
			}
			plainSize := plain.Size()

			r, err := birb.WriteBulk([]birb.CompressedBatch{b}, birb.WriteWithChecksum(tc.ct))
			if err != nil {
				t.Fatalf("WriteBulk +checksum: %v", err)
			}
			if got, want := r.Size(), plainSize+int64(tc.size); got != want {
				t.Errorf("Size with %s = %d, want %d", tc.name, got, want)
			}

			blob, _ := io.ReadAll(r)

			// Verify + strip via ReadBulk.
			bulk, err := birb.ReadBulk(blob, birb.WithChecksum(tc.ct))
			if err != nil {
				t.Fatalf("ReadBulk with checksum: %v", err)
			}
			if len(bulk.TOC.Entries) != 1 {
				t.Errorf("entries = %d, want 1", len(bulk.TOC.Entries))
			}

			// Flip a byte in the trailer — must be rejected.
			corrupted := bytes.Clone(blob)
			corrupted[len(corrupted)-1] ^= 0xFF
			if _, err := birb.ReadBulk(corrupted, birb.WithChecksum(tc.ct)); !errors.Is(err, birb.ErrChecksumMismatch) {
				t.Errorf("corrupted trailer: err = %v, want ErrChecksumMismatch", err)
			}
		})
	}
}

// TestEncodedBulk_WriteToMatchesRead confirms the WriteTo fast path emits
// the exact same bytes as sequential Reads.
func TestEncodedBulk_WriteToMatchesRead(t *testing.T) {
	t.Parallel()

	batches := []birb.CompressedBatch{
		buildCompressedBatch(t, "syn00001", [16]byte{1}, "one"),
		buildCompressedBatch(t, "syn00001", [16]byte{2}, "two"),
	}

	viaRead, err := birb.WriteBulk(batches)
	if err != nil {
		t.Fatalf("WriteBulk (Read path): %v", err)
	}
	readBytes, _ := io.ReadAll(viaRead)

	viaWriteTo, err := birb.WriteBulk(batches)
	if err != nil {
		t.Fatalf("WriteTo (WriteTo path): %v", err)
	}
	var buf bytes.Buffer
	n, err := viaWriteTo.WriteTo(&buf)
	if err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	if int(n) != len(readBytes) {
		t.Errorf("WriteTo wrote %d bytes, Read produced %d", n, len(readBytes))
	}
	// Bulk UUIDs are freshly generated per WriteBulk call — the 16
	// header bytes at offset 5 will differ. Compare everything else
	// to prove the Read and WriteTo paths emit identical bytes.
	stripBulkUUID := func(b []byte) []byte {
		out := make([]byte, len(b))
		copy(out, b)
		copy(out[5:21], make([]byte, 16))
		return out
	}
	if !bytes.Equal(stripBulkUUID(buf.Bytes()), stripBulkUUID(readBytes)) {
		t.Error("WriteTo output diverges from Read output (outside the bulk-UUID slot)")
	}
	if viaWriteTo.Len() != 0 {
		t.Errorf("Len after WriteTo = %d, want 0", viaWriteTo.Len())
	}
}

// TestEncodedBulk_SmallBufferReads exercises the segment-crossing path.
// Reading 3 bytes at a time forces the reader to bridge every internal
// segment boundary (TOC → IRB region → checksum).
func TestEncodedBulk_SmallBufferReads(t *testing.T) {
	t.Parallel()

	b := buildCompressedBatch(t, "syn00001", [16]byte{1}, "small-reads")
	r, err := birb.WriteBulk([]birb.CompressedBatch{b}, birb.WriteWithChecksum(birb.ChecksumSHA1))
	if err != nil {
		t.Fatalf("WriteBulk: %v", err)
	}

	var out bytes.Buffer
	small := make([]byte, 3)
	for {
		n, rerr := r.Read(small)
		if n > 0 {
			out.Write(small[:n])
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			t.Fatalf("Read: %v", rerr)
		}
	}

	// The reassembled bytes must round-trip through ReadBulk with checksum verification.
	if _, err := birb.ReadBulk(out.Bytes(), birb.WithChecksum(birb.ChecksumSHA1)); err != nil {
		t.Errorf("ReadBulk after piecemeal Read: %v", err)
	}
}

// TestWriteBulk_EmptyBatches allows a zero-batch bulk.
// The reader should decode it into a TOC with zero entries and no payload section.
func TestWriteBulk_EmptyBatches(t *testing.T) {
	t.Parallel()

	r, err := birb.WriteBulk(nil)
	if err != nil {
		t.Fatalf("WriteBulk(nil): %v", err)
	}
	if r.Size() != 21 {
		t.Errorf("Size = %d, want 21 (TOC header only)", r.Size())
	}
	blob, _ := io.ReadAll(r)

	bulk, err := birb.ReadBulk(blob)
	if err != nil {
		t.Fatalf("ReadBulk: %v", err)
	}
	if len(bulk.TOC.Entries) != 0 {
		t.Errorf("entries = %d, want 0", len(bulk.TOC.Entries))
	}
	if bulk.TOC.Version != birb.BulkVersion7 {
		t.Errorf("version = %d, want %d", bulk.TOC.Version, birb.BulkVersion7)
	}
}

// TestWriteBulk_RejectsInvalidInputs pins the validation surface.
func TestWriteBulk_RejectsInvalidInputs(t *testing.T) {
	t.Parallel()

	valid := buildCompressedBatch(t, "syn00001", [16]byte{1}, "ok")

	t.Run("oversized IRB region", func(t *testing.T) {
		t.Parallel()
		bad := valid
		bad.IRBBytes = make([]byte, birb.MaxCompressedBatchBytes+1)
		_, err := birb.WriteBulk([]birb.CompressedBatch{bad})
		if !errors.Is(err, birb.ErrBatchTooLarge) {
			t.Errorf("err = %v, want ErrBatchTooLarge", err)
		}
	})

	t.Run("assembled bulk exceeds MaxBIRBSize", func(t *testing.T) {
		t.Parallel()
		// 3 batches of MaxCompressedBatchBytes (16 MiB) each == 48 MiB
		// of payload, well past the 32 MiB MaxBIRBSize cap. All three
		// CompressedBatch structs share one backing array — the size
		// accounting only reads len(IRBBytes), so we allocate 16 MiB
		// once instead of 48 MiB.
		region := make([]byte, birb.MaxCompressedBatchBytes)
		batches := make([]birb.CompressedBatch, 3)
		for i := range batches {
			batches[i] = birb.CompressedBatch{
				Tenant:   valid.Tenant,
				IRBBytes: region,
			}
		}
		_, err := birb.WriteBulk(batches)
		if !errors.Is(err, birb.ErrBulkTooLarge) {
			t.Errorf("err = %v, want ErrBulkTooLarge", err)
		}
	})
}

func TestWriteBulk_SkipsEmptyBatches(t *testing.T) {
	t.Parallel()

	first := buildCompressedBatch(t, "syn00001", [16]byte{1}, "first")
	second := buildCompressedBatch(t, "syn00002", [16]byte{2}, "second")

	empty := birb.CompressedBatch{
		Tenant:           first.Tenant,
		IngestDomainType: birb.IngestDomainTypeLogsGeneric,
		BatchUUID:        [16]byte{9, 9, 9},
		// IRBBytes intentionally nil
	}

	core, observed := observer.New(zap.WarnLevel)
	logger := zap.New(core)

	bulk, err := birb.WriteBulk(
		[]birb.CompressedBatch{first, empty, second},
		birb.WriteWithLogger(logger),
	)
	if err != nil {
		t.Fatalf("WriteBulk: %v", err)
	}
	blob, _ := io.ReadAll(bulk)

	toc, err := birb.ReadTableOfContents(blob)
	if err != nil {
		t.Fatalf("ReadTableOfContents: %v", err)
	}
	if got, want := len(toc.Entries), 2; got != want {
		t.Fatalf("entries = %d, want %d (empty batch must be skipped)", got, want)
	}
	if toc.Entries[0].BatchUUID != first.BatchUUID {
		t.Errorf("first entry BatchUUID = %x, want %x", toc.Entries[0].BatchUUID, first.BatchUUID)
	}
	if toc.Entries[1].BatchUUID != second.BatchUUID {
		t.Errorf("second entry BatchUUID = %x, want %x", toc.Entries[1].BatchUUID, second.BatchUUID)
	}

	warnings := observed.FilterMessage("birb: skipping batch with empty IRB region").All()
	if len(warnings) != 1 {
		t.Fatalf("skip warnings = %d, want 1", len(warnings))
	}
	if got := warnings[0].ContextMap()["batch_index"]; got != int64(1) {
		t.Errorf("warning batch_index = %v, want 1", got)
	}
}

// TestWriteBulk_RandomBulkUUIDsAreDistinct provides a smoke check that
// the default UUID generator produces distinct values across calls.
func TestWriteBulk_RandomBulkUUIDsAreDistinct(t *testing.T) {
	t.Parallel()

	b := buildCompressedBatch(t, "syn00001", [16]byte{1}, "rnd")
	first, err := birb.WriteBulk([]birb.CompressedBatch{b})
	if err != nil {
		t.Fatalf("first WriteBulk: %v", err)
	}
	firstBlob, _ := io.ReadAll(first)
	second, err := birb.WriteBulk([]birb.CompressedBatch{b})
	if err != nil {
		t.Fatalf("second WriteBulk: %v", err)
	}
	secondBlob, _ := io.ReadAll(second)

	firstTOC, _ := birb.ReadTableOfContents(firstBlob)
	secondTOC, _ := birb.ReadTableOfContents(secondBlob)
	if firstTOC.BulkUUID == secondTOC.BulkUUID {
		t.Errorf("random BulkUUIDs collided: %x", firstTOC.BulkUUID)
	}
}

// TestEncodedBulk_BulkUUIDMatchesEmittedTOC pins that the value
// returned by BulkUUID is the same 16 bytes stamped into the TOC
// header of the emitted bytes. Callers rely on this for logging /
// correlation without re-decoding the blob.
func TestEncodedBulk_BulkUUIDMatchesEmittedTOC(t *testing.T) {
	t.Parallel()

	b := buildCompressedBatch(t, "syn00001", [16]byte{1}, "uuid-round-trip")
	bulk, err := birb.WriteBulk([]birb.CompressedBatch{b})
	if err != nil {
		t.Fatalf("WriteBulk: %v", err)
	}
	got := bulk.BulkUUID()
	var zero [16]byte
	if got == zero {
		t.Error("BulkUUID() = zero, want a generated v4 UUID")
	}

	blob, _ := io.ReadAll(bulk)
	toc, err := birb.ReadTableOfContents(blob)
	if err != nil {
		t.Fatalf("ReadTableOfContents: %v", err)
	}
	if toc.BulkUUID != got {
		t.Errorf("BulkUUID() = %x, TOC.BulkUUID = %x — must match", got, toc.BulkUUID)
	}
}

// TestEncodedBulk_LenTracksReadProgress confirms Len decreases as bytes
// are drained and Size stays fixed.
func TestEncodedBulk_LenTracksReadProgress(t *testing.T) {
	t.Parallel()

	b := buildCompressedBatch(t, "syn00001", [16]byte{1}, "counting")
	r, err := birb.WriteBulk([]birb.CompressedBatch{b})
	if err != nil {
		t.Fatalf("WriteBulk: %v", err)
	}
	total := r.Size()
	if int64(r.Len()) != total {
		t.Errorf("initial Len = %d, want %d", r.Len(), total)
	}

	// Read a chunk.
	buf := make([]byte, 32)
	n, _ := r.Read(buf)
	if int64(r.Len()) != total-int64(n) {
		t.Errorf("Len after reading %d bytes = %d, want %d", n, r.Len(), total-int64(n))
	}
	if r.Size() != total {
		t.Errorf("Size drifted from %d to %d during Read", total, r.Size())
	}
}

// TestWriteBulk_IRBRegionBytesReusedByReference confirms that the
// EncodedBulk does not copy the input IRBRegion slices — mutating them
// after WriteBulk returns changes what the reader sees. Documents the
// borrow contract in code.
func TestWriteBulk_IRBRegionBytesReusedByReference(t *testing.T) {
	t.Parallel()

	b := buildCompressedBatch(t, "syn00001", [16]byte{1}, "borrow-test")
	original := bytes.Clone(b.IRBBytes)

	r, err := birb.WriteBulk([]birb.CompressedBatch{b})
	if err != nil {
		t.Fatalf("WriteBulk: %v", err)
	}

	// Mutate the batch's region AFTER WriteBulk returned but BEFORE we
	// start reading. The reader is expected to observe the mutation
	// (documents the "held by reference" contract).
	b.IRBBytes[0] ^= 0xFF
	blob, _ := io.ReadAll(r)

	// The blob's payload section starts right after the TOC header (21) +
	// entries (45 * 1 = 45) = 66 bytes.
	payload := blob[21+45:]
	if !bytes.Equal(payload, b.IRBBytes) {
		t.Error("EncodedBulk appears to have copied the IRBRegion — expected borrow-by-reference")
	}
	if bytes.Equal(payload, original) {
		t.Error("the mutation was not observed — expected borrow-by-reference to expose it")
	}
}
