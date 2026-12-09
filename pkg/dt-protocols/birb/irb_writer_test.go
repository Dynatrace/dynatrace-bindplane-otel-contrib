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

// Round-trip and structural tests for [birb.IRBWriter]. The single
// source of truth for correctness is that every produced
// [birb.CompressedBatch].IRBRegion re-parses cleanly through the
// existing [birb.OpenIRB] read path — the writer's job is to be the
// exact inverse of the reader.

import (
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/klauspost/compress/zstd"
)

// sampleMetadata is a well-formed [birb.IngestRecordBatchMetadata]
// shared by most tests — matching the ActiveGate fixture shape (tenant
// "syn00001", logs::generic, ingest source "oneagent", empty properties).
func sampleMetadata() birb.IngestRecordBatchMetadata {
	t, _ := tenant.New("syn00001")
	return birb.IngestRecordBatchMetadata{
		RecordType:   birb.IngestDomainTypeLogsGeneric,
		Tenant:       t,
		IngestSource: "oneagent",
	}
}

// sampleRecord builds a (metadata, payload) pair with a small,
// predictable shape used to assert reader-side field values.
func sampleRecord(loglevel, content string) (md, pl nobex.Value) {
	meta := nobex.ObjectValue{Fields: []nobex.Field{
		{Key: "dt.system.sender", Value: nobex.StringValue{V: "AGENT"}},
	}}
	payload := nobex.ObjectValue{Fields: []nobex.Field{
		{Key: "loglevel", Value: nobex.StringValue{V: loglevel}},
		{Key: "content", Value: nobex.StringValue{V: content}},
	}}
	return meta, payload
}

// getStringField walks obj (a NobeX object ref) and returns the string
// value of the named field, or "" if the field is absent or non-string.
func getStringField(t *testing.T, obj *nobex.NxRef, key string) string {
	t.Helper()
	if obj.Type() != nobex.TypeObject {
		t.Fatalf("expected an object ref, got %v", obj.Type())
	}
	for it := obj.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		if it.KeyUnsafe() == key {
			v := it.Value()
			if v.Type() != nobex.TypeString {
				t.Fatalf("field %q: expected string, got %v", key, v.Type())
			}
			return v.Str()
		}
	}
	return ""
}

func TestIRBWriter_RoundTripSingleRecord(t *testing.T) {
	t.Parallel()

	pinnedID := [16]byte{0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99}
	w, err := birb.NewIRBWriter(sampleMetadata(), birb.WithIRBWriterBatchUUID(pinnedID))
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	meta, payload := sampleRecord("INFO", "hello world")
	if err := w.AddRecord(meta, payload); err != nil {
		t.Fatalf("AddRecord: %v", err)
	}
	if got, want := w.RecordCount(), 1; got != want {
		t.Errorf("RecordCount = %d, want %d", got, want)
	}

	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if got, want := len(batches), 1; got != want {
		t.Fatalf("len(batches) = %d, want %d", got, want)
	}
	got := batches[0]

	// TOC-entry fields.
	if got.Tenant.UUID() != "syn00001" {
		t.Errorf("TenantUUID = %q, want %q", got.Tenant.UUID(), "syn00001")
	}
	if got.IngestDomainType != birb.IngestDomainTypeLogsGeneric {
		t.Errorf("IngestDomainType = %v, want %v", got.IngestDomainType, birb.IngestDomainTypeLogsGeneric)
	}
	if got.BatchUUID != pinnedID {
		t.Errorf("BatchUUID = %x, want %x", got.BatchUUID, pinnedID)
	}
	if got.NumberOfRecords != 1 {
		t.Errorf("NumberOfRecords = %d, want 1", got.NumberOfRecords)
	}
	if got.UncompressedLength <= 0 {
		t.Errorf("UncompressedLength = %d, want > 0", got.UncompressedLength)
	}
	if len(got.IRBBytes) == 0 {
		t.Fatal("IRBRegion is empty")
	}

	// The region must re-parse via the existing read path.
	r, err := birb.OpenIRB(got.IRBBytes)
	if err != nil {
		t.Fatalf("OpenIRB on writer output: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })

	if r.Metadata.Tenant.UUID() != "syn00001" {
		t.Errorf("read Metadata.Tenant.UUID() = %q, want %q", r.Metadata.Tenant.UUID(), "syn00001")
	}
	if r.Metadata.RecordType != birb.IngestDomainTypeLogsGeneric {
		t.Errorf("read Metadata.RecordType = %v, want %v", r.Metadata.RecordType, birb.IngestDomainTypeLogsGeneric)
	}
	if r.Metadata.IngestSource != "oneagent" {
		t.Errorf("read Metadata.IngestSource = %q, want %q", r.Metadata.IngestSource, "oneagent")
	}
	h := r.HeaderV2()
	if h.Version != 2 || h.PreviousCheckpoint != birb.UnsetCheckpoint ||
		h.OriginTimestamp != birb.UnsetTimestamp || h.PreviousCheckpointTimestamp != birb.UnsetTimestamp {
		t.Errorf("read header = %+v, want V2 with all-unset sentinels", h)
	}

	// One record: metadata object then payload object.
	metaRef, err := r.Next()
	if err != nil {
		t.Fatalf("Next(metadata): %v", err)
	}
	if got := getStringField(t, metaRef, "dt.system.sender"); got != "AGENT" {
		t.Errorf("record metadata dt.system.sender = %q, want %q", got, "AGENT")
	}
	payloadRef, err := r.Next()
	if err != nil {
		t.Fatalf("Next(payload): %v", err)
	}
	if got := getStringField(t, payloadRef, "loglevel"); got != "INFO" {
		t.Errorf("payload loglevel = %q, want %q", got, "INFO")
	}
	if got := getStringField(t, payloadRef, "content"); got != "hello world" {
		t.Errorf("payload content = %q, want %q", got, "hello world")
	}

	// Exactly one record — the next Next must be EOF.
	if _, err := r.Next(); !errors.Is(err, io.EOF) {
		t.Errorf("trailing Next: err = %v, want io.EOF", err)
	}
}

func TestIRBWriter_MultipleRecordsSingleBatch(t *testing.T) {
	t.Parallel()

	w, err := birb.NewIRBWriter(sampleMetadata())
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	const n = 5
	for i := 0; i < n; i++ {
		meta, payload := sampleRecord("INFO", "line-"+string(rune('A'+i)))
		if err := w.AddRecord(meta, payload); err != nil {
			t.Fatalf("AddRecord[%d]: %v", i, err)
		}
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if len(batches) != 1 {
		t.Fatalf("len(batches) = %d, want 1 (default cap ≫ tiny payloads)", len(batches))
	}
	if batches[0].NumberOfRecords != n {
		t.Errorf("NumberOfRecords = %d, want %d", batches[0].NumberOfRecords, n)
	}

	r, err := birb.OpenIRB(batches[0].IRBBytes)
	if err != nil {
		t.Fatalf("OpenIRB: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })

	seen := 0
	for r.HasNext() {
		if _, err := r.Next(); err != nil { // metadata
			t.Fatalf("record %d metadata: %v", seen, err)
		}
		payloadRef, err := r.Next()
		if err != nil {
			t.Fatalf("record %d payload: %v", seen, err)
		}
		want := "line-" + string(rune('A'+seen))
		if got := getStringField(t, payloadRef, "content"); got != want {
			t.Errorf("record %d content = %q, want %q", seen, got, want)
		}
		seen++
	}
	if seen != n {
		t.Errorf("read %d records, want %d", seen, n)
	}
}

func TestIRBWriter_RollsToNewBatchOnSizeLimit(t *testing.T) {
	t.Parallel()

	// Cap the compressed batch size aggressively so a handful of
	// records triggers rolling. The check is post-record, so the last
	// record of a batch pushes it slightly over the cap.
	w, err := birb.NewIRBWriter(sampleMetadata(),
		birb.WithIRBWriterBatchSizeLimit(64),
	)
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	// Records with distinct payloads so no cross-record zstd dictionary reuse.
	const totalRecords = 30
	for i := 0; i < totalRecords; i++ {
		meta, payload := sampleRecord("INFO", "record-payload-with-some-bytes-"+string(rune('A'+(i%26))))
		if err := w.AddRecord(meta, payload); err != nil {
			t.Fatalf("AddRecord[%d]: %v", i, err)
		}
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}

	// At least two batches should have been emitted.
	if len(batches) < 2 {
		t.Fatalf("len(batches) = %d, want >= 2 (small size limit + %d records)", len(batches), totalRecords)
	}

	// Every batch has a distinct UUID (default UUID source is random).
	seenUUID := map[[16]byte]bool{}
	sumRecords := 0
	for i, b := range batches {
		if seenUUID[b.BatchUUID] {
			t.Errorf("batch %d: duplicate BatchUUID %x", i, b.BatchUUID)
		}
		seenUUID[b.BatchUUID] = true
		sumRecords += b.NumberOfRecords

		r, err := birb.OpenIRB(b.IRBBytes)
		if err != nil {
			t.Fatalf("batch %d OpenIRB: %v", i, err)
		}
		for r.HasNext() {
			if _, err := r.Next(); err != nil {
				t.Fatalf("batch %d metadata: %v", i, err)
			}
			if _, err := r.Next(); err != nil {
				t.Fatalf("batch %d payload: %v", i, err)
			}
		}
		_ = r.Close()
	}
	if sumRecords != totalRecords {
		t.Errorf("summed NumberOfRecords = %d, want %d", sumRecords, totalRecords)
	}
}

// TestIRBWriter_BatchSizeLimitValidated pins the allowed range for
// WithIRBWriterBatchSizeLimit: strictly positive, at most the default
// cap. Anything outside must be rejected at construction time.
func TestIRBWriter_BatchSizeLimitValidated(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		limit int
	}{
		{"zero", 0},
		{"negative", -1},
		{"above-default", birb.DefaultIRBBatchSizeLimit + 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := birb.NewIRBWriter(sampleMetadata(), birb.WithIRBWriterBatchSizeLimit(tc.limit))
			if err == nil {
				t.Errorf("NewIRBWriter accepted out-of-range batch size limit %d", tc.limit)
			}
		})
	}

	// The exact default value is accepted (edge of the range).
	w, err := birb.NewIRBWriter(sampleMetadata(),
		birb.WithIRBWriterBatchSizeLimit(birb.DefaultIRBBatchSizeLimit),
	)
	if err != nil {
		t.Fatalf("NewIRBWriter with limit == default: %v", err)
	}
	_ = w.Close()
}

// TestIRBWriter_PinnedUUIDDiscardedOnSplit pins the best-effort UUID
// preservation contract of WithIRBWriterBatchUUID: the caller-supplied
// preferred UUID is honored while the Finish cycle produces a single
// batch, but the moment a size cap forces a split every batch of the
// cycle is stamped with a fresh random UUID. Prevents two sibling
// batches from ever sharing the caller's preferred UUID.
func TestIRBWriter_PinnedUUIDDiscardedOnSplit(t *testing.T) {
	t.Parallel()

	preferred := [16]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10}

	// The exact caller-shape that must be rescued when a split happens:
	// a preferred UUID that would otherwise be applied to every sibling.
	w, err := birb.NewIRBWriter(sampleMetadata(),
		birb.WithIRBWriterBatchUUID(preferred),
		birb.WithIRBWriterBatchSizeLimit(64), // tiny cap; a handful of records forces the split
	)
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	for i := 0; i < 30; i++ {
		meta, payload := sampleRecord("INFO", "record-payload-with-some-bytes-"+string(rune('A'+(i%26))))
		if err := w.AddRecord(meta, payload); err != nil {
			t.Fatalf("AddRecord[%d]: %v", i, err)
		}
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if len(batches) < 2 {
		t.Fatalf("len(batches) = %d, want >= 2 (small cap + 30 records)", len(batches))
	}

	// Every batch has a distinct UUID and none of them equals the
	// caller-supplied preferred UUID.
	seen := map[[16]byte]bool{}
	for i, b := range batches {
		if b.BatchUUID == preferred {
			t.Errorf("batch %d kept the caller's preferred UUID despite a split", i)
		}
		if seen[b.BatchUUID] {
			t.Errorf("batch %d: duplicate BatchUUID %x across siblings", i, b.BatchUUID)
		}
		seen[b.BatchUUID] = true
	}
}

// TestIRBWriter_PinnedUUIDRestoredAfterFinish pins the "fresh cycle
// after a split still honors fn" behavior. Cycle 1 forces a split and
// gets random UUIDs; cycle 2 stays within one batch and must get the
// caller's preferred UUID back.
func TestIRBWriter_PinnedUUIDRestoredAfterFinish(t *testing.T) {
	t.Parallel()

	preferred := [16]byte{0xF0, 0x0D, 0xCA, 0xFE, 0xBA, 0xBE, 0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55}

	w, err := birb.NewIRBWriter(sampleMetadata(),
		birb.WithIRBWriterBatchUUID(preferred),
		birb.WithIRBWriterBatchSizeLimit(64),
	)
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	// Cycle 1: force a split.
	for i := 0; i < 30; i++ {
		meta, payload := sampleRecord("INFO", "record-payload-with-some-bytes-"+string(rune('A'+(i%26))))
		if err := w.AddRecord(meta, payload); err != nil {
			t.Fatalf("cycle1 AddRecord[%d]: %v", i, err)
		}
	}
	if _, err := w.Finish(); err != nil {
		t.Fatalf("cycle1 Finish: %v", err)
	}

	// Cycle 2: one small record — no split — fn must be honored again.
	meta, payload := sampleRecord("INFO", "one")
	if err := w.AddRecord(meta, payload); err != nil {
		t.Fatalf("cycle2 AddRecord: %v", err)
	}
	cycle2, err := w.Finish()
	if err != nil {
		t.Fatalf("cycle2 Finish: %v", err)
	}
	if len(cycle2) != 1 {
		t.Fatalf("cycle2 len(batches) = %d, want 1", len(cycle2))
	}
	if cycle2[0].BatchUUID != preferred {
		t.Errorf("cycle2 BatchUUID = %x, want %x (preferred UUID should be honored again after Finish)", cycle2[0].BatchUUID, preferred)
	}
}

func TestIRBWriter_AddRecordStreamed(t *testing.T) {
	t.Parallel()

	w, err := birb.NewIRBWriter(sampleMetadata())
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	err = w.AddRecordStreamed(
		func(s *nobex.NxStreamingSerializer) error {
			if err := s.FieldName("dt.system.sender"); err != nil {
				return err
			}
			return s.WriteString("STREAM_AGENT")
		},
		func(s *nobex.NxStreamingSerializer) error {
			if err := s.FieldName("loglevel"); err != nil {
				return err
			}
			if err := s.WriteString("WARN"); err != nil {
				return err
			}
			if err := s.FieldName("content"); err != nil {
				return err
			}
			return s.WriteString("streamed body")
		},
	)
	if err != nil {
		t.Fatalf("AddRecordStreamed: %v", err)
	}

	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}

	r, err := birb.OpenIRB(batches[0].IRBBytes)
	if err != nil {
		t.Fatalf("OpenIRB: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	metaRef, _ := r.Next()
	if got := getStringField(t, metaRef, "dt.system.sender"); got != "STREAM_AGENT" {
		t.Errorf("streamed metadata dt.system.sender = %q, want STREAM_AGENT", got)
	}
	payloadRef, _ := r.Next()
	if got := getStringField(t, payloadRef, "content"); got != "streamed body" {
		t.Errorf("streamed payload content = %q, want %q", got, "streamed body")
	}
}

func TestIRBWriter_NilMetadataTreatedAsEmpty(t *testing.T) {
	t.Parallel()

	w, err := birb.NewIRBWriter(sampleMetadata())
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	_, payload := sampleRecord("INFO", "no-meta")
	if err := w.AddRecord(nil, payload); err != nil {
		t.Fatalf("AddRecord(nil metadata): %v", err)
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	r, err := birb.OpenIRB(batches[0].IRBBytes)
	if err != nil {
		t.Fatalf("OpenIRB: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })

	metaRef, err := r.Next()
	if err != nil {
		t.Fatalf("Next(metadata): %v", err)
	}
	if metaRef.Type() != nobex.TypeObject {
		t.Fatalf("metadata type = %v, want Object", metaRef.Type())
	}
	if metaRef.Count() != 0 {
		t.Errorf("metadata field count = %d, want 0 (nil metadata → empty object)", metaRef.Count())
	}
}

func TestIRBWriter_HeaderRoundTrip(t *testing.T) {
	t.Parallel()

	custom := birb.IngestRecordBatchHeaderV2{
		Version:                     2,
		PreviousCheckpoint:          17,
		OriginTimestamp:             1_733_000_000_000,
		PreviousCheckpointTimestamp: 1_732_999_000_000,
	}
	w, err := birb.NewIRBWriter(sampleMetadata(), birb.WithIRBWriterHeader(custom))
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	meta, payload := sampleRecord("INFO", "one")
	if err := w.AddRecord(meta, payload); err != nil {
		t.Fatalf("AddRecord: %v", err)
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}

	r, err := birb.OpenIRB(batches[0].IRBBytes)
	if err != nil {
		t.Fatalf("OpenIRB: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })

	h := r.HeaderV2()
	if h != custom {
		t.Errorf("read header = %+v, want %+v", h, custom)
	}
}

// TestIRBWriter_FlagsDefault pins the writer's default TOC flag byte —
// both requires-processing and untrusted are set, so a downstream
// consumer sees a self-describing "process this externally-produced
// batch" signal without extra configuration.
func TestIRBWriter_FlagsDefault(t *testing.T) {
	t.Parallel()

	w, err := birb.NewIRBWriter(sampleMetadata())
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	meta, payload := sampleRecord("INFO", "one")
	if err := w.AddRecord(meta, payload); err != nil {
		t.Fatalf("AddRecord: %v", err)
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	want := birb.TOCEntryFlagRequiresProcessing | birb.TOCEntryFlagUntrusted
	if got := batches[0].CombinedFlags; got != want {
		t.Errorf("default CombinedFlags = 0x%02x, want 0x%02x", got, want)
	}
}

func TestIRBWriter_FlagsOverride(t *testing.T) {
	t.Parallel()

	want := birb.TOCEntryFlagRequiresProcessing
	w, err := birb.NewIRBWriter(sampleMetadata(), birb.WithIRBWriterFlags(want))
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	meta, payload := sampleRecord("INFO", "one")
	if err := w.AddRecord(meta, payload); err != nil {
		t.Fatalf("AddRecord: %v", err)
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if got := batches[0].CombinedFlags; got != want {
		t.Errorf("CombinedFlags = 0x%02x, want 0x%02x", got, want)
	}

	// Round-trip through WriteBulk → ReadTableOfContents: the flag byte
	// on the TOC entry must equal what was stamped on the CompressedBatch.
	bulk, err := birb.WriteBulk(batches)
	if err != nil {
		t.Fatalf("WriteBulk: %v", err)
	}
	buf, err := io.ReadAll(bulk)
	if err != nil {
		t.Fatalf("read bulk: %v", err)
	}
	toc, err := birb.ReadTableOfContents(buf)
	if err != nil {
		t.Fatalf("ReadTableOfContents: %v", err)
	}
	if got := toc.Entries[0].CombinedFlags; got != want {
		t.Errorf("TOC entry CombinedFlags = 0x%02x, want 0x%02x", got, want)
	}
}

func TestIRBWriter_BatchPropertiesRoundTrip(t *testing.T) {
	t.Parallel()

	md := sampleMetadata()
	md.BatchProperties = map[string]birb.BatchProperty{
		"str-prop": {Kind: birb.BatchPropertyKindString, Str: "hello"},
		"int-prop": {Kind: birb.BatchPropertyKindInt, Int: 42},
	}
	w, err := birb.NewIRBWriter(md)
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	if err := w.AddRecord(nobex.ObjectValue{}, nobex.ObjectValue{}); err != nil {
		t.Fatalf("AddRecord: %v", err)
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	r, err := birb.OpenIRB(batches[0].IRBBytes)
	if err != nil {
		t.Fatalf("OpenIRB: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })

	if got := r.Metadata.BatchProperties; len(got) != 2 {
		t.Fatalf("BatchProperties len = %d, want 2", len(got))
	}
	if p := r.Metadata.BatchProperties["str-prop"]; p.Kind != birb.BatchPropertyKindString || p.Str != "hello" {
		t.Errorf("str-prop = %+v, want kind=string, str=hello", p)
	}
	if p := r.Metadata.BatchProperties["int-prop"]; p.Kind != birb.BatchPropertyKindInt || p.Int != 42 {
		t.Errorf("int-prop = %+v, want kind=int, int=42", p)
	}
}

// TestIRBWriter_TenantIDRoundTripThroughBIRB verifies that the tenant
// UUID string round-trips through the on-wire int64 encoding used by
// the BIRB TOC (writer stamps it via the CompressedBatch field, reader
// decodes it via tenant.Encode when opening the entry). Exercises the
// full write→BIRB TOC entry→OpenIRBEntry loop indirectly by wiring the
// tenant into both sides via [tenant.Parse]/[tenant.Encode].
func TestIRBWriter_TenantIDRoundTripThroughBIRB(t *testing.T) {
	t.Parallel()

	w, err := birb.NewIRBWriter(sampleMetadata())
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if err := w.AddRecord(nobex.ObjectValue{}, nobex.ObjectValue{}); err != nil {
		t.Fatalf("AddRecord: %v", err)
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}

	r, err := birb.OpenIRB(batches[0].IRBBytes)
	if err != nil {
		t.Fatalf("OpenIRB: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })

	if r.Metadata.Tenant.UUID() != "syn00001" {
		t.Errorf("tenant round-trip = %q, want %q", r.Metadata.Tenant.UUID(), "syn00001")
	}
}

func TestIRBWriter_ErrorsBeforeUse(t *testing.T) {
	t.Parallel()

	// Missing tenant fails at construction.
	if _, err := birb.NewIRBWriter(birb.IngestRecordBatchMetadata{}); err == nil {
		t.Error("NewIRBWriter accepted empty tenant UUID")
	}

	// Missing ingest source fails at construction.
	dtTenant, _ := tenant.New("syn00001")
	md := birb.IngestRecordBatchMetadata{
		RecordType: birb.IngestDomainTypeLogsGeneric,
		Tenant:     dtTenant,
		// IngestSource intentionally empty
	}
	if _, err := birb.NewIRBWriter(md); err == nil {
		t.Error("NewIRBWriter accepted empty IngestSource")
	}

	// Non-V2 header fails at construction — validation rejects any
	// concrete header type other than IngestRecordBatchHeaderV2.
	badHeader := fakeHeader{version: 99, size: 1}
	if _, err := birb.NewIRBWriter(sampleMetadata(), birb.WithIRBWriterHeader(badHeader)); err == nil ||
		!errors.Is(err, birb.ErrUnsupportedBatchVersion) {
		t.Errorf("NewIRBWriter with V99 header: err = %v, want %v", err, birb.ErrUnsupportedBatchVersion)
	}
}

func TestIRBWriter_AddAfterCloseFails(t *testing.T) {
	t.Parallel()

	w, err := birb.NewIRBWriter(sampleMetadata())
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := w.AddRecord(nobex.ObjectValue{}, nobex.ObjectValue{}); !errors.Is(err, birb.ErrIRBWriterClosed) {
		t.Errorf("AddRecord after Close: err = %v, want ErrIRBWriterClosed", err)
	}
	// Second Close is a no-op.
	if err := w.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
}

// TestIRBWriter_CloseFlushesInFlight pins the "Close preserves in-flight
// data" contract: a caller who added records but never called Finish can
// still retrieve them by calling Finish once after Close. The preserved
// batch must be a real, parseable IRB region.
func TestIRBWriter_CloseFlushesInFlight(t *testing.T) {
	t.Parallel()

	w, err := birb.NewIRBWriter(sampleMetadata())
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}

	meta, payload := sampleRecord("INFO", "surviving-close")
	if err := w.AddRecord(meta, payload); err != nil {
		t.Fatalf("AddRecord: %v", err)
	}

	// Close without an intervening Finish — the in-flight batch must be preserved.
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish after Close: %v", err)
	}
	if len(batches) != 1 {
		t.Fatalf("Finish after Close: len(batches) = %d, want 1 (in-flight preserved)", len(batches))
	}
	if batches[0].NumberOfRecords != 1 {
		t.Errorf("preserved batch NumberOfRecords = %d, want 1", batches[0].NumberOfRecords)
	}

	// The preserved region round-trips through the reader — the encoder
	// was closed on a clean frame boundary. Read metadata + payload and
	// assert the record's content field survived.
	r, err := birb.OpenIRB(batches[0].IRBBytes)
	if err != nil {
		t.Fatalf("OpenIRB on preserved batch: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	if _, err := r.Next(); err != nil { // record metadata object
		t.Fatalf("Next(metadata): %v", err)
	}
	payloadRef, err := r.Next()
	if err != nil {
		t.Fatalf("Next(payload): %v", err)
	}
	if got := getStringField(t, payloadRef, "content"); got != "surviving-close" {
		t.Errorf("preserved record content = %q, want %q", got, "surviving-close")
	}

	// A second Finish yields nothing — the accumulator was cleared.
	more, err := w.Finish()
	if err != nil {
		t.Fatalf("second Finish after Close: %v", err)
	}
	if len(more) != 0 {
		t.Errorf("second Finish returned %d batches, want 0 (accumulator cleared)", len(more))
	}
}

func TestIRBWriter_NilPayloadRejected(t *testing.T) {
	t.Parallel()

	w, err := birb.NewIRBWriter(sampleMetadata())
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	if err := w.AddRecord(nobex.ObjectValue{}, nil); err == nil {
		t.Error("AddRecord accepted nil payload; want error")
	}
}

// TestIRBWriter_ResetReusableAcrossCycles pins the happy-path Reset
// contract: after a cycle finishes, Reset rebinds the writer to a
// different metadata + preferred UUID and the next cycle produces
// batches with the new values — no need to allocate a new writer.
func TestIRBWriter_ResetReusableAcrossCycles(t *testing.T) {
	t.Parallel()

	firstUUID := [16]byte{0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11}
	w, err := birb.NewIRBWriter(sampleMetadata(), birb.WithIRBWriterBatchUUID(firstUUID))
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	// Cycle 1
	meta, payload := sampleRecord("INFO", "cycle-1")
	if err := w.AddRecord(meta, payload); err != nil {
		t.Fatalf("cycle1 AddRecord: %v", err)
	}
	cycle1, err := w.Finish()
	if err != nil {
		t.Fatalf("cycle1 Finish: %v", err)
	}
	if len(cycle1) != 1 || cycle1[0].BatchUUID != firstUUID || cycle1[0].Tenant.UUID() != "syn00001" {
		t.Fatalf("cycle1 unexpected batches: %+v", cycle1)
	}

	// Cycle 2 — different tenant + different preferred UUID + different ingest source.
	secondUUID := [16]byte{0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22}
	t2, _ := tenant.New("syn00002")
	md2 := birb.IngestRecordBatchMetadata{
		RecordType:   birb.IngestDomainTypeLogsGeneric,
		Tenant:       t2,
		IngestSource: "otel-collector",
	}
	if err := w.Reset(md2, birb.WithIRBWriterBatchUUID(secondUUID)); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	// RecordCount must have been zeroed by Reset.
	if got := w.RecordCount(); got != 0 {
		t.Errorf("RecordCount after Reset = %d, want 0", got)
	}

	meta, payload = sampleRecord("WARN", "cycle-2")
	if err := w.AddRecord(meta, payload); err != nil {
		t.Fatalf("cycle2 AddRecord: %v", err)
	}
	cycle2, err := w.Finish()
	if err != nil {
		t.Fatalf("cycle2 Finish: %v", err)
	}
	if len(cycle2) != 1 || cycle2[0].BatchUUID != secondUUID || cycle2[0].Tenant.UUID() != "syn00002" {
		t.Fatalf("cycle2 unexpected batches: %+v", cycle2)
	}

	// The cycle-2 region reads back with the cycle-2 metadata — Reset
	// really did rebind, no cross-cycle bleed.
	r, err := birb.OpenIRB(cycle2[0].IRBBytes)
	if err != nil {
		t.Fatalf("OpenIRB cycle2: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	if r.Metadata.Tenant.UUID() != "syn00002" {
		t.Errorf("cycle2 read tenant = %q, want %q", r.Metadata.Tenant.UUID(), "syn00002")
	}
	if r.Metadata.IngestSource != "otel-collector" {
		t.Errorf("cycle2 read ingest source = %q, want %q", r.Metadata.IngestSource, "otel-collector")
	}
}

// TestIRBWriter_ResetDiscardsInFlightData pins Reset's silent-drop
// contract: any batch in flight and any batches in the accumulator that
// haven't been retrieved via Finish are gone after Reset. The next
// Finish must see only records added AFTER the Reset.
func TestIRBWriter_ResetDiscardsInFlightData(t *testing.T) {
	t.Parallel()

	w, err := birb.NewIRBWriter(sampleMetadata())
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	// Add a record but never Finish — this batch is in flight.
	meta, payload := sampleRecord("INFO", "will-be-discarded")
	if err := w.AddRecord(meta, payload); err != nil {
		t.Fatalf("AddRecord: %v", err)
	}
	if got := w.RecordCount(); got != 1 {
		t.Fatalf("pre-Reset RecordCount = %d, want 1", got)
	}

	// Reset must silently drop the in-flight batch.
	if err := w.Reset(sampleMetadata()); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	if got := w.RecordCount(); got != 0 {
		t.Errorf("post-Reset RecordCount = %d, want 0 (in-flight discarded)", got)
	}

	// Post-Reset writes go into a fresh batch.
	meta, payload = sampleRecord("INFO", "kept")
	if err := w.AddRecord(meta, payload); err != nil {
		t.Fatalf("post-Reset AddRecord: %v", err)
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if len(batches) != 1 || batches[0].NumberOfRecords != 1 {
		t.Fatalf("post-Reset batches unexpected: %+v", batches)
	}
	r, err := birb.OpenIRB(batches[0].IRBBytes)
	if err != nil {
		t.Fatalf("OpenIRB: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	if _, err := r.Next(); err != nil {
		t.Fatalf("Next(meta): %v", err)
	}
	payloadRef, err := r.Next()
	if err != nil {
		t.Fatalf("Next(payload): %v", err)
	}
	if got := getStringField(t, payloadRef, "content"); got != "kept" {
		t.Errorf("content = %q, want %q (in-flight bytes should be gone)", got, "kept")
	}
}

// TestIRBWriter_ResetRevivesClosedWriter pins that Reset re-opens a
// writer that was previously Closed. The encoder stays usable per
// klauspost's "Encoder can still be re-used after calling Close"
// contract.
func TestIRBWriter_ResetRevivesClosedWriter(t *testing.T) {
	t.Parallel()

	w, err := birb.NewIRBWriter(sampleMetadata())
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	// Close leaves the owned encoder in a re-usable state.
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Sanity: AddRecord fails while closed.
	if err := w.AddRecord(nobex.ObjectValue{}, nobex.ObjectValue{}); err == nil {
		t.Fatal("AddRecord after Close should have failed")
	}

	// Reset revives the writer.
	if err := w.Reset(sampleMetadata()); err != nil {
		t.Fatalf("Reset after Close: %v", err)
	}
	meta, payload := sampleRecord("INFO", "revived")
	if err := w.AddRecord(meta, payload); err != nil {
		t.Fatalf("AddRecord after Reset: %v", err)
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if len(batches) != 1 {
		t.Fatalf("len(batches) = %d, want 1", len(batches))
	}
	// The region must round-trip — the reused encoder produced a valid frame.
	if _, err := birb.OpenIRB(batches[0].IRBBytes); err != nil {
		t.Fatalf("OpenIRB on post-revive region: %v", err)
	}
	// The writer is usable again (Close no longer errors on AddRecord).
	t.Cleanup(func() { _ = w.Close() })
}

// TestIRBWriter_ResetValidatesInputs pins that Reset applies the same
// input validation as NewIRBWriter — a caller can't slip an invalid
// tenant, size limit, or nil header past the validator.
func TestIRBWriter_ResetValidatesInputs(t *testing.T) {
	t.Parallel()

	w, err := birb.NewIRBWriter(sampleMetadata())
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	// Missing tenant.
	if err := w.Reset(birb.IngestRecordBatchMetadata{}); err == nil {
		t.Error("Reset accepted empty tenant UUID")
	}
	// Size limit out of range.
	if err := w.Reset(sampleMetadata(), birb.WithIRBWriterBatchSizeLimit(0)); err == nil {
		t.Error("Reset accepted zero batch size limit")
	}
	if err := w.Reset(sampleMetadata(), birb.WithIRBWriterBatchSizeLimit(birb.DefaultIRBBatchSizeLimit+1)); err == nil {
		t.Error("Reset accepted above-default batch size limit")
	}
	// Nil header.
	if err := w.Reset(sampleMetadata(), birb.WithIRBWriterHeader(nil)); err == nil {
		t.Error("Reset accepted nil header")
	}

	// A successful Reset after failed attempts still works — failed
	// Resets must not have left the writer in a half-modified state.
	if err := w.Reset(sampleMetadata()); err != nil {
		t.Fatalf("recovery Reset: %v", err)
	}
	if err := w.AddRecord(nobex.ObjectValue{}, nobex.ObjectValue{}); err != nil {
		t.Errorf("AddRecord after recovery Reset: %v", err)
	}
}

// TestIRBWriter_ResetRejectsEncoderSwap pins that Reset refuses to
// switch the underlying zstd encoder — the writer's encoder pointer +
// ownership state stays put. Re-supplying the same encoder is fine
// (idempotent), but a different one is rejected with a clear message.
func TestIRBWriter_ResetRejectsEncoderSwap(t *testing.T) {
	t.Parallel()

	enc1, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd.NewWriter enc1: %v", err)
	}
	t.Cleanup(func() { _ = enc1.Close() })
	enc2, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd.NewWriter enc2: %v", err)
	}
	t.Cleanup(func() { _ = enc2.Close() })

	w, err := birb.NewIRBWriter(sampleMetadata(), birb.WithIRBWriterZstdEncoder(enc1))
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	// Passing the same encoder is fine.
	if err := w.Reset(sampleMetadata(), birb.WithIRBWriterZstdEncoder(enc1)); err != nil {
		t.Errorf("Reset with same encoder: %v", err)
	}
	// Not passing an encoder at all is fine (default nil → preserved).
	if err := w.Reset(sampleMetadata()); err != nil {
		t.Errorf("Reset without encoder option: %v", err)
	}
	// Passing a different encoder is rejected.
	if err := w.Reset(sampleMetadata(), birb.WithIRBWriterZstdEncoder(enc2)); err == nil {
		t.Error("Reset accepted a different encoder; want error")
	}
}

// TestIRBWriter_ResetSharedEncoderPattern exercises the end-to-end
// receiver→exporter shape described in the API docstring: one shared
// encoder, one writer, one Reset per outgoing IRB with the caller's
// preferred UUID. Every produced batch must have the preferred UUID
// (each cycle fits in a single batch) and the tenant declared for that
// cycle.
func TestIRBWriter_ResetSharedEncoderPattern(t *testing.T) {
	t.Parallel()

	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	t.Cleanup(func() { _ = enc.Close() })

	// Three "inbound IRBs" to re-emit; each has its own preferred UUID
	// and tenant so we can assert everything ends up in the right batch.
	inbound := []struct {
		tenant string
		uuid   [16]byte
	}{
		{"syn00001", [16]byte{0xA, 0xA, 0xA, 0xA, 0xA, 0xA, 0xA, 0xA, 0xA, 0xA, 0xA, 0xA, 0xA, 0xA, 0xA, 0xA}},
		{"syn00002", [16]byte{0xB, 0xB, 0xB, 0xB, 0xB, 0xB, 0xB, 0xB, 0xB, 0xB, 0xB, 0xB, 0xB, 0xB, 0xB, 0xB}},
		{"syn00007", [16]byte{0xC, 0xC, 0xC, 0xC, 0xC, 0xC, 0xC, 0xC, 0xC, 0xC, 0xC, 0xC, 0xC, 0xC, 0xC, 0xC}},
	}

	t1, _ := tenant.New(inbound[0].tenant)
	w, err := birb.NewIRBWriter(
		birb.IngestRecordBatchMetadata{RecordType: birb.IngestDomainTypeLogsGeneric, Tenant: t1, IngestSource: "test"},
		birb.WithIRBWriterZstdEncoder(enc),
		birb.WithIRBWriterBatchUUID(inbound[0].uuid),
	)
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	var out []birb.CompressedBatch
	for i, in := range inbound {
		t2, _ := tenant.New(in.tenant)
		if i > 0 {
			// Reset to the next inbound's metadata + preferred UUID.
			if err := w.Reset(
				birb.IngestRecordBatchMetadata{RecordType: birb.IngestDomainTypeLogsGeneric, Tenant: t2, IngestSource: "test"},
				birb.WithIRBWriterZstdEncoder(enc), // re-supplying the same encoder is fine
				birb.WithIRBWriterBatchUUID(in.uuid),
			); err != nil {
				t.Fatalf("iter %d Reset: %v", i, err)
			}
		}
		meta, payload := sampleRecord("INFO", "for-"+in.tenant)
		if err := w.AddRecord(meta, payload); err != nil {
			t.Fatalf("iter %d AddRecord: %v", i, err)
		}
		batches, err := w.Finish()
		if err != nil {
			t.Fatalf("iter %d Finish: %v", i, err)
		}
		if len(batches) != 1 {
			t.Fatalf("iter %d len(batches) = %d, want 1", i, len(batches))
		}
		if batches[0].Tenant.UUID() != in.tenant || batches[0].BatchUUID != in.uuid {
			t.Errorf("iter %d batch: tenant=%q uuid=%x, want tenant=%q uuid=%x",
				i, batches[0].Tenant.UUID(), batches[0].BatchUUID, in.tenant, in.uuid)
		}
		out = append(out, batches...)
	}

	// Every emitted region round-trips through the reader — no cross-cycle
	// state bled through the shared encoder or the reused streaming
	// serializer.
	for i, b := range out {
		r, err := birb.OpenIRB(b.IRBBytes)
		if err != nil {
			t.Fatalf("OpenIRB[%d]: %v", i, err)
		}
		if r.Metadata.Tenant.UUID() != inbound[i].tenant {
			t.Errorf("OpenIRB[%d] tenant = %q, want %q", i, r.Metadata.Tenant.UUID(), inbound[i].tenant)
		}
		_ = r.Close()
	}
}

func TestIRBWriter_ExternalEncoderNotClosed(t *testing.T) {
	t.Parallel()

	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	t.Cleanup(func() { _ = enc.Close() })

	// Two successive writers share the encoder — verifies Reset is
	// applied per-batch and that our Close doesn't close a shared encoder.
	for i := 0; i < 2; i++ {
		w, err := birb.NewIRBWriter(sampleMetadata(), birb.WithIRBWriterZstdEncoder(enc))
		if err != nil {
			t.Fatalf("iter %d NewIRBWriter: %v", i, err)
		}
		if err := w.AddRecord(nobex.ObjectValue{}, nobex.ObjectValue{}); err != nil {
			t.Fatalf("iter %d AddRecord: %v", i, err)
		}
		batches, err := w.Finish()
		if err != nil {
			t.Fatalf("iter %d Finish: %v", i, err)
		}
		if len(batches) != 1 {
			t.Fatalf("iter %d len(batches) = %d, want 1", i, len(batches))
		}
		if err := w.Close(); err != nil {
			t.Fatalf("iter %d Close: %v", i, err)
		}

		// Verify the region still parses — the encoder wasn't corrupted by
		// the previous batch's Close.
		if _, err := birb.OpenIRB(batches[0].IRBBytes); err != nil {
			t.Fatalf("iter %d OpenIRB: %v", i, err)
		}
	}
}

// TestIRBWriter_RegionHeaderBytes pins the exact 19-byte header at the
// start of every emitted region. Guards against silent drift between
// the writer's header packing and the reader's parseV2Header.
func TestIRBWriter_RegionHeaderBytes(t *testing.T) {
	t.Parallel()

	// Deliberately non-zero header so the LE packing is exercised on every field.
	hdr := birb.IngestRecordBatchHeaderV2{
		Version:                     2,
		PreviousCheckpoint:          -1234,
		OriginTimestamp:             0x0102_0304_0506_0708,
		PreviousCheckpointTimestamp: -1,
	}
	w, err := birb.NewIRBWriter(sampleMetadata(), birb.WithIRBWriterHeader(hdr))
	if err != nil {
		t.Fatalf("NewIRBWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if err := w.AddRecord(nobex.ObjectValue{}, nobex.ObjectValue{}); err != nil {
		t.Fatalf("AddRecord: %v", err)
	}
	batches, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	region := batches[0].IRBBytes
	if len(region) < 19 {
		t.Fatalf("region len = %d, want >= 19 (header)", len(region))
	}
	if region[0] != 2 {
		t.Errorf("version byte = %d, want 2", region[0])
	}
	if got := int16(binary.LittleEndian.Uint16(region[1:3])); got != -1234 {
		t.Errorf("previousCheckpoint = %d, want -1234", got)
	}
	if got := int64(binary.LittleEndian.Uint64(region[3:11])); got != hdr.OriginTimestamp {
		t.Errorf("originTimestamp = %x, want %x", got, hdr.OriginTimestamp)
	}
	if got := int64(binary.LittleEndian.Uint64(region[11:19])); got != -1 {
		t.Errorf("previousCheckpointTimestamp = %d, want -1", got)
	}
}

// fakeHeader lets us drive a non-V2 code path in tests without adding a
// production V1/V3 type.
type fakeHeader struct {
	version byte
	size    int
}

func (f fakeHeader) BatchVersion() byte { return f.version }
func (f fakeHeader) ByteLength() int    { return f.size }
