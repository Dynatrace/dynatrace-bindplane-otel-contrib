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
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/klauspost/compress/zstd"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// encodeObject serializes one top-level NobeX object using the streaming serializer.
func encodeObject(t *testing.T, build func(*nobex.NxStreamingSerializer)) []byte {
	t.Helper()
	s := nobex.NewNxStreamingSerializer()
	if err := s.StartObject(); err != nil {
		t.Fatalf("StartObject: %v", err)
	}
	build(s)
	if err := s.EndContainer(); err != nil {
		t.Fatalf("EndContainer: %v", err)
	}
	return s.Bytes()
}

// buildIRBRegion assembles a synthetic V2 IRB region: 19-byte header
// (caller supplies it) followed by the zstd-compressed concatenation of
// the supplied NobeX objects.
func buildIRBRegion(t *testing.T, header birb.IngestRecordBatchHeaderV2, objects ...[]byte) []byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	defer func() { _ = enc.Close() }()
	payload := slices.Concat(objects...)
	compressed := enc.EncodeAll(payload, nil)

	cp := header.PreviousCheckpoint
	out := make([]byte, 0, 19+len(compressed))
	out = append(out, 0x02) // batch version
	out = binary.LittleEndian.AppendUint16(out, uint16(cp))
	out = binary.LittleEndian.AppendUint64(out, uint64(header.OriginTimestamp))
	out = binary.LittleEndian.AppendUint64(out, uint64(header.PreviousCheckpointTimestamp))
	out = append(out, compressed...)
	return out
}

func TestOpenIRB_RejectsNonV2Header(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		input   []byte
		wantErr error
	}{
		{"empty", []byte{}, nil},
		{"v0", []byte{0x00}, birb.ErrUnsupportedBatchVersion},
		{"v1", []byte{0x01}, birb.ErrUnsupportedBatchVersion},
		{"v3-unknown", []byte{0x03}, birb.ErrUnsupportedBatchVersion},
		{"v2-truncated", []byte{0x02, 0xff}, nil}, // version OK, too short
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := birb.OpenIRB(tc.input)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestOpenIRB_SyntheticBatch(t *testing.T) {
	t.Parallel()

	const tenant = "syn00003"
	const src = "test_src"
	idt := birb.IngestDomainTypeLogsGeneric

	// Metadata object: {idt, tenant, src, bp:{prop1:"hello", prop2:42}}
	meta := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
		mustField(t, s, "idt")
		mustWrite(t, s.WriteInt(int32(idt)))
		mustField(t, s, "tenant")
		mustWrite(t, s.WriteString(tenant))
		mustField(t, s, "src")
		mustWrite(t, s.WriteString(src))
		mustField(t, s, "bp")
		mustWrite(t, s.StartObject())
		mustField(t, s, "prop1")
		mustWrite(t, s.WriteString("hello"))
		mustField(t, s, "prop2")
		mustWrite(t, s.WriteInt(42))
		mustWrite(t, s.EndContainer())
	})

	// Record 0: metadata {k:"r0meta"}, payload {content:"log0"}
	rec0Meta := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
		mustField(t, s, "k")
		mustWrite(t, s.WriteString("r0meta"))
	})
	rec0Payload := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
		mustField(t, s, "content")
		mustWrite(t, s.WriteString("log0"))
	})

	// Record 1: metadata {k:"r1meta"}, payload {content:"log1"}
	rec1Meta := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
		mustField(t, s, "k")
		mustWrite(t, s.WriteString("r1meta"))
	})
	rec1Payload := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
		mustField(t, s, "content")
		mustWrite(t, s.WriteString("log1"))
	})

	header := birb.IngestRecordBatchHeaderV2{
		PreviousCheckpoint:          birb.UnsetCheckpoint,
		OriginTimestamp:             birb.UnsetTimestamp,
		PreviousCheckpointTimestamp: birb.UnsetTimestamp,
	}
	region := buildIRBRegion(t, header, meta, rec0Meta, rec0Payload, rec1Meta, rec1Payload)

	r, err := birb.OpenIRB(region)
	if err != nil {
		t.Fatalf("OpenIRB: %v", err)
	}

	// r.Header is a BatchHeader interface — use HeaderV2() to access V2 fields.
	h := r.HeaderV2()
	if h.PreviousCheckpoint != birb.UnsetCheckpoint {
		t.Errorf("PreviousCheckpoint = %d, want %d", h.PreviousCheckpoint, birb.UnsetCheckpoint)
	}
	if h.OriginTimestamp != birb.UnsetTimestamp {
		t.Errorf("OriginTimestamp = %d, want %d", h.OriginTimestamp, birb.UnsetTimestamp)
	}
	if r.Metadata.Tenant.UUID() != tenant {
		t.Errorf("TenantUUID = %q, want %q", r.Metadata.Tenant.UUID(), tenant)
	}
	if r.Metadata.IngestSource != src {
		t.Errorf("IngestSource = %q, want %q", r.Metadata.IngestSource, src)
	}
	if r.Metadata.RecordType != idt {
		t.Errorf("RecordType = %d (%v), want %d", r.Metadata.RecordType, r.Metadata.RecordType, idt)
	}
	if p := r.Metadata.BatchProperties["prop1"]; p.Kind != birb.BatchPropertyKindString || p.Str != "hello" {
		t.Errorf("BatchProperties[prop1] = %+v, want string %q", p, "hello")
	}
	if p := r.Metadata.BatchProperties["prop2"]; p.Kind != birb.BatchPropertyKindInt || p.Int != 42 {
		t.Errorf("BatchProperties[prop2] = %+v, want int 42", p)
	}

	// Iterate records — each = metadata then payload.
	wantMeta := []string{"r0meta", "r1meta"}
	wantContent := []string{"log0", "log1"}
	for i := 0; i < 2; i++ {
		mref, err := r.Next()
		if err != nil {
			t.Fatalf("record %d metadata Next: %v", i, err)
		}
		gotMeta := readField(t, mref, "k")
		if gotMeta != wantMeta[i] {
			t.Errorf("record %d metadata k = %q, want %q", i, gotMeta, wantMeta[i])
		}
		pref, err := r.Next()
		if err != nil {
			t.Fatalf("record %d payload Next: %v", i, err)
		}
		gotContent := readField(t, pref, "content")
		if gotContent != wantContent[i] {
			t.Errorf("record %d payload content = %q, want %q", i, gotContent, wantContent[i])
		}
	}

	// After all records consumed, the next Next() must surface EOF.
	if _, err := r.Next(); !errors.Is(err, io.EOF) {
		t.Errorf("trailing Next: err = %v, want io.EOF", err)
	}
}

// TestOpenIRB_UnknownBatchPropertyLogged verifies that a batch property
// whose value type is neither string nor int is dropped from the parsed
// metadata and reported via the [birb.WithLogger] logger.
func TestOpenIRB_UnknownBatchPropertyLogged(t *testing.T) {
	t.Parallel()
	meta := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
		mustField(t, s, "idt")
		mustWrite(t, s.WriteInt(int32(birb.IngestDomainTypeLogsGeneric)))
		mustField(t, s, "tenant")
		mustWrite(t, s.WriteString("syn00003"))
		mustField(t, s, "bp")
		mustWrite(t, s.StartObject())
		mustField(t, s, "goodStr")
		mustWrite(t, s.WriteString("ok"))
		mustField(t, s, "goodInt")
		mustWrite(t, s.WriteInt(7))
		mustField(t, s, "badLong")
		mustWrite(t, s.WriteLong(123)) // long is not a supported batch-property type
		mustWrite(t, s.EndContainer())
	})
	region := buildIRBRegion(t, birb.IngestRecordBatchHeaderV2{}, meta)

	core, logs := observer.New(zapcore.WarnLevel)
	r, err := birb.OpenIRB(region, birb.WithLogger(zap.New(core)))
	if err != nil {
		t.Fatalf("OpenIRB: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Supported properties survive; the unsupported one is dropped.
	if p, ok := r.Metadata.BatchProperties["goodStr"]; !ok || p.Kind != birb.BatchPropertyKindString || p.Str != "ok" {
		t.Errorf("goodStr = %+v (ok=%v), want string \"ok\"", p, ok)
	}
	if p, ok := r.Metadata.BatchProperties["goodInt"]; !ok || p.Kind != birb.BatchPropertyKindInt || p.Int != 7 {
		t.Errorf("goodInt = %+v (ok=%v), want int 7", p, ok)
	}
	if _, ok := r.Metadata.BatchProperties["badLong"]; ok {
		t.Errorf("badLong should have been dropped, got %+v", r.Metadata.BatchProperties["badLong"])
	}

	// Exactly one warning, naming the offending key.
	warned := logs.FilterMessageSnippet("unsupported value type").All()
	if len(warned) != 1 {
		t.Fatalf("got %d matching warn logs, want 1 (all: %v)", len(warned), logs.All())
	}
	if got := warned[0].ContextMap()["key"]; got != "badLong" {
		t.Errorf("warn log key = %v, want \"badLong\"", got)
	}
}

func TestOpenIRB_ReusableDecoder(t *testing.T) {
	t.Parallel()
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderMaxMemory(8<<20),
	)
	if err != nil {
		t.Fatalf("zstd.NewReader: %v", err)
	}
	defer dec.Close()

	idt := birb.IngestDomainTypeLogsGeneric
	tenants := []string{"syn00001", "syn00002", "syn00007"}
	for i, tenant := range tenants {
		meta := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
			mustField(t, s, "idt")
			mustWrite(t, s.WriteInt(int32(idt)))
			mustField(t, s, "tenant")
			mustWrite(t, s.WriteString(tenant))
		})
		recMeta := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
			mustField(t, s, "k")
			mustWrite(t, s.WriteString("m"))
		})
		recPayload := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
			mustField(t, s, "v")
			mustWrite(t, s.WriteInt(int32(i)))
		})
		region := buildIRBRegion(t, birb.IngestRecordBatchHeaderV2{}, meta, recMeta, recPayload)

		r, err := birb.OpenIRB(region, birb.WithZstdDecoder(dec))
		if err != nil {
			t.Fatalf("iter %d OpenIRB: %v", i, err)
		}
		if r.Metadata.Tenant.UUID() != tenant {
			t.Errorf("iter %d tenant = %q, want %q", i, r.Metadata.Tenant.UUID(), tenant)
		}
		// Consume the one record (meta + payload) so we hit EOF cleanly.
		if _, err := r.Next(); err != nil {
			t.Fatalf("iter %d record meta: %v", i, err)
		}
		pref, err := r.Next()
		if err != nil {
			t.Fatalf("iter %d record payload: %v", i, err)
		}
		if pref.Type() != nobex.TypeObject {
			t.Errorf("iter %d payload type = %v", i, pref.Type())
		}
	}
}

// TestOpenIRB_LargePayloadStreams builds an IRB whose decompressed
// payload is much larger than the default streaming window
// (64 KiB) and verifies that streaming consumption works correctly.
// This exercises window growth, sliding, and pin advancement across
// many records.
func TestOpenIRB_LargePayloadStreams(t *testing.T) {
	t.Parallel()
	const numRecords = 200
	const payloadStringSize = 1024 // ~1 KB per record payload

	idt := birb.IngestDomainTypeLogsGeneric
	objects := [][]byte{
		encodeObject(t, func(s *nobex.NxStreamingSerializer) {
			mustField(t, s, "idt")
			mustWrite(t, s.WriteInt(int32(idt)))
			mustField(t, s, "tenant")
			mustWrite(t, s.WriteString("syn00003"))
		}),
	}
	bigStr := strings.Repeat("x", payloadStringSize)
	for i := 0; i < numRecords; i++ {
		idx := i
		objects = append(objects,
			encodeObject(t, func(s *nobex.NxStreamingSerializer) {
				mustField(t, s, "seq")
				mustWrite(t, s.WriteInt(int32(idx)))
			}),
			encodeObject(t, func(s *nobex.NxStreamingSerializer) {
				mustField(t, s, "content")
				mustWrite(t, s.WriteString(bigStr))
			}),
		)
	}
	region := buildIRBRegion(t, birb.IngestRecordBatchHeaderV2{}, objects...)
	// Approx uncompressed size: 200 records x ~1 KB = ~200 KB.
	// Far larger than the windowed source's default capacity.
	t.Logf("compressed IRB region size: %d bytes", len(region))

	r, err := birb.OpenIRB(region)
	if err != nil {
		t.Fatalf("OpenIRB: %v", err)
	}
	defer func() { _ = r.Close() }()

	seen := 0
	for {
		mref, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("record %d metadata Next: %v", seen, err)
		}
		// Pluck the seq number out of the metadata.
		gotSeq := readSeq(t, mref)
		if gotSeq != int32(seen) {
			t.Errorf("record %d seq = %d", seen, gotSeq)
		}
		pref, err := r.Next()
		if err != nil {
			t.Fatalf("record %d payload Next: %v", seen, err)
		}
		gotContent := readField(t, pref, "content")
		if len(gotContent) != payloadStringSize {
			t.Errorf("record %d content len = %d, want %d", seen, len(gotContent), payloadStringSize)
		}
		seen++
	}
	if seen != numRecords {
		t.Errorf("read %d records, want %d", seen, numRecords)
	}
}

// TestOpenIRB_MaxSizeField exercises a synthetic IRB containing one
// record whose payload holds a single string field at the receiver's
// per-record max (16 MiB). Confirms:
//
//   - The zstd streaming decoder + windowed source correctly deliver a
//     value much larger than the initial 64 KiB window; the buffer
//     grows to hold it in one piece.
//   - The 16 MiB string round-trips byte-for-byte.
//   - The [birb.WithMaxDecompressedBytes] cap admits a legitimate
//     large record when configured with sufficient headroom.
//   - After [birb.IRBReader.Close] the reader releases the reader
//     handle even after a large-value decode.
//
// The repeated-character content compresses to a handful of KiB via
// zstd, so the wire fixture stays small; peak resident memory during
// decode reflects the 16 MiB decompressed record.
func TestOpenIRB_MaxSizeField(t *testing.T) {
	t.Parallel()
	const fieldSize = 16 << 20 // 16 MiB, a large single record
	bigContent := strings.Repeat("a", fieldSize)

	idt := birb.IngestDomainTypeLogsGeneric
	objects := [][]byte{
		encodeObject(t, func(s *nobex.NxStreamingSerializer) {
			mustField(t, s, "idt")
			mustWrite(t, s.WriteInt(int32(idt)))
			mustField(t, s, "tenant")
			mustWrite(t, s.WriteString("syn00003"))
		}),
		encodeObject(t, func(s *nobex.NxStreamingSerializer) {
			mustField(t, s, "seq")
			mustWrite(t, s.WriteInt(0))
		}),
		encodeObject(t, func(s *nobex.NxStreamingSerializer) {
			mustField(t, s, "content")
			mustWrite(t, s.WriteString(bigContent))
		}),
	}
	region := buildIRBRegion(t, birb.IngestRecordBatchHeaderV2{}, objects...)
	t.Logf("compressed IRB region: %d bytes (decompressed content: %d bytes)",
		len(region), fieldSize)

	// A 32 MiB cap leaves headroom for the 16 MiB record plus its
	// metadata.
	r, err := birb.OpenIRB(region, birb.WithMaxDecompressedBytes(32<<20))
	if err != nil {
		t.Fatalf("OpenIRB: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Record metadata.
	mref, err := r.Next()
	if err != nil {
		t.Fatalf("record metadata Next: %v", err)
	}
	if got := readSeq(t, mref); got != 0 {
		t.Errorf("seq = %d, want 0", got)
	}

	// Record payload — the 16 MiB field.
	pref, err := r.Next()
	if err != nil {
		t.Fatalf("record payload Next: %v", err)
	}
	got := readField(t, pref, "content")
	if len(got) != fieldSize {
		t.Fatalf("content length = %d, want %d", len(got), fieldSize)
	}
	// Boundary spot-checks — a length-only test would pass on a truncated
	// or misaligned decode if the window happened to hold the right count.
	if got[0] != 'a' || got[fieldSize/2] != 'a' || got[fieldSize-1] != 'a' {
		t.Error("content bytes not intact at start / middle / end")
	}

	// No further records — clean EOF.
	if _, err := r.Next(); !errors.Is(err, io.EOF) {
		t.Errorf("expected EOF after last record, got %v", err)
	}
}

// readSeq extracts the int32 "seq" field from a record metadata ref.
func readSeq(t *testing.T, obj *nobex.NxRef) int32 {
	t.Helper()
	if obj.Type() != nobex.TypeObject {
		t.Fatalf("readSeq on non-object")
	}
	for it := obj.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		if it.KeyUnsafe() == "seq" {
			return it.Value().Int()
		}
	}
	return -1
}

func TestIngestDomainType_String(t *testing.T) {
	t.Parallel()
	cases := []struct {
		input birb.IngestDomainType
		want  string
	}{
		{birb.IngestDomainTypeLogsGeneric, "logs"},
		{birb.IngestDomainTypeMetricsGeneric, "metrics"},
		{birb.IngestDomainTypeSpansGeneric, "spans"},
		{birb.IngestDomainTypeUnknown, "unknown(0)"},
		{birb.IngestDomainType(42), "unknown(42)"},
	}
	for _, tc := range cases {
		t.Run(tc.want, func(t *testing.T) {
			t.Parallel()
			if got := tc.input.Table(); got != tc.want {
				t.Errorf("String() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestIngestDomainType_Subtype(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		input birb.IngestDomainType
		want  string
	}{
		{"logs", birb.IngestDomainTypeLogsGeneric, "generic"},
		{"metrics", birb.IngestDomainTypeMetricsGeneric, "generic"},
		{"spans", birb.IngestDomainTypeSpansGeneric, "generic"},
		{"unknown-zero", birb.IngestDomainTypeUnknown, "unknown(0)"},
		{"unknown-42", birb.IngestDomainType(42), "unknown(42)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.input.Subtype(); got != tc.want {
				t.Errorf("Subtype() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestOpenIRB_MaxDecompressedBytesCapTrips verifies the compression-bomb
// guard actually fires: a record payload far larger than the configured
// [birb.WithMaxDecompressedBytes] cap must surface the streaming
// byte-cap error from [birb.IRBReader.Next] rather than being decoded.
func TestOpenIRB_MaxDecompressedBytesCapTrips(t *testing.T) {
	t.Parallel()

	idt := birb.IngestDomainTypeLogsGeneric
	meta := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
		mustField(t, s, "idt")
		mustWrite(t, s.WriteInt(int32(idt)))
		mustField(t, s, "tenant")
		mustWrite(t, s.WriteString("syn00003"))
	})
	recMeta := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
		mustField(t, s, "seq")
		mustWrite(t, s.WriteInt(0))
	})
	// A record payload far larger than the cap set below. Repeated
	// characters compress to a handful of bytes, so the wire fixture
	// stays tiny while the decompressed value is 512 KiB — the classic
	// compression-bomb shape.
	bigContent := strings.Repeat("z", 512<<10)
	recPayload := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
		mustField(t, s, "content")
		mustWrite(t, s.WriteString(bigContent))
	})
	region := buildIRBRegion(t, birb.IngestRecordBatchHeaderV2{}, meta, recMeta, recPayload)

	// 64 KiB cap: comfortably admits the small batch metadata (parsed in
	// OpenIRB) and the small record metadata, but the 512 KiB payload
	// must push cumulative decompressed bytes past the cap.
	r, err := birb.OpenIRB(region, birb.WithMaxDecompressedBytes(64<<10))
	if err != nil {
		t.Fatalf("OpenIRB should parse small metadata under the cap: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Record metadata is small — reads fine.
	if _, err := r.Next(); err != nil {
		t.Fatalf("record metadata Next: %v", err)
	}
	// The payload object header reads lazily; pulling the oversized
	// "content" field's bytes during iteration must trip the cap.
	pref, err := r.Next()
	if err != nil {
		t.Fatalf("record payload Next: %v", err)
	}
	var capErr error
	for it := pref.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			capErr = err
			break
		}
	}
	if capErr == nil {
		t.Fatal("expected byte-cap error reading oversized payload field, got nil")
	}
	if !strings.Contains(capErr.Error(), "exceeded byte cap") {
		t.Errorf("error = %v, want it to mention %q", capErr, "exceeded byte cap")
	}
}

// ── helpers ──────────────────────────────────────────────────────────

func mustField(t *testing.T, s *nobex.NxStreamingSerializer, key string) {
	t.Helper()
	if err := s.FieldName(key); err != nil {
		t.Fatalf("FieldName(%q): %v", key, err)
	}
}

func mustWrite(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("write: %v", err)
	}
}

// readField walks obj's fields and returns the (cloned) string value
// of the named field, or "" if absent.
func readField(t *testing.T, obj *nobex.NxRef, key string) string {
	t.Helper()
	if obj.Type() != nobex.TypeObject {
		t.Fatalf("readField on non-object (type=%v)", obj.Type())
	}
	for it := obj.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("readField iter: %v", err)
		}
		if it.KeyUnsafe() == key {
			return it.Value().Str()
		}
	}
	return ""
}
