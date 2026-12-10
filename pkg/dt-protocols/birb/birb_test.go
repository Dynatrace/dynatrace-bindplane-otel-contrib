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
	"errors"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
)

// Synthetic unit tests for the bulk reader (birb_reader.go).
// TOC-layer unit tests live in toc_test.go.

// buildBulk assembles a synthetic BIRB blob: a v7 TOC over entries
// followed by the given payload section (the concatenated IRB regions).
func buildBulk(payload []byte, entries ...v7Entry) []byte {
	return append(encodeV7TOC(0, 0, entries...), payload...)
}

func TestReadBulk_TruncatedInputs(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		input   []byte
		wantErr error
	}{
		{"empty", nil, birb.ErrMalformedTOC},
		{"version-only", []byte{birb.BulkVersion7}, birb.ErrMalformedTOC},
		{"header-minus-one", make([]byte, 20), birb.ErrMalformedTOC},
		{"unsupported-v5", append([]byte{5}, make([]byte, 40)...), birb.ErrUnsupportedBulkVersion},
		{"unsupported-v8", append([]byte{8}, make([]byte, 40)...), birb.ErrUnsupportedBulkVersion},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// make([]byte, 20) starts with version 0 → unsupported, so
			// stamp a supported version for the truncation-focused cases.
			if tc.name == "header-minus-one" {
				tc.input[0] = birb.BulkVersion7
			}
			if _, err := birb.ReadBulk(tc.input); !errors.Is(err, tc.wantErr) {
				t.Fatalf("ReadBulk err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

// TestReadBulk_SplitsPayloadAndSlicesRegions builds a two-batch bulk and
// checks that ReadBulk exposes each entry's region as the correct
// sub-slice of the payload section (aliasing the input, not copying).
func TestReadBulk_SplitsPayloadAndSlicesRegions(t *testing.T) {
	t.Parallel()
	regionA := []byte("AAAAAAAA")     // 8 bytes
	regionB := []byte("BBBBBBBBBBBB") // 12 bytes
	payload := append(append([]byte{}, regionA...), regionB...)

	data := buildBulk(
		payload,
		v7Entry{compressedOffset: 0, compressedLength: int32(len(regionA))},
		v7Entry{compressedOffset: int32(len(regionA)), compressedLength: int32(len(regionB))},
	)

	bulk, err := birb.ReadBulk(data)
	if err != nil {
		t.Fatalf("ReadBulk: %v", err)
	}
	if len(bulk.TOC.Entries) != 2 {
		t.Fatalf("Entries = %d, want 2", len(bulk.TOC.Entries))
	}

	gotA, err := bulk.IRBRegion(bulk.TOC.Entries[0])
	if err != nil {
		t.Fatalf("IRBRegion(0): %v", err)
	}
	if string(gotA) != string(regionA) {
		t.Errorf("region 0 = %q, want %q", gotA, regionA)
	}
	gotB, err := bulk.IRBRegion(bulk.TOC.Entries[1])
	if err != nil {
		t.Fatalf("IRBRegion(1): %v", err)
	}
	if string(gotB) != string(regionB) {
		t.Errorf("region 1 = %q, want %q", gotB, regionB)
	}

	// The region must alias the input rather than copy it: the payload
	// section begins right after the TOC (EncodedSize).
	if &gotA[0] != &data[bulk.TOC.EncodedSize()] {
		t.Error("region 0 does not alias the input payload section")
	}
}

func TestBulkIRBRegion_Bounds(t *testing.T) {
	t.Parallel()
	const payloadLen = 100
	cases := []struct {
		name    string
		offset  int32
		length  int32
		wantErr error // nil = success
		wantLen int
	}{
		{"full", 0, payloadLen, nil, payloadLen},
		{"middle", 10, 20, nil, 20},
		{"ends-exactly-at-payload", 90, 10, nil, 10},
		{"empty-at-end", payloadLen, 0, nil, 0},
		{"past-end", 90, 20, birb.ErrBatchRegionOutOfBounds, 0},
		{"offset-past-end", payloadLen + 1, 0, birb.ErrBatchRegionOutOfBounds, 0},
		{"negative-offset", -1, 5, birb.ErrBatchRegionOutOfBounds, 0},
		{"negative-length", 0, -1, birb.ErrBatchRegionOutOfBounds, 0},
		{"exceeds-cap", 0, birb.MaxCompressedBatchBytes + 1, birb.ErrBatchTooLarge, 0},
		// length == cap passes the cap check (it is a `>` comparison),
		// then fails bounds against the small payload.
		{"at-cap-then-out-of-bounds", 0, birb.MaxCompressedBatchBytes, birb.ErrBatchRegionOutOfBounds, 0},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data := buildBulk(make([]byte, payloadLen),
				v7Entry{compressedOffset: tc.offset, compressedLength: tc.length})
			bulk, err := birb.ReadBulk(data)
			if err != nil {
				t.Fatalf("ReadBulk: %v", err)
			}
			region, err := bulk.IRBRegion(bulk.TOC.Entries[0])
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("IRBRegion err = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("IRBRegion err = %v, want nil", err)
			}
			if len(region) != tc.wantLen {
				t.Errorf("region length = %d, want %d", len(region), tc.wantLen)
			}
		})
	}
}

// TestBulkOpenIRB_PropagatesRegionError checks that OpenIRB surfaces the
// region-slicing error unchanged (rather than an OpenIRB/zstd error)
// when the entry points outside the payload.
func TestBulkOpenIRB_PropagatesRegionError(t *testing.T) {
	t.Parallel()
	data := buildBulk(make([]byte, 32),
		v7Entry{compressedOffset: 100, compressedLength: 10}) // past the 32-byte payload
	bulk, err := birb.ReadBulk(data)
	if err != nil {
		t.Fatalf("ReadBulk: %v", err)
	}
	if _, err := bulk.OpenIRBEntry(bulk.TOC.Entries[0]); !errors.Is(err, birb.ErrBatchRegionOutOfBounds) {
		t.Fatalf("OpenIRB err = %v, want ErrBatchRegionOutOfBounds", err)
	}
}

// TestBulkOpenIRB_SyntheticRoundTrip drives the full bulk→IRB bridge on
// a hand-built bulk (no fixture): one entry whose region is a real
// zstd-compressed IRB with one record. It checks metadata decoding,
// BatchUUID propagation from the TOC entry, and record iteration.
func TestBulkOpenIRB_RoundTrip(t *testing.T) {
	t.Parallel()
	const tenant = "syn00002"
	meta := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
		mustField(t, s, "idt")
		mustWrite(t, s.WriteInt(int32(birb.IngestDomainTypeLogsGeneric)))
		mustField(t, s, "tenant")
		mustWrite(t, s.WriteString(tenant))
	})
	recMeta := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
		mustField(t, s, "k")
		mustWrite(t, s.WriteString("r0"))
	})
	recPayload := encodeObject(t, func(s *nobex.NxStreamingSerializer) {
		mustField(t, s, "content")
		mustWrite(t, s.WriteString("hello"))
	})
	region := buildIRBRegion(t, birb.IngestRecordBatchHeaderV2{}, meta, recMeta, recPayload)

	const batchMSB, batchLSB = 0x1112131415161718, 0x191a1b1c1d1e1f20
	data := buildBulk(region, v7Entry{
		idt:              int32(birb.IngestDomainTypeLogsGeneric),
		compressedOffset: 0,
		compressedLength: int32(len(region)),
		batchMSB:         batchMSB,
		batchLSB:         batchLSB,
		numberOfRecords:  1,
	})

	bulk, err := birb.ReadBulk(data)
	if err != nil {
		t.Fatalf("ReadBulk: %v", err)
	}
	entry := bulk.TOC.Entries[0]
	r, err := bulk.OpenIRBEntry(entry)
	if err != nil {
		t.Fatalf("OpenIRB: %v", err)
	}
	defer func() { _ = r.Close() }()

	if r.Metadata.Tenant.UUID() != tenant {
		t.Errorf("TenantUUID = %q, want %q", r.Metadata.Tenant.UUID(), tenant)
	}
	if entry.BatchUUID != r.Metadata.BatchUUID {
		t.Errorf("Metadata.BatchUUID = %x, want %x", r.Metadata.BatchUUID, [16]byte(entry.BatchUUID))
	}

	records := 0
	for r.HasNext() {
		if _, err := r.Next(); err != nil {
			t.Fatalf("record %d metadata: %v", records, err)
		}
		if _, err := r.Next(); err != nil {
			t.Fatalf("record %d payload: %v", records, err)
		}
		records++
	}
	if records != entry.NumberOfRecords {
		t.Errorf("iterated %d records, TOC declares %d", records, entry.NumberOfRecords)
	}
}
