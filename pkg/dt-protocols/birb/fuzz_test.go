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

// Fuzz tests for the BIRB read path. Their only invariant: never panic,
// never hang, never OOM on adversarial input. Correctness is verified in
// the unit tests; these only assert robustness.
//
// Run with: go test -fuzz=FuzzReadBulk -fuzztime=30s -run=^$ ./birb/

import (
	"io"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
)

// FuzzReadBulk feeds arbitrary bytes (seeded with hand-built valid bulks)
// through the full read path. It must never panic, and any region a
// successful parse hands back must be an in-bounds sub-slice.
func FuzzReadBulk(f *testing.F) {
	tSeed := &testing.T{}
	b := buildCompressedBatch(tSeed, "syn00001", [16]byte{1}, "hello")
	if r, err := birb.WriteBulk([]birb.CompressedBatch{b}); err == nil {
		if data, err := io.ReadAll(r); err == nil {
			f.Add(data)
		}
	}
	if r, err := birb.WriteBulk([]birb.CompressedBatch{b}, birb.WriteWithChecksum(birb.ChecksumSHA1)); err == nil {
		if data, err := io.ReadAll(r); err == nil {
			f.Add(data)
		}
	}
	f.Add([]byte{0x07, 0x00, 0x00, 0x00}) // short, malformed header

	f.Fuzz(func(t *testing.T, data []byte) {
		bulk, err := birb.ReadBulk(data)
		if err != nil {
			return
		}
		for _, e := range bulk.TOC.Entries {
			region, rErr := bulk.IRBRegion(e)
			if rErr != nil {
				continue
			}
			if len(region) != e.CompressedLength {
				t.Fatalf("region length %d != declared %d", len(region), e.CompressedLength)
			}
		}
		// OpenIRB may fail on non-zstd/garbage input; it must not panic.
		for _, e := range bulk.TOC.Entries {
			if r, oErr := bulk.OpenIRBEntry(e); oErr == nil {
				_ = r.Close()
			}
		}
	})
}

// FuzzVerifyChecksum asserts checksum verification never panics on
// adversarial input, across all checksum types and blob lengths.
func FuzzVerifyChecksum(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte("123456789"))
	f.Add(make([]byte, 20))
	f.Add(make([]byte, 8))

	types := []birb.ChecksumType{birb.ChecksumNone, birb.ChecksumSHA1, birb.ChecksumCRC32C}
	f.Fuzz(func(_ *testing.T, data []byte) {
		for _, ct := range types {
			_ = birb.VerifyChecksum(data, ct)
			// ReadBulk with checksum verification must also stay robust.
			if r, err := birb.ReadBulk(data, birb.WithChecksum(ct)); err == nil {
				_ = r
			}
		}
	})
}
