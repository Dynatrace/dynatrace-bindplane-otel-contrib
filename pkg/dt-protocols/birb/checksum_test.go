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

// Unit tests for BIRB checksum verification (checksum.go).
//
// Correctness of the underlying algorithms is pinned with published
// known-answer vectors (independent of Go's own libraries): the
// canonical CRC-32C check value for "123456789" and the standard
// SHA-1("abc") digest. Round-trip and ReadBulk integration then exercise
// the framing (content followed by a big-endian checksum).

import (
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"slices"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
)

// appendChecksum returns content with a checksum of type ct appended
func appendChecksum(content []byte, ct birb.ChecksumType) []byte {
	switch ct {
	case birb.ChecksumSHA1:
		s := sha1.Sum(content)
		return slices.Concat(content, s[:])
	case birb.ChecksumCRC32C:
		v := crc32.Checksum(content, crc32.MakeTable(crc32.Castagnoli))
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(v))
		return slices.Concat(content, b[:])
	default:
		return content
	}
}

func TestChecksumType_IdentifierAndLength(t *testing.T) {
	t.Parallel()
	cases := []struct {
		ct         birb.ChecksumType
		identifier string
		length     int
	}{
		{birb.ChecksumNone, "none", 0},
		{birb.ChecksumSHA1, "sha1", 20},
		{birb.ChecksumCRC32C, "crc32c", 8},
	}
	for _, tc := range cases {
		if got := tc.ct.Identifier(); got != tc.identifier {
			t.Errorf("Identifier() = %q, want %q", got, tc.identifier)
		}
		if got := tc.ct.String(); got != tc.identifier {
			t.Errorf("String() = %q, want %q", got, tc.identifier)
		}
		if got := tc.ct.Length(); got != tc.length {
			t.Errorf("Length() = %d, want %d", got, tc.length)
		}
	}
}

func TestPickChecksumType(t *testing.T) {
	t.Parallel()
	cases := []struct {
		identifier string
		want       birb.ChecksumType
	}{
		{"none", birb.ChecksumNone},
		{"sha1", birb.ChecksumSHA1},
		{"crc32c", birb.ChecksumCRC32C},
		{"", birb.ChecksumNone},
		{"unknown", birb.ChecksumNone},
		{"SHA1", birb.ChecksumNone}, // identifiers are case-sensitive
	}
	for _, tc := range cases {
		if got := birb.PickChecksumType(tc.identifier); got != tc.want {
			t.Errorf("PickChecksumType(%q) = %v, want %v", tc.identifier, got, tc.want)
		}
	}
}

// TestVerifyChecksum_KnownAnswers pins the algorithms to published test
// vectors, independent of Go's own hashing on the content side.
func TestVerifyChecksum_KnownAnswers(t *testing.T) {
	t.Parallel()

	// CRC-32C of "123456789" is the canonical Castagnoli check value.
	crcContent := []byte("123456789")
	var crc [8]byte
	binary.BigEndian.PutUint64(crc[:], 0xE3069283)
	crcBlob := slices.Concat(crcContent, crc[:])
	if err := birb.VerifyChecksum(crcBlob, birb.ChecksumCRC32C); err != nil {
		t.Errorf("CRC-32C known-answer: %v", err)
	}

	// SHA-1 of "abc" is a published NIST test vector.
	sha1Digest, err := hex.DecodeString("a9993e364706816aba3e25717850c26c9cd0d89d")
	if err != nil {
		t.Fatalf("decode digest: %v", err)
	}
	shaBlob := slices.Concat([]byte("abc"), sha1Digest)
	if err := birb.VerifyChecksum(shaBlob, birb.ChecksumSHA1); err != nil {
		t.Errorf("SHA-1 known-answer: %v", err)
	}
}

func TestVerifyChecksum_None(t *testing.T) {
	t.Parallel()
	// ChecksumNone never inspects the data, even garbage or nil.
	for _, data := range [][]byte{nil, {}, []byte("anything at all")} {
		if err := birb.VerifyChecksum(data, birb.ChecksumNone); err != nil {
			t.Errorf("VerifyChecksum(None) = %v, want nil", err)
		}
	}
}

func TestVerifyChecksum_RoundTripAndCorruption(t *testing.T) {
	t.Parallel()
	for _, ct := range []birb.ChecksumType{birb.ChecksumSHA1, birb.ChecksumCRC32C} {
		ct := ct
		t.Run(ct.String(), func(t *testing.T) {
			t.Parallel()
			content := []byte("the quick brown fox jumps over the lazy dog")
			blob := appendChecksum(content, ct)

			if err := birb.VerifyChecksum(blob, ct); err != nil {
				t.Fatalf("round-trip: %v", err)
			}

			// Corrupt a content byte → mismatch.
			corruptContent := slices.Clone(blob)
			corruptContent[0] ^= 0xFF
			if err := birb.VerifyChecksum(corruptContent, ct); !errors.Is(err, birb.ErrChecksumMismatch) {
				t.Errorf("corrupt content: err = %v, want ErrChecksumMismatch", err)
			}

			// Corrupt a checksum byte → mismatch.
			corruptSum := slices.Clone(blob)
			corruptSum[len(corruptSum)-1] ^= 0xFF
			if err := birb.VerifyChecksum(corruptSum, ct); !errors.Is(err, birb.ErrChecksumMismatch) {
				t.Errorf("corrupt checksum: err = %v, want ErrChecksumMismatch", err)
			}
		})
	}
}

func TestVerifyChecksum_TooShort(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		ct   birb.ChecksumType
		data []byte
	}{
		{"sha1-empty", birb.ChecksumSHA1, nil},
		{"sha1-19-bytes", birb.ChecksumSHA1, make([]byte, 19)},
		{"crc32c-empty", birb.ChecksumCRC32C, nil},
		{"crc32c-7-bytes", birb.ChecksumCRC32C, make([]byte, 7)},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := birb.VerifyChecksum(tc.data, tc.ct); !errors.Is(err, birb.ErrChecksumMismatch) {
				t.Fatalf("err = %v, want ErrChecksumMismatch", err)
			}
		})
	}
}

// TestReadBulk_WithChecksum appends a checksum to a hand-built BIRB blob
// and confirms ReadBulk verifies it, strips it from the payload, and
// still opens the batch; a corrupted checksum must be rejected.
func TestReadBulk_WithChecksum(t *testing.T) {
	t.Parallel()
	b := buildCompressedBatch(t, "syn00001", [16]byte{1}, "hello")
	r, err := birb.WriteBulk([]birb.CompressedBatch{b})
	if err != nil {
		t.Fatalf("WriteBulk: %v", err)
	}
	content, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	for _, ct := range []birb.ChecksumType{birb.ChecksumSHA1, birb.ChecksumCRC32C} {
		ct := ct
		t.Run(ct.String(), func(t *testing.T) {
			t.Parallel()
			blob := appendChecksum(content, ct)

			bulk, err := birb.ReadBulk(blob, birb.WithChecksum(ct))
			if err != nil {
				t.Fatalf("ReadBulk(WithChecksum): %v", err)
			}
			// The checksum must be excluded from the payload: the sole
			// entry's region is exactly its declared compressed length,
			// with no trailing checksum bytes bleeding in.
			entry := bulk.TOC.Entries[0]
			region, err := bulk.IRBRegion(entry)
			if err != nil {
				t.Fatalf("IRBRegion: %v", err)
			}
			if len(region) != entry.CompressedLength {
				t.Errorf("region length = %d, want %d", len(region), entry.CompressedLength)
			}
			r, err := bulk.OpenIRBEntry(entry)
			if err != nil {
				t.Fatalf("OpenIRBEntry: %v", err)
			}
			_ = r.Close()

			// A corrupted checksum must be rejected before any parsing.
			bad := slices.Clone(blob)
			bad[len(bad)-1] ^= 0xFF
			if _, err := birb.ReadBulk(bad, birb.WithChecksum(ct)); !errors.Is(err, birb.ErrChecksumMismatch) {
				t.Errorf("corrupted: err = %v, want ErrChecksumMismatch", err)
			}
		})
	}
}

// TestReadBulk_ChecksumNoneIgnoresTrailingBytes documents that without
// WithChecksum, trailing bytes are treated as opaque payload and not
// verified (matching the default, checksum-agnostic behavior).
func TestReadBulk_ChecksumNoneIgnoresTrailingBytes(t *testing.T) {
	t.Parallel()
	b := buildCompressedBatch(t, "syn00001", [16]byte{1}, "hello")
	r, err := birb.WriteBulk([]birb.CompressedBatch{b})
	if err != nil {
		t.Fatalf("WriteBulk: %v", err)
	}
	content, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	// Append arbitrary trailing bytes; ReadBulk (no checksum) must still
	// parse the TOC and open the batch, ignoring the trailing garbage.
	blob := slices.Concat(content, []byte{0xDE, 0xAD, 0xBE, 0xEF})
	bulk, err := birb.ReadBulk(blob)
	if err != nil {
		t.Fatalf("ReadBulk: %v", err)
	}
	if _, err := bulk.IRBRegion(bulk.TOC.Entries[0]); err != nil {
		t.Fatalf("IRBRegion: %v", err)
	}
}
