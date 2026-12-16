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
	"crypto/sha1" // #nosec G505 -- SHA-1 is dictated by the BIRB wire format, not used for security
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// ChecksumType identifies the trailing checksum appended to a serialized
// BIRB blob.
type ChecksumType int

const (
	// ChecksumNone means no checksum is appended.
	ChecksumNone ChecksumType = 0
	// ChecksumSHA1 is a 20-byte SHA-1 digest.
	ChecksumSHA1 ChecksumType = 1
	// ChecksumCRC32C is an 8-byte big-endian CRC-32C (Castagnoli) value;
	// the CRC occupies the low 32 bits, the high 32 bits are zero.
	ChecksumCRC32C ChecksumType = 2
)

// crc32cTable is the Castagnoli polynomial table used by CRC-32C
var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// ErrChecksumMismatch is returned by [VerifyChecksum] when a blob's
// appended checksum does not match the checksum computed over its
// content, or when the blob is too short to contain the expected
// checksum bytes.
var ErrChecksumMismatch = errors.New("checksum mismatch")

// Identifier returns the stable wire identifier string for the checksum
// type ("none", "sha1", "crc32c").
func (c ChecksumType) Identifier() string {
	switch c {
	case ChecksumSHA1:
		return "sha1"
	case ChecksumCRC32C:
		return "crc32c"
	default:
		return "none"
	}
}

// Length returns the number of checksum bytes appended to the blob:
// 0 for [ChecksumNone], 20 for [ChecksumSHA1], 8 for [ChecksumCRC32C].
func (c ChecksumType) Length() int {
	switch c {
	case ChecksumSHA1:
		return 20
	case ChecksumCRC32C:
		return 8
	default:
		return 0
	}
}

func (c ChecksumType) String() string { return c.Identifier() }

// PickChecksumType maps a wire identifier string to a [ChecksumType],
// returning [ChecksumNone] for an empty or unrecognized identifier.
func PickChecksumType(identifier string) ChecksumType {
	switch identifier {
	case ChecksumSHA1.Identifier():
		return ChecksumSHA1
	case ChecksumCRC32C.Identifier():
		return ChecksumCRC32C
	default:
		return ChecksumNone
	}
}

// VerifyChecksum verifies the checksum of type ct appended to the end of
// data. The blob layout is [content][checksum]: the checksum is computed
// over content, which is everything except the trailing ct.Length()
// bytes.
//
// For [ChecksumNone] it returns nil without inspecting data. It returns
// [ErrChecksumMismatch] if data is too short to hold the checksum, or if
// the computed and appended checksums differ.
func VerifyChecksum(data []byte, ct ChecksumType) error {
	if ct == ChecksumNone {
		return nil
	}
	n := ct.Length()
	if len(data) < n {
		return fmt.Errorf(
			"%w: %s needs %d trailing bytes, blob has only %d",
			ErrChecksumMismatch, ct, n, len(data),
		)
	}
	content := data[:len(data)-n]
	appended := data[len(data)-n:]
	computed := hashChecksum(ct, content)

	switch ct {
	case ChecksumSHA1:
		if subtle.ConstantTimeCompare(computed, appended) != 1 {
			return fmt.Errorf("%w: SHA-1 digest differs", ErrChecksumMismatch)
		}
	case ChecksumCRC32C:
		computedU64 := binary.BigEndian.Uint64(computed)
		appendedU64 := binary.BigEndian.Uint64(appended)
		if computedU64 != appendedU64 {
			return fmt.Errorf(
				"%w: CRC-32C differs (computed %#x, appended %#x)",
				ErrChecksumMismatch, computedU64, appendedU64,
			)
		}
	}
	return nil
}

// hashChecksum computes the on-wire trailing checksum bytes of type ct
// over the concatenation of segments, in a single streaming pass — no
// intermediate buffer, no copy of the input bytes.
func hashChecksum(ct ChecksumType, segments ...[]byte) []byte {
	switch ct {
	case ChecksumSHA1:
		h := sha1.New() // #nosec G401 -- SHA-1 is dictated by the BIRB wire format.
		for _, s := range segments {
			h.Write(s)
		}
		return h.Sum(nil) // 20 bytes
	case ChecksumCRC32C:
		var v uint32
		for _, s := range segments {
			v = crc32.Update(v, crc32cTable, s)
		}
		var out [8]byte
		binary.BigEndian.PutUint64(out[:], uint64(v))
		return out[:]
	default:
		return nil
	}
}
