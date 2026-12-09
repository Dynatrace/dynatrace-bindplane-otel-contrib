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

// irb_header.go carries the wire types and codec for the IRB header —
// the 19-byte uncompressed prefix that both irb_reader.go (parses it)
// and irb_writer.go (produces it) work against.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
)

// Wire layout of one IRB region:
//
//	1  byte : batch_version                                    (uncompressed)
//	2  bytes: previous_checkpoint            (int16 LE)        (uncompressed)
//	8  bytes: origin_timestamp               (int64 LE)        (uncompressed)
//	8  bytes: previous_checkpoint_timestamp  (int64 LE)        (uncompressed)
//	rest    : zstd-compressed sequence of NobeX objects with no envelope:
//	              batch metadata object
//	              N × (record metadata object, record payload object)

// IngestRecordBatchHeader is the common interface implemented by every
// on-wire batch header version.
type IngestRecordBatchHeader interface {
	// ByteLength returns the exact number of bytes this header occupies
	// on the wire (including the leading version byte).
	ByteLength() int

	// BatchVersion returns the numeric version tag encoded in the first
	// byte of the header.
	BatchVersion() byte
}

// IngestRecordBatchHeaderV2 is the V2 batch header fixed at the start
// of an IRB region.
type IngestRecordBatchHeaderV2 struct {
	// Version is the batch_version byte from the first byte of the IRB.
	Version byte
	// PreviousCheckpoint identifies where the batch was last seen.
	// [UnsetCheckpoint] means no prior checkpoint is known.
	PreviousCheckpoint int16
	// OriginTimestamp is the original ingest time in milliseconds since
	// the Unix epoch, or [UnsetTimestamp] when unknown.
	OriginTimestamp int64
	// PreviousCheckpointTimestamp is the time the batch was last seen at
	// the previous checkpoint, in milliseconds since the Unix epoch, or
	// [UnsetTimestamp] when unknown.
	PreviousCheckpointTimestamp int64
}

// ByteLength returns the fixed on-wire size of a V2 header (19 bytes).
func (h IngestRecordBatchHeaderV2) ByteLength() int {
	return v2HeaderSize
}

// BatchVersion returns the batch_version byte carried by the header.
func (h IngestRecordBatchHeaderV2) BatchVersion() byte {
	return h.Version
}

// UnsetCheckpoint signals that the checkpoint in the batch header was never set.
const UnsetCheckpoint int16 = -1

// UnsetTimestamp signals that the timestamp in the batch header was never set.
const UnsetTimestamp int64 = -1

const (
	batchVersionV2 byte = 2
	// v2HeaderSize is 1 + 2 + 8 + 8 = 19 bytes.
	v2HeaderSize = 19
)

// ErrUnsupportedBatchVersion is returned by [OpenIRB] when the batch
// header version is not recognized, and by [NewIRBWriter] when the
// caller-supplied [IngestRecordBatchHeader] is not V2.
var ErrUnsupportedBatchVersion = errors.New("birb: unsupported batch_version")

// parseV2Header reads the V2 batch header from the front of
// irbRegionBytes and returns it as an [IngestRecordBatchHeader] plus a
// slice of the remaining compressed payload bytes.
func parseV2Header(irbRegionBytes []byte) (IngestRecordBatchHeader, []byte, error) {
	if len(irbRegionBytes) == 0 {
		return nil, nil, fmt.Errorf(
			"birb: IRB region too short for V2 header: %d bytes (need %d)",
			0, v2HeaderSize,
		)
	}
	version := irbRegionBytes[0]
	if version != batchVersionV2 {
		return nil, nil, fmt.Errorf(
			"%w (expected: %d, got batch_version=%d)",
			ErrUnsupportedBatchVersion, batchVersionV2, version,
		)
	}
	if len(irbRegionBytes) < v2HeaderSize {
		return nil, nil, fmt.Errorf(
			"birb: IRB region too short for V2 header: %d bytes (need %d)",
			len(irbRegionBytes), v2HeaderSize,
		)
	}
	header := IngestRecordBatchHeaderV2{
		Version:                     version,
		PreviousCheckpoint:          int16(binary.LittleEndian.Uint16(irbRegionBytes[1:3])),
		OriginTimestamp:             int64(binary.LittleEndian.Uint64(irbRegionBytes[3:11])),
		PreviousCheckpointTimestamp: int64(binary.LittleEndian.Uint64(irbRegionBytes[11:19])),
	}
	return header, irbRegionBytes[v2HeaderSize:], nil
}

// writeV2Header writes the uncompressed V2 batch header bytes for h to
// out. Byte-for-byte inverse of [parseV2Header] — a header round-trips
// through writeV2Header → parseV2Header without loss.
func writeV2Header(out *bytes.Buffer, h IngestRecordBatchHeaderV2) error {
	var buf [v2HeaderSize]byte
	buf[0] = h.Version
	binary.LittleEndian.PutUint16(buf[1:3], uint16(h.PreviousCheckpoint))
	binary.LittleEndian.PutUint64(buf[3:11], uint64(h.OriginTimestamp))
	binary.LittleEndian.PutUint64(buf[11:19], uint64(h.PreviousCheckpointTimestamp))
	_, err := out.Write(buf[:])
	return err
}
