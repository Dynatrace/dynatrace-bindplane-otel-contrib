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

// irb_reader.go is the read side of a single Ingest Record Batch.

import (
	"bytes"
	"fmt"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/klauspost/compress/zstd"
	"go.uber.org/zap"
)

// DisabledMaxDecompressedBytesCap disables the cap of the decompressed
// IRB payload size.
const DisabledMaxDecompressedBytesCap = 0

// IRBReader is a forward-only reader for a single Ingest Record Batch,
// constructed by [OpenIRB]. See the package overview for the wire
// layout and a usage example.
//
// It embeds a [nobex.NxRefDeserializer] positioned at the first record;
// records are read by calling [nobex.NxRefDeserializer.Next] twice per
// record (metadata object, then payload object) while
// [nobex.NxRefDeserializer.HasNext] reports true.
//
// # Memory model
//
// The compressed IRB region must fit in memory (it is read via a
// bytes.Reader), but decompression is streamed: peak memory on the
// decompressed side is bounded by the largest single record, not by the
// total batch size — safe for batches whose decompressed form is
// hundreds of MB or larger.
//
// IRBReader is not concurrency-safe. Call [IRBReader.Close] when done to
// release the streaming decoder; a decoder supplied via [WithZstdDecoder]
// is left open for the caller to reuse.
type IRBReader struct {
	// Header is the parsed batch header. Its concrete type depends on
	// the batch_version byte in the IRB region:
	//   - V2 → [IngestRecordBatchHeaderV2]
	Header IngestRecordBatchHeader

	// Metadata is the decoded batch metadata (the first NobeX object
	// in the decompressed payload).
	Metadata IngestRecordBatchMetadata

	// Embedded for HasNext / Next / Offset / Reset method promotion.
	// Positioned at the first record after the batch metadata has been
	// parsed.
	*nobex.NxRefDeserializer

	// decoder is the streaming zstd decoder feeding the
	// NxRefDeserializer's windowed source. ownsDecoder reports whether
	// the IRB reader created it (and therefore must Close it).
	decoder     *zstd.Decoder
	ownsDecoder bool
	closed      bool
}

// IRBOption configures an [OpenIRB] call.
type IRBOption func(*irbConfig)

type irbConfig struct {
	maxDecompressedBytes int64
	decoder              *zstd.Decoder
	logger               *zap.Logger
}

func defaultIRBConfig() irbConfig {
	return irbConfig{
		maxDecompressedBytes: DisabledMaxDecompressedBytesCap,
		logger:               zap.NewNop(),
	}
}

// WithMaxDecompressedBytes caps the cumulative number of decompressed
// bytes the IRB reader will pull from the underlying zstd stream.
// Exceeding it surfaces a "streaming source exceeded byte cap" error
// from the next [nobex.NxRefDeserializer.Next] / iterator call.
//
// This is the bomb-guard for untrusted input, by default, it's disabled.
//
// 0 disables the cap (not recommended for untrusted input).
// Negative values are treated as 0.
func WithMaxDecompressedBytes(n int64) IRBOption {
	return func(c *irbConfig) {
		if n < 0 {
			n = 0
		}
		c.maxDecompressedBytes = n
	}
}

// WithZstdDecoder reuses an externally owned [*zstd.Decoder] for the
// streaming decompression. The decoder is rebound to the IRB's payload
// via [zstd.Decoder.Reset] and is NOT closed by [IRBReader.Close] —
// the caller retains ownership and can reuse the decoder across
// successive [OpenIRB] calls. Caller must Close the decoder at end of
// life.
//
// When nil (the default), [OpenIRB] creates a fresh decoder and the
// returned [IRBReader] owns it (closed by [IRBReader.Close]).
func WithZstdDecoder(d *zstd.Decoder) IRBOption {
	return func(c *irbConfig) { c.decoder = d }
}

// WithLogger sets the [*zap.Logger] used to report non-fatal anomalies.
func WithLogger(l *zap.Logger) IRBOption {
	return func(c *irbConfig) {
		if l != nil {
			c.logger = l
		}
	}
}

// OpenIRB parses the batch header from irbRegionBytes, sets up a
// streaming zstd decoder over the compressed payload, parses the
// batch metadata, and returns an [IRBReader] positioned at the first
// record.
//
// The caller MUST call [IRBReader.Close] when done to release the
// streaming decoder (or to release the IRB reader's reference to a
// caller-owned decoder).
func OpenIRB(irbRegionBytes []byte, opts ...IRBOption) (_ *IRBReader, retErr error) {
	cfg := defaultIRBConfig()
	for _, o := range opts {
		o(&cfg)
	}

	header, compressedBody, err := parseV2Header(irbRegionBytes)
	if err != nil {
		return nil, err
	}

	if len(compressedBody) == 0 {
		return nil, fmt.Errorf("birb: IRB region has no compressed payload")
	}

	decoder, ownsDecoder, err := acquireDecoder(cfg.decoder, compressedBody)
	if err != nil {
		return nil, fmt.Errorf("birb: zstd decoder setup: %w", err)
	}

	// On any error after this point, release the decoder if we own it.
	defer func() {
		if retErr != nil && ownsDecoder {
			decoder.Close()
		}
	}()

	// Streaming NxRefDeserializer pulls from the zstd decoder
	d := nobex.NewStreamingNxRefDeserializer(decoder, cfg.maxDecompressedBytes)

	metaRef, err := d.Next()
	if err != nil {
		return nil, fmt.Errorf("birb: parse IRB metadata: %w", err)
	}
	md, err := buildMetadata(metaRef, cfg.logger)
	if err != nil {
		return nil, fmt.Errorf("birb: parse IRB batch metadata: %w", err)
	}

	return &IRBReader{
		Header:            header,
		Metadata:          md,
		NxRefDeserializer: d,
		decoder:           decoder,
		ownsDecoder:       ownsDecoder,
	}, nil
}

// Close releases the streaming zstd decoder when it is owned by this
// reader. When a decoder was supplied via [WithZstdDecoder], Close
// leaves it open and merely marks the reader as closed.
//
// Safe to call multiple times.
func (r *IRBReader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	if r.ownsDecoder {
		r.decoder.Close()
	}
	return nil
}

// HeaderV2 returns the parsed header as [IngestRecordBatchHeaderV2].
// It panics if the IRB was not opened from a V2 batch.
func (r *IRBReader) HeaderV2() IngestRecordBatchHeaderV2 {
	return r.Header.(IngestRecordBatchHeaderV2)
}

// acquireDecoder either creates a fresh streaming [*zstd.Decoder] over
// compressedBody or, when the caller passed one in via [WithZstdDecoder],
// rebinds it via [zstd.Decoder.Reset]. The bool reports whether the
// IRB reader owns the returned decoder.
//
// When creating a new decoder, concurrency is set to 1 since reading is sequential.
func acquireDecoder(existing *zstd.Decoder, compressedBody []byte) (*zstd.Decoder, bool, error) {
	if existing != nil {
		if err := existing.Reset(bytes.NewReader(compressedBody)); err != nil {
			return nil, false, fmt.Errorf("zstd reset: %w", err)
		}
		return existing, false, nil
	}

	d, err := zstd.NewReader(bytes.NewReader(compressedBody),
		zstd.WithDecoderConcurrency(1),
	)
	if err != nil {
		return nil, false, fmt.Errorf("zstd new reader: %w", err)
	}
	return d, true, nil
}
