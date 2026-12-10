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

// irb_writer.go is the write side of a single Ingest Record Batch.

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/klauspost/compress/zstd"
)

// DefaultIRBBatchSizeLimit is the default (and maximum) cap on a single
// batch's compressed size.
const DefaultIRBBatchSizeLimit = 15 * 1024 * 1024 // 15 MiB

// ErrIRBWriterClosed is returned when methods are called on a closed [IRBWriter].
var ErrIRBWriterClosed = errors.New("birb: IRB writer is closed")

// CompressedBatch holds one finished IRB region ready to be embedded in
// a BIRB. It carries the on-wire bytes plus the bookkeeping fields the
// enclosing bulk writer needs for the TOC entry.
type CompressedBatch struct {
	// Tenant is the validated environment ID from the writer's batch
	// metadata.
	Tenant tenant.Tenant
	// IngestDomainType is the encoded domain type from the writer's batch metadata.
	IngestDomainType IngestDomainType
	// BatchUUID uniquely identifies this batch within the enclosing BIRB.
	BatchUUID [16]byte
	// IRBBytes is the complete IRB  — batch header (uncompressed) followed
	// by the zstd-compressed sequence of NobeX objects.
	IRBBytes []byte
	// UncompressedLength is the sum of (header size + every uncompressed
	// NobeX object size) fed into this batch.
	UncompressedLength int
	// NumberOfRecords counts the ingest records added to this batch.
	NumberOfRecords int
	// CombinedFlags is the per-entry flags byte stamped onto the TOC
	// entry when this batch is embedded in a BIRB.
	CombinedFlags byte
}

// IRBWriterOption configures a [NewIRBWriter] call.
type IRBWriterOption func(*irbWriterConfig)

type irbWriterConfig struct {
	header                IngestRecordBatchHeader
	batchSizeLimit        int
	preferredBatchUUID    [16]byte
	hasPreferredBatchUUID bool
	combinedFlags         byte
	encoder               *zstd.Encoder
}

func defaultIRBWriterConfig() irbWriterConfig {
	return irbWriterConfig{
		header: IngestRecordBatchHeaderV2{
			Version:                     batchVersionV2,
			PreviousCheckpoint:          UnsetCheckpoint,
			OriginTimestamp:             UnsetTimestamp,
			PreviousCheckpointTimestamp: UnsetTimestamp,
		},
		batchSizeLimit: DefaultIRBBatchSizeLimit,
		combinedFlags:  TOCEntryFlagRequiresProcessing | TOCEntryFlagUntrusted,
	}
}

// WithIRBWriterHeader sets the batch header written at the start of
// every IRB region. Default: [IngestRecordBatchHeaderV2] with
// [UnsetCheckpoint] / [UnsetTimestamp].
func WithIRBWriterHeader(h IngestRecordBatchHeader) IRBWriterOption {
	return func(c *irbWriterConfig) { c.header = h }
}

// WithIRBWriterBatchSizeLimit sets the soft cap on a single batch's
// zstd-compressed size in bytes. When the size is reached, the current
// batch is finalized and the next added record starts a fresh batch
// with a new UUID.
//
// The value must be in the range (0, [DefaultIRBBatchSizeLimit]]. Values
// outside that range cause [NewIRBWriter] to return an error.
//
// The check is performed after each record is written. Because the zstd
// encoder buffers internally, an explicit flush is issued before the
// size check so the number is accurate.
//
// Default: [DefaultIRBBatchSizeLimit] (15 MiB).
func WithIRBWriterBatchSizeLimit(n int) IRBWriterOption {
	return func(c *irbWriterConfig) { c.batchSizeLimit = n }
}

// WithIRBWriterBatchUUID sets the preferred UUID stamped on the next
// batch produced by the writer.
//
// Best-effort: the preferred UUID is honored only while a Finish cycle
// produces a single batch. If the compressed size cap forces a split,
// the batch that triggered the split and every subsequent batch of the
// cycle are stamped with fresh random UUIDs — the preferred UUID is
// discarded rather than duplicated across sibling batches.
//
// Default (option not passed): a fresh crypto/rand-backed v4 UUID per batch.
func WithIRBWriterBatchUUID(uuid [16]byte) IRBWriterOption {
	return func(c *irbWriterConfig) {
		c.preferredBatchUUID = uuid
		c.hasPreferredBatchUUID = true
	}
}

// WithIRBWriterFlags sets the [CompressedBatch.CombinedFlags].
func WithIRBWriterFlags(flags byte) IRBWriterOption {
	return func(c *irbWriterConfig) { c.combinedFlags = flags }
}

// WithIRBWriterZstdEncoder reuses an externally owned [*zstd.Encoder].
// The encoder is rebound to the writer's internal output buffer before
// each new batch via [zstd.Encoder.Reset], and is NOT closed by
// [IRBWriter.Close] — the caller retains ownership and can reuse the
// encoder across successive writers. Mirrors [WithZstdDecoder] on the
// read side.
//
// When nil (the default), [NewIRBWriter] creates a fresh encoder and
// the returned writer owns it (closed by [IRBWriter.Close]).
func WithIRBWriterZstdEncoder(e *zstd.Encoder) IRBWriterOption {
	return func(c *irbWriterConfig) { c.encoder = e }
}

// IRBWriter builds compressed IRB regions from added ingest records.
// The batch metadata (environment ID, ingest domain type, source, batch
// properties) is fixed at construction; each produced batch gets a
// fresh [CompressedBatch.BatchUUID]. See [NewIRBWriter] for the wiring
// details.
//
// Not concurrency-safe.
type IRBWriter struct {
	metadata IngestRecordBatchMetadata
	cfg      irbWriterConfig

	// Reusable resources; a fresh encoder + streaming serializer are
	// allocated per writer unless caller-supplied.
	encoder     *zstd.Encoder
	ownsEncoder bool
	streaming   *nobex.NxStreamingSerializer

	// Per-batch state.
	compressed        bytes.Buffer // holds the current IRB region: header + zstd stream
	hasBatchInFlight  bool
	uncompressedBytes int
	records           int

	// cycleHasSplit goes true the first time a size-driven split
	// finalizes a batch within the current Finish cycle. While set,
	// flushIfNecessary ignores cfg.preferredBatchUUID and stamps a fresh
	// random UUID on every batch, so sibling batches from the same cycle
	// never share the caller's preferred value. Reset by Finish.
	cycleHasSplit bool

	// Finished batches accumulated since construction or the last Finish call.
	batches []CompressedBatch

	closed bool
}

// NewIRBWriter constructs a writer that produces IRB regions from ingest
// records.
//
// The caller MUST call [IRBWriter.Close] when done (or use
// [WithIRBWriterZstdEncoder] to reuse a caller-owned encoder that Close
// leaves open).
func NewIRBWriter(md IngestRecordBatchMetadata, opts ...IRBWriterOption) (*IRBWriter, error) {
	cfg := defaultIRBWriterConfig()
	for _, o := range opts {
		o(&cfg)
	}
	if err := validateIRBWriterConfig(md, cfg); err != nil {
		return nil, err
	}

	w := &IRBWriter{
		metadata:  md,
		cfg:       cfg,
		streaming: nobex.NewNxStreamingSerializer(),
	}
	if cfg.encoder != nil {
		w.encoder = cfg.encoder
		w.ownsEncoder = false
	} else {
		enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
		if err != nil {
			return nil, fmt.Errorf("birb: zstd encoder setup: %w", err)
		}
		w.encoder = enc
		w.ownsEncoder = true
	}
	return w, nil
}

// Reset rebinds this writer to a fresh Finish cycle with new metadata
// and (optionally) new options, keeping the internal streaming
// serializer, output buffer, and zstd encoder alive for reuse. Reset is
// the cheap alternative to constructing a new writer per outgoing IRB
// when the surrounding pipeline already has one on hand — matches the
// [nobex.NxRefDeserializer.Reset] pattern on the read side.
//
// Any in-flight batch and any batches accumulated since the previous
// [IRBWriter.Finish] call are silently discarded — call
// [IRBWriter.Finish] before Reset if you want to retain them.
//
// All options behave as they do in [NewIRBWriter], with one exception:
// [WithIRBWriterZstdEncoder] can only re-supply the writer's existing
// encoder — swapping the encoder mid-life is rejected. To use a different
// encoder, construct a new writer.
//
// Reset revives a closed writer: after a successful call the
// [IRBWriter.AddRecord] path works again.
func (w *IRBWriter) Reset(md IngestRecordBatchMetadata, opts ...IRBWriterOption) error {
	cfg := defaultIRBWriterConfig()
	for _, o := range opts {
		o(&cfg)
	}
	if err := validateIRBWriterConfig(md, cfg); err != nil {
		return err
	}
	if cfg.encoder != nil && cfg.encoder != w.encoder {
		return fmt.Errorf(
			"birb: IRB writer Reset does not support swapping the zstd encoder; construct a new writer instead",
		)
	}

	// Adopt new metadata + config; preserve the encoder + ownership pair
	// so shared-encoder patterns keep working across Reset calls.
	w.metadata = md
	w.cfg.header = cfg.header
	w.cfg.batchSizeLimit = cfg.batchSizeLimit
	w.cfg.preferredBatchUUID = cfg.preferredBatchUUID
	w.cfg.hasPreferredBatchUUID = cfg.hasPreferredBatchUUID
	w.cfg.combinedFlags = cfg.combinedFlags
	// w.cfg.encoder is only used at NewIRBWriter time

	// Reusable resources (streaming, compressed buffer, encoder).
	w.streaming.Reset()
	w.compressed.Reset()
	w.hasBatchInFlight = false
	w.uncompressedBytes = 0
	w.records = 0
	w.cycleHasSplit = false
	w.batches = nil
	w.closed = false

	return nil
}

func validateIRBWriterConfig(md IngestRecordBatchMetadata, cfg irbWriterConfig) error {
	if cfg.header == nil {
		return fmt.Errorf("birb: IRB writer header is nil")
	}
	if _, ok := cfg.header.(IngestRecordBatchHeaderV2); !ok {
		return fmt.Errorf(
			"%w: writer requires IngestRecordBatchHeaderV2, got %T",
			ErrUnsupportedBatchVersion, cfg.header,
		)
	}
	if md.Tenant.UUID() == "" {
		return fmt.Errorf("birb: IRB writer metadata missing tenant UUID")
	}
	if md.IngestSource == "" {
		return fmt.Errorf("birb: IRB writer metadata missing ingest source")
	}
	if cfg.batchSizeLimit <= 0 || cfg.batchSizeLimit > DefaultIRBBatchSizeLimit {
		return fmt.Errorf(
			"birb: IRB writer batch size limit %d out of range (must be in (0, %d])",
			cfg.batchSizeLimit, DefaultIRBBatchSizeLimit,
		)
	}
	return nil
}

// AddRecord appends one record to the current batch. metadata and
// payload are complete top-level NobeX object values; a nil metadata is
// treated as an empty object. If the batch exceeds the configured
// size limit, it is finalized and a new batch is started before this
// record is written.
func (w *IRBWriter) AddRecord(metadata, payload nobex.Value) error {
	if w.closed {
		return ErrIRBWriterClosed
	}
	if payload == nil {
		return fmt.Errorf("birb: AddRecord payload must not be nil")
	}
	if metadata == nil {
		metadata = nobex.ObjectValue{}
	}
	return w.addRecord(func() error {
		if err := w.streaming.WriteValue(metadata); err != nil {
			return fmt.Errorf("write record metadata value: %w", err)
		}
		if err := w.streaming.WriteValue(payload); err != nil {
			return fmt.Errorf("write record payload value: %w", err)
		}
		return nil
	})
}

// AddRecordStreamed appends one record using streaming callbacks. Each
// callback receives the writer's shared streaming serializer positioned
// inside a fresh object body — the writer emits StartObject and
// EndContainer around the callback, so the callback only writes fields.
// A nil callback is treated as an empty object.
func (w *IRBWriter) AddRecordStreamed(
	metadataFn, payloadFn func(*nobex.NxStreamingSerializer) error,
) error {
	if w.closed {
		return ErrIRBWriterClosed
	}
	return w.addRecord(func() error {
		if err := writeObjectStreamed(w.streaming, metadataFn); err != nil {
			return fmt.Errorf("write record metadata: %w", err)
		}
		if err := writeObjectStreamed(w.streaming, payloadFn); err != nil {
			return fmt.Errorf("write record payload: %w", err)
		}
		return nil
	})
}

func (w *IRBWriter) addRecord(writeBody func() error) error {
	if err := w.flushIfNecessary(false); err != nil {
		return err
	}
	if err := w.ensureBatchStarted(); err != nil {
		return err
	}
	if err := w.emitObjects("record", writeBody); err != nil {
		return err
	}
	w.records++
	return nil
}

// ensureBatchStarted writes the batch header (uncompressed, directly to
// the output buffer) and the batch metadata object (compressed, through
// the zstd encoder) when no batch is currently in flight. Idempotent.
func (w *IRBWriter) ensureBatchStarted() error {
	if w.hasBatchInFlight {
		return nil
	}
	w.compressed.Reset()

	// Header type is validated at construction, so the assertion cannot fail.
	header := w.cfg.header.(IngestRecordBatchHeaderV2)
	if err := writeV2Header(&w.compressed, header); err != nil {
		return fmt.Errorf("birb: write batch header: %w", err)
	}
	w.uncompressedBytes = header.ByteLength()

	w.encoder.Reset(&w.compressed)

	if err := w.emitObjects("batch metadata", func() error {
		return writeBatchMetadataObject(w.streaming, w.metadata)
	}); err != nil {
		return err
	}
	w.hasBatchInFlight = true
	return nil
}

// emitObjects runs fn to populate the shared streaming serializer with
// one or more top-level NobeX objects, then pushes the serialized bytes
// through the zstd encoder.
func (w *IRBWriter) emitObjects(what string, fn func() error) error {
	w.streaming.Reset()
	if err := fn(); err != nil {
		return fmt.Errorf("birb: serialize %s: %w", what, err)
	}
	if err := w.streaming.Finish(); err != nil {
		return fmt.Errorf("birb: %s finish: %w", what, err)
	}
	body := w.streaming.BytesUnsafe()
	if _, err := w.encoder.Write(body); err != nil {
		return fmt.Errorf("birb: zstd write %s: %w", what, err)
	}
	w.uncompressedBytes += len(body)
	return nil
}

// flushIfNecessary finalizes the in-flight batch when either force is
// true or the compressed size has reached the configured limit. A
// finalized batch is appended to w.batches and the writer state is reset
// so the next record starts a fresh batch.
//
// The size check is done against the zstd encoder's output buffer after
// forcing a [zstd.Encoder.Flush]. Without the flush the encoder's
// internal buffering (up to a full window) hides recent writes from the
// output buffer and the cap is effectively ignored until the encoder
// spills naturally.
func (w *IRBWriter) flushIfNecessary(force bool) error {
	if !w.hasBatchInFlight {
		return nil
	}
	if !force {
		if err := w.encoder.Flush(); err != nil {
			return fmt.Errorf("birb: zstd flush: %w", err)
		}
		if w.compressed.Len() < w.cfg.batchSizeLimit {
			return nil
		}
		// A size-driven split is happening — latch the "use random UUIDs"
		// mode.
		w.cycleHasSplit = true
	}

	// Close finalizes the current zstd frame; encoder can be re-Reset for the next batch.
	if err := w.encoder.Close(); err != nil {
		return fmt.Errorf("birb: zstd close: %w", err)
	}

	uuid := RandomUUID()
	if !w.cycleHasSplit && w.cfg.hasPreferredBatchUUID {
		uuid = w.cfg.preferredBatchUUID
	}

	region := bytes.Clone(w.compressed.Bytes())

	w.batches = append(w.batches, CompressedBatch{
		Tenant:             w.metadata.Tenant,
		IngestDomainType:   w.metadata.RecordType,
		BatchUUID:          uuid,
		IRBBytes:           region,
		UncompressedLength: w.uncompressedBytes,
		NumberOfRecords:    w.records,
		CombinedFlags:      w.cfg.combinedFlags,
	})

	w.hasBatchInFlight = false
	w.uncompressedBytes = 0
	w.records = 0
	w.compressed.Reset()
	return nil
}

// Finish finalizes the in-progress batch (if any) and returns every
// batch accumulated since construction or the previous Finish call.
//
// Finish is legal both before and after [IRBWriter.Close]. When called
// after Close it just yields any batch [IRBWriter.Close] preserved (Close
// flushes the in-flight batch on the way down); the encoder itself is
// already released so no further writes take place. Calling it before
// Close leaves the writer usable — the next AddRecord starts a fresh
// batch with a new UUID.
func (w *IRBWriter) Finish() ([]CompressedBatch, error) {
	if err := w.flushIfNecessary(true); err != nil {
		return nil, err
	}
	out := w.batches
	w.batches = nil
	w.cycleHasSplit = false
	return out, nil
}

// RecordCount returns the total number of records written since
// construction or the previous Finish call, including records in the
// in-flight batch and in batches waiting to be returned by Finish.
func (w *IRBWriter) RecordCount() int {
	sum := w.records
	for _, b := range w.batches {
		sum += b.NumberOfRecords
	}
	return sum
}

// Close finalizes the in-flight batch (if any) so no half-written zstd
// frame is left in the encoder, then releases resources. If the writer
// owns its zstd encoder (the default) Close closes it; a caller-supplied
// encoder via [WithIRBWriterZstdEncoder] is left open for reuse.
//
// Safe to call multiple times.
func (w *IRBWriter) Close() error {
	if w.closed {
		return nil
	}
	// Finalize the in-flight zstd frame first so the encoder ends on a
	// clean boundary and the in-flight batch is preserved for a final
	// Finish call.
	flushErr := w.flushIfNecessary(true)
	w.closed = true
	if !w.ownsEncoder {
		return flushErr
	}
	closeErr := w.encoder.Close()
	return errors.Join(flushErr, closeErr)
}

// ── writer-only helpers ────────────────────────────────────────────────

// writeObjectStreamed brackets a caller-supplied field-writer with
// StartObject / EndContainer. A nil fn produces an empty object.
func writeObjectStreamed(sser *nobex.NxStreamingSerializer, fn func(*nobex.NxStreamingSerializer) error) error {
	if err := sser.StartObject(); err != nil {
		return err
	}
	if fn != nil {
		if err := fn(sser); err != nil {
			return err
		}
	}
	return sser.EndContainer()
}
