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

// Package birb encodes and decodes the BIRB (Bulk of Ingest Record
// Batches) transport format used by Dynatrace ingest pipelines.
//
// # Overview
//
// A BIRB body consists of a binary Table of Contents (TOC) followed by
// N compressed Ingest Record Batches (IRBs). Each IRB region begins with
// an uncompressed header and continues with a zstd-compressed payload
// whose first NobeX object is the batch metadata
// ([IngestRecordBatchMetadata]) and whose remainder is a sequence of
// records, each exactly two NobeX objects (metadata then payload). The
// exact byte layout is documented in irb_header.go.
//
// # IRB-level API
//
// [OpenIRB] consumes a single IRB region (sliced from a BIRB blob via a
// TOC entry) and returns an [IRBReader] positioned at the first record:
//
//	r, err := birb.OpenIRB(irbRegionBytes)
//	if err != nil { … }
//
//	// Batch-wide info:
//	fmt.Println(r.HeaderV2().OriginTimestamp, r.Metadata.Tenant.UUID())
//
//	// Records — each is two NobeX objects (metadata then payload):
//	for r.HasNext() {
//	    metadata, err := r.Next()
//	    if err != nil { … }
//	    // … consume metadata (depth-0 ref; clone retained strings before
//	    //   calling Next again) …
//
//	    payload, err := r.Next()
//	    if err != nil { … }
//	    // … consume payload …
//	}
//
// # Reusable decoder
//
// [WithZstdDecoder] lets the caller supply a long-lived
// [*zstd.Decoder] that's reused across many [OpenIRB] calls — handy in
// receivers that process IRBs from a stream of BIRB blobs and want to
// amortize decoder construction (buffer allocation + worker goroutines)
// across batches.
//
//	dec, _ := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(64<<20))
//	defer dec.Close()
//
//	for _, region := range regions {
//	    r, err := birb.OpenIRB(region, birb.WithZstdDecoder(dec))
//	    …
//	}
//
// # Writing an IRB
//
// [NewIRBWriter] constructs a writer bound to a fixed
// [IngestRecordBatchMetadata] (environment ID, ingest domain type, source,
// batch properties). Records — each a pair of NobeX objects, metadata
// then payload — are added via [IRBWriter.AddRecord] (value trees) or
// [IRBWriter.AddRecordStreamed] (per-field callbacks). [IRBWriter.Finish]
// finalizes the in-flight batch and returns every accumulated
// [CompressedBatch]:
//
//	w, err := birb.NewIRBWriter(md)
//	if err != nil { … }
//	defer w.Close()
//
//	for _, r := range records {
//	    if err := w.AddRecord(r.Metadata, r.Payload); err != nil { … }
//	}
//	batches, err := w.Finish()
//
// The producer emits the same wire layout consumed by [OpenIRB]
// byte-for-byte.
//
// # Reusing resources
//
// [WithIRBWriterZstdEncoder] reuses a caller-owned [*zstd.Encoder]
// across writers — mirrors [WithZstdDecoder] on the read side and
// avoids re-allocating the zstd internal state per outgoing IRB.
// [IRBWriter.Reset] rebinds an existing writer to new metadata + new
// options while keeping the streaming serializer, output buffer, and
// encoder alive — the cheap alternative to constructing a fresh writer
// per outgoing IRB when the enclosing pipeline already has one on hand:
//
//	enc, _ := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
//	defer enc.Close()
//
//	w, _ := birb.NewIRBWriter(firstMD, birb.WithIRBWriterZstdEncoder(enc))
//	defer w.Close()
//
//	for _, in := range inboundBatches {
//	    _ = w.Reset(in.Metadata,
//	        birb.WithIRBWriterZstdEncoder(enc),
//	        birb.WithIRBWriterBatchUUID(in.Metadata.BatchUUID),
//	    )
//	    for _, r := range in.Records {
//	        _ = w.AddRecord(r.Meta, r.Payload)
//	    }
//	    batches, _ := w.Finish()
//	    forwardToBulk(batches)
//	}
//
// # BIRB-level API
//
// [ReadBulk] decodes a whole BIRB blob into its [TableOfContents] and
// the payload section holding the compressed IRB regions.
// [BulkOfIngestRecordBatch.OpenIRBEntry] slices the region for a TOC entry
// and opens it, tying the bulk and IRB readers together:
//
//	bulk, err := birb.ReadBulk(birbBytes)
//	if err != nil { … }
//
//	for _, entry := range bulk.TOC.Entries {
//	    r, err := bulk.OpenIRBEntry(entry)
//	    if err != nil { … }
//	    // … read records via r.HasNext / r.Next (see the IRB-level API) …
//	    r.Close()
//	}
//
// [ReadTableOfContents] parses just the TOC when the payload is not
// needed. Only bulk version 7 is supported; other versions are rejected
// with [ErrUnsupportedBulkVersion].
//
// # Writing a BIRB
//
// [WriteBulk] takes the [CompressedBatch] slice produced by one or more
// [IRBWriter.Finish] calls, builds a table of contents around them,
// and returns an [EncodedBulk] that streams the on-wire bytes:
//
//	batches, err := w.Finish()
//	if err != nil { … }
//	bulk, err := birb.WriteBulk(batches)
//	if err != nil { … }
//
//	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, bulk)
//	req.ContentLength = bulk.Size()
//	req.GetBody = func() (io.ReadCloser, error) {
//	    bulk.Reset()
//	    return io.NopCloser(bulk), nil
//	}
//	resp, err := http.DefaultClient.Do(req)
//
// Setting [http.Request.GetBody] lets net/http retry the request
// automatically on connection failures. Without it, retries need to
// be driven by the caller (call [EncodedBulk.Reset] between attempts).
// The writer holds every segment by reference — a rewind is O(1) and
// never reallocates.
//
// # Checksums
//
// A BIRB blob may carry a trailing checksum (see [ChecksumType]) computed
// over the table of contents and compressed batches. The checksum type is
// out-of-band (it is not embedded in the blob); pass it to [ReadBulk] via
// [WithChecksum] to verify and strip it, or call [VerifyChecksum]
// directly. Verification failure returns [ErrChecksumMismatch].
//
//	bulk, err := birb.ReadBulk(birbBytes, birb.WithChecksum(birb.ChecksumCRC32C))
//
// The reader treats all input as hostile: every read is bounds-checked,
// and a TOC entry's compressed length is capped at [MaxCompressedBatchBytes]
// before any decompression is attempted.
package birb
