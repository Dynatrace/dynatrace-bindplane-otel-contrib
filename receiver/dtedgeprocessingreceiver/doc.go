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

//go:generate mdatagen metadata.yaml

// Package dtedgeprocessingreceiver implements an OpenTelemetry Collector
// receiver that terminates the BIRB wire format produced by Dynatrace
// edge-processing agents and converts each record into OTel pdata logs.
//
// # Why this module exists
//
// Dynatrace edge-processing agents emit telemetry in BIRB (Bulk Ingest
// Record Batches), a compact binary transport whose records are encoded in
// NobeX, a self-describing binary format. Neither
// format is understood by the OTel Collector. This receiver is the
// termination point: it accepts BIRB over HTTP, decodes it, and hands the
// collector pipeline ordinary [plog.Logs] or [pmetric.Metrics], depending on
// the batch's ingest domain type.
//
// The wire-format decoders live in a separate module
// (github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols,
// packages birb and nobex) that has no dependency on the collector or pdata.
// This module owns the other half of the boundary: the mapping from decoded
// NobeX values onto pdata. Keeping pdata out of the protocol library is the
// reason the two live apart.
//
// # Component identity
//
//	YAML type string: dt_edge_processing  (under receivers:)
//	Go package:       dtedgeprocessingreceiver
//	Module:           github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/dtedgeprocessingreceiver
//
// The exporter counterpart (exporter/dtedgeprocessingexporter) uses the same
// type string under exporters:; the collector keys components by (kind, type)
// so there is no collision.
//
// # Configuration
//
// [Config] squashes confighttp.ServerConfig, so every HTTP server
// setting (endpoint, tls, auth, cors, read limits, …) is available at the
// top level of the receiver's YAML block. The default endpoint is
// 0.0.0.0:4328. A minimal configuration:
//
//	receivers:
//	  dt_edge_processing:
//	    endpoint: 0.0.0.0:4328
//	pipelines:
//	  logs:
//	    receivers: [dt_edge_processing]
//
// # Signal scope
//
// Logs (LOGS.generic) and metrics (METRICS.generic) are supported,
// sharing one instance per Config (see internal/sharedcomponent)
// so a component ID referenced from both a logs
// and a metrics pipeline doesn't try to bind the HTTP port twice. Traces
// are not yet supported.
//
// # Request handling
//
// The receiver exposes a single endpoint, POST /v1/birb, expecting an
// application/octet-stream body. The whole BIRB body is read into memory,
// bounded by MaxBIRBBytes (32 MiB); an oversized body is rejected with 413,
// a malformed or empty one with 400. See [BirbReceiver.Start].
//
// POST is the only accepted method: it is part of the ServeMux pattern, so
// any other method is answered 405 Method Not Allowed before the handler
// runs — including for the health check below.
//
// # Health check
//
// A POST to the same endpoint carrying the header dt-health-check: v1 is a
// readiness probe rather than an upload: the receiver skips reading and
// parsing the body, forwards nothing downstream, and answers 200 OK. The
// three statuses are distinguishable by design — 200 means "probe
// understood", 202 means "data accepted", 400 means "probe not understood".
// The probe must use POST like a real upload; on any other method the mux
// answers 405 without consulting the header, so a probe can never report
// readiness over a method that would not carry data.
//
// The probe deliberately shares the BIRB path and is not the collector's
// healthcheckextension. Its purpose is to confirm that *this receiver* is
// reachable, and the gateway in front of it routes only /v1/birb — so a
// probe on a separate path or port would prove nothing about the path the
// real data takes. Because it runs inside the handler, it sits behind
// whatever TLS and auth confighttp applies; it is not an unauthenticated
// liveness oracle.
//
// The header value is a version, and the *presence* of the header — not any
// particular value — marks the request as a probe. That includes a header
// sent with an empty value: it is a probe carrying no version, not an
// upload. A version this receiver does not know is answered 400, never
// parsed as a BIRB body: that keeps a newer (or misconfigured) client's
// probe from being misread as data and falsely acknowledged with 202.
// Adding a version means accepting one more value here; no legitimate BIRB
// upload sets the header, so the namespace is ours.
//
// # BIRB → records: how the payload is parsed
//
// A BIRB body is a binary Table of Contents (TOC) followed by N
// zstd-compressed Ingest Record Batches (IRBs). Decoding proceeds in
// [BirbReceiver.processBirb]:
//
//  1. birb.ReadToC parses the TOC, yielding the batch count and, per entry,
//     the byte range and record count of one IRB.
//  2. For each IRB, decompressIRB opens a zstd stream over the batch's byte
//     range and fully inflates it. A decompressed IRB is a flat sequence of
//     NobeX values.
//  3. The first NobeX value in the IRB is the batch metadata object (tenant,
//     ingest source, batch properties, …).
//  4. The remaining values are the records themselves, laid out as
//     alternating (metadata, payload) object pairs — two NobeX objects per
//     log record. [convertLogs] walks them two at a time.
//
// NobeX decoding uses nobex.NxRefDeserializer, the zero-allocation pull API:
// each call to Next reads the next top-level value into a reusable ref rather
// than allocating a boxed value tree. This matters for throughput on large
// IRBs, but imposes a borrow contract — see "Ref borrowing" below.
//
// # Records → pdata: how a log record is converted
//
// All records in one IRB share a single resourceLogs/scopeLogs grouping.
// The batch metadata object becomes the resource attributes (via
// [convertObjectValue]), plus a synthetic RecordCount attribute and the
// ingest-source string (key "src"). Scope is left empty — the edge agent is
// not an instrumentation scope in the OTel sense.
//
// For each (metadata, payload) pair, [convertLogs]:
//
//   - extracts the mandatory fields from the metadata object — timestamp
//     (falling back to the payload when absent from metadata), trace id, and
//     span id — via the helpers in mandatory_fields.go;
//   - converts the full metadata object into the record's attributes and the
//     full payload object into the record's body map;
//   - derives severity from the payload's "loglevel" field
//     ([toSeverityNumber] maps the text onto a plog.SeverityNumber);
//   - appends the assembled record through [createLogRecord].
//
// Identifier layout: trace_id is a NobeX 128-bit id written into a 16-byte
// pcommon.TraceID as two little-endian halves (Hi then Lo); span_id is a
// 64-bit id written little-endian into an 8-byte pcommon.SpanID. See
// extractTraceId / extractSpanId.
//
// # NobeX value → pcommon.Value mapping
//
// [convertValue] maps each NobeX type onto the closest pdata shape. OTel
// attribute values have only a handful of native kinds (string, int, double,
// bool, bytes, map, slice), so richer NobeX scalars are rendered onto
// self-describing forms:
//
//	NobeX type        pcommon representation
//	───────────────   ─────────────────────────────────────────────
//	null              empty
//	bool              bool
//	int / long        int
//	double            double
//	string            string
//	blob              bytes
//	timestamp         RFC 3339 nano string
//	duration          Go duration string (e.g. "1h30m0s")
//	ipv4 / ipv6       string (canonical address form)
//	id64 / id128      lowercase hex string
//	int array         slice of ints
//	timeframe         map{type,start,end}
//	geopoint          map{type,lat,lon}
//	summary stats     map{type,min,max,sum,count}
//	smartscape id     map{type,numeric,string}
//	object            map (recursive, insertion order preserved)
//	map               map (non-string keys stringified)
//	pair              two-element slice [left, right]
//
// Unknown or unsupported types fall back to an empty value.
//
// # Ref borrowing
//
// Because NxRefDeserializer reuses one ref per nesting depth, a value read
// from Next is invalidated by the next call that mutates the same slot.
// [convertLogs] therefore fully materializes each record's metadata into
// pcommon (extracting mandatory fields and converting the attribute map)
// *before* pulling the payload with a second Next. Once a NobeX value has
// been copied into pdata it is detached from the parser buffer and safe to
// retain. Any future change to the record loop must preserve this
// convert-before-advance ordering.
//
// # Error handling
//
// Decoding is best-effort at the record granularity. A record whose
// mandatory fields are missing or malformed is logged and skipped; the batch
// continues with the next record (errors are joined and reported, then the
// loop moves on). A structural failure that leaves the parser in an
// inconsistent state (e.g. a payload object that cannot be read after its
// metadata) aborts the current batch. Batches are independent: a failed IRB
// does not stop sibling IRBs in the same BIRB body.
//
// # Delivery model
//
// v1 uses an at-most-once delivery model. See ASSUMPTION A-ACK in receiver.go
// for the full statement. The short version: the receiver
// returns a retryable status only before any chunk has been dispatched
// downstream; once delivery begins, downstream failures are
// dropped-and-counted rather than retried, so duplicates are impossible at
// the cost of possible loss on downstream failure.
package dtedgeprocessingreceiver
