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

// Package dtedgeprocessingexporter implements an OpenTelemetry Collector
// exporter that forwards logs, metrics and traces to a Dynatrace tenant.
//
// # Component identity
//
//	YAML type string: dynatrace  (under exporters:)
//	Go package:       dtedgeprocessingexporter
//	Module:           github.com/dynatrace/dynatrace-bindplane-otel-contrib/exporter/dtedgeprocessingexporter
//
// The receiver counterpart uses the type string dt_edge_processing under
// receivers:; the collector keys components by (kind, type) so there is no
// collision.
//
// # Configuration
//
// [Config] derives the ingest endpoint from the tenant UUID. It embeds the
// standard confighttp.ClientConfig, so authentication is whatever that
// provides — typically an `auth:` block naming an auth extension (e.g.
// oauth2client) configured elsewhere in the collector, as opposed to
// anything this package implements itself. It also embeds the standard
// exporterhelper timeout, retry and queue settings, so every queue/retry
// knob is available at the top level of the exporter's YAML block. A
// minimal configuration:
//
//	exporters:
//	  dynatrace:
//	    tenant_uuid: <tenant>
//	pipelines:
//	  logs:
//	    exporters: [dynatrace]
//
// # Signal scope
//
// The factory registers logs, metrics and traces at stability Alpha.
//
// # Logs → IRB conversion
//
// convertLogs converts each ScopeLogs into one or more Ingest Record Batches
// (IRBs) via createLogIRB: every log record becomes one ingest record — a
// (metadata, payload) NobeX object pair — written to a [birb.IRBWriter] whose
// batch metadata declares the logs::generic domain and the config's tenant. The
// per-record mapping in logs_to_irb.go is the write-side inverse of the
// receiver's IRB→pdata decoding; the generic pcommon→NobeX value mapping lives
// in pcommon_to_nx.go.
//
// # Metrics → IRB conversion
//
// convertMetrics classifies each metric by data-point attribute via
// [isSfmMetric]: metrics whose first data point carries
// dt.managed_by=bindplane or dt.managed_by=dynatrace-operator route
// through [createSfmMetricIRB]
// (sfm_metrics_to_irb.go); everything else goes through the generic path
// below. A single scope can produce both a generic and an SFM IRB in the
// same request, since a resource can carry both kinds of metrics. Both
// converters share one [birb.IRBWriter], Reset to their own ingest
// domain in turn.
//
// createMetricIRB (metrics_to_irb.go) converts each ScopeMetrics into IRB
// regions: every datapoint becomes one ingest record carrying its metric
// name and value as a NobeX SUMMARY_STATS{min,max,sum,count} tuple — the
// shape the receiver's convertMetricsBatch expects — plus, for
// explicit-bucket histograms, one record per bucket.
//
// Per pdata metric type:
//
//   - [pmetric.Gauge] and [pmetric.Sum] points collapse to a single
//     observation (min=max=sum=value, count=1). Sums must be delta or
//     non-monotonic: Dynatrace has no cumulative counter type, so monotonic
//     cumulative Sums are dropped, as are Sums without an aggregation
//     temporality (see [isSupportedSum]).
//   - [pmetric.Histogram] and [pmetric.ExponentialHistogram] points
//     carry their own count/sum/min/max already; when a source point
//     omits min/max, the mean (sum/count) is used as the fallback. Only
//     delta histograms are written (see [isDeltaHistogram]).
//   - Explicit-bucket [pmetric.Histogram] points also produce one
//     <name>_bucket record per bucket, with the bucket's upper bound in the
//     le dimension and the cumulative count as the value (see
//     histogram_buckets.go). The metrics.histogram_buckets option turns
//     them off for METRICS.generic. A point without a sum gets only its
//     bucket records; a point with an invalid bucket layout is skipped.
//   - [pmetric.ExponentialHistogram] buckets are dropped — SUMMARY_STATS
//     has no slot for them — and points without a sum are skipped.
//   - [pmetric.Summary] metrics are dropped (see [dropSummary]).
//   - Points with invalid values (NaN, ±Inf, a count of 0 with non-zero
//     values) are skipped (see [isValidSummaryStats]).
//
// createSfmMetricIRB (sfm_metrics_to_irb.go) writes the same datapoints
// into the METRICS/SYSTEM_METRICS domain instead: the same flat named-field
// object and dimension types as the generic path, but with empty record
// metadata. It applies the same per-type rules as the generic path.
//
// Traces conversion is not yet implemented.
//
// # Delivery pipeline
//
// start builds an HTTP client from the collector's confighttp settings, stamps
// the Dt-Tenant, NobeX-Byte-Format-Version, and Content-Type headers, and
// derives the ingest endpoint from the tenant UUID when none is configured.
// sendRequest hands the queued compressed IRBs to createBulkAndSend, which
// bundles them into encoded bulks (split at maxBirbSize) and calls sendBIRB,
// which POSTs each synchronously. HTTP 202 is success; 4xx responses are
// wrapped as permanent consumer errors (no retry); 5xx triggers a
// throttle-retry using the configured initial back-off interval. A retry
// resends the same compressed IRBs; it does not convert the pdata again.
// shutdown closes idle HTTP connections.
//
// # Sending queue
//
// The conversion happens before the sending queue: the request converter
// (convertLogs, convertMetrics) turns the pdata into compressed IRBs,
// so the queue holds those IRBs — and, with a persistent queue,
// writes them to disk as BIRBs — rather than pdata.
//
// Consequences:
//
//   - The conversion runs on the goroutine that calls ConsumeLogs/
//     ConsumeMetrics, normally the receiver's request goroutine, not on the
//     queue consumers. Conversion parallelism is therefore the number of
//     concurrent callers, sending_queue.num_consumers only parallelises the
//     sending, and the caller waits for the conversion before it returns.
//   - Queue sizes are in compressed IRB bytes and ingest records:
//     sending_queue.sizer "bytes" bounds the real stored size, and the
//     otelcol_exporter_*_log_records / *_metric_points counters count the
//     records written into IRBs.
//   - A persistent queue stores each request as one or more BIRBs laid back
//     to back (see birbEncoding); a request that converted to nothing is
//     stored as a BIRB with an empty table of contents and sends nothing.
//     The request context (client metadata, trace context) is not persisted.
package dtedgeprocessingexporter
