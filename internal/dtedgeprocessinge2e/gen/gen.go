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

// Package gen builds synthetic BIRB bulks for local testing of the
// dtedgeprocessing components.
package gen

import (
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
)

// SignalType selects the ingest domain and record shape of a generated bulk.
type SignalType string

const (
	// Logs generates LOGS/generic records: timestamp, content, loglevel,
	// status, trace_id, span_id plus a few resource-like attributes.
	Logs SignalType = "logs"
	// Metrics generates METRICS/generic records: timestamp, metric.key and a
	// SUMMARY_STATS value plus a few dimensions.
	Metrics SignalType = "metrics"
)

// DefaultTenant is the tenant used when none is given and DT_TENANT_UUID is
// unset.
const DefaultTenant = "abc12345"

// DefaultLogSource is the ingest source of logs batches unless overridden. It
// matches the exporter's fallback ingest source for logs.
const DefaultLogSource = "/api/v2/otlp/v1/logs"

// DefaultMetricSource is the ingest source of metrics batches unless
// overridden. It matches the exporter's fallback ingest source for metrics.
const DefaultMetricSource = "/api/v2/otlp/v1/metrics"

// GeneratedByKey is the payload field stamped on every generated record, so
// generated data can be told apart (and filtered out) downstream: it becomes a
// log record attribute or a metric data-point dimension. It deliberately stays
// out of the Dynatrace-reserved dt.* namespace.
const GeneratedByKey = "test.generated_by"

// GeneratedByValue is the value of [GeneratedByKey].
const GeneratedByValue = "birbgen"

// DefaultMetricNames is used when [Options.MetricNames] is empty.
var DefaultMetricNames = []string{"cpu.usage", "memory.used", "http.requests"}

// Record field names the receiver reads. Kept local so this module doesn't
// depend on the component modules.
const (
	keyTimestamp   = "timestamp"
	keyContent     = "content"
	keyLoglevel    = "loglevel"
	keyStatus      = "status"
	keyTraceID     = "trace_id"
	keySpanID      = "span_id"
	keyMetricKey   = "metric.key"
	keyMetricValue = "value"
	keySource      = "dt.openpipeline.source"
)

// Options describes the bulk to generate. The zero value of every optional
// field selects a sensible default; see [Options.withDefaults].
type Options struct {
	// Type is the signal type. Required.
	Type SignalType
	// Tenants lists the tenant UUIDs; every tenant gets IRBsPerTenant IRBs.
	// Default: [DefaultTenant].
	Tenants []string
	// IRBsPerTenant is the number of IRBs generated per tenant. Default: 1.
	IRBsPerTenant int
	// RecordsPerIRB is the number of records in each IRB. Default: 10.
	RecordsPerIRB int
	// Source is the batch ingest source. Default: [DefaultLogSource] or
	// [DefaultMetricSource], depending on Type.
	Source string
	// MetricNames is the pool metric records cycle through (metrics only).
	// Default: [DefaultMetricNames].
	MetricNames []string
	// Seed drives every random choice. Equal seeds and equal Start give
	// identical records and batch UUIDs; only the bulk UUID, which the
	// birb writer always draws itself, differs between runs.
	Seed uint64
	// Start is the timestamp of the newest record; earlier records step back
	// one millisecond each. Default: time.Now().
	Start time.Time
	// Checksum is appended to the bulk. Default: none.
	Checksum birb.ChecksumType
}

func (o Options) withDefaults() (Options, error) {
	switch o.Type {
	case Logs, Metrics:
	case "":
		return o, errors.New("signal type is required")
	default:
		return o, fmt.Errorf("unsupported signal type %q (want %q or %q)", o.Type, Logs, Metrics)
	}
	if len(o.Tenants) == 0 {
		o.Tenants = []string{DefaultTenant}
	}
	if o.IRBsPerTenant == 0 {
		o.IRBsPerTenant = 1
	}
	if o.RecordsPerIRB == 0 {
		o.RecordsPerIRB = 10
	}
	if o.IRBsPerTenant < 0 || o.RecordsPerIRB < 0 {
		return o, errors.New("IRB and record counts must be positive")
	}
	if o.Source == "" {
		o.Source = DefaultLogSource
		if o.Type == Metrics {
			o.Source = DefaultMetricSource
		}
	}
	if len(o.MetricNames) == 0 {
		o.MetricNames = DefaultMetricNames
	}
	if o.Start.IsZero() {
		o.Start = time.Now()
	}
	return o, nil
}

// Generate builds a BIRB bulk as described by opts and returns its wire bytes,
// including the trailing checksum when one is requested.
//
// A very large RecordsPerIRB can make the birb writer split one logical IRB
// into several, so the bulk may hold more TOC entries than requested.
func Generate(opts Options) ([]byte, error) {
	opts, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}

	domain := birb.IngestDomainTypeLogsGeneric
	if opts.Type == Metrics {
		domain = birb.IngestDomainTypeMetricsGeneric
	}

	g := &generator{
		opts:  opts,
		rng:   rand.New(rand.NewPCG(opts.Seed, opts.Seed^0x9e3779b97f4a7c15)),
		total: len(opts.Tenants) * opts.IRBsPerTenant * opts.RecordsPerIRB,
	}

	var writer *birb.IRBWriter
	defer func() {
		if writer != nil {
			_ = writer.Close()
		}
	}()

	var batches []birb.CompressedBatch
	for _, tenantUUID := range opts.Tenants {
		dtTenant, err := tenant.New(tenantUUID)
		if err != nil {
			return nil, fmt.Errorf("tenant %q: %w", tenantUUID, err)
		}
		for range opts.IRBsPerTenant {
			batchUUID := g.uuid()
			md := birb.IngestRecordBatchMetadata{
				RecordType:   domain,
				Tenant:       dtTenant,
				IngestSource: opts.Source,
				BatchUUID:    batchUUID,
			}
			if writer == nil {
				writer, err = birb.NewIRBWriter(md, birb.WithIRBWriterBatchUUID(batchUUID))
			} else {
				err = writer.Reset(md, birb.WithIRBWriterBatchUUID(batchUUID))
			}
			if err != nil {
				return nil, fmt.Errorf("prepare IRB writer: %w", err)
			}

			for range opts.RecordsPerIRB {
				metadata, payload := g.record()
				if err := writer.AddRecord(metadata, payload); err != nil {
					return nil, fmt.Errorf("add record: %w", err)
				}
			}
			finished, err := writer.Finish()
			if err != nil {
				return nil, fmt.Errorf("finish IRB: %w", err)
			}
			batches = append(batches, finished...)
		}
	}

	bulk, err := birb.WriteBulk(batches, birb.WriteWithChecksum(opts.Checksum))
	if err != nil {
		return nil, fmt.Errorf("write bulk: %w", err)
	}
	return io.ReadAll(bulk)
}

// ParseChecksum maps "none", "sha1" or "crc32c" (case-insensitive) onto a
// [birb.ChecksumType]. Unlike [birb.PickChecksumType] it rejects unknown values.
func ParseChecksum(s string) (birb.ChecksumType, error) {
	for _, ct := range []birb.ChecksumType{birb.ChecksumNone, birb.ChecksumSHA1, birb.ChecksumCRC32C} {
		if strings.EqualFold(s, ct.Identifier()) {
			return ct, nil
		}
	}
	return birb.ChecksumNone, fmt.Errorf("unsupported checksum %q (want none, sha1 or crc32c)", s)
}

// generator holds the per-bulk state: the seeded RNG and the running record
// index used to space timestamps.
type generator struct {
	opts  Options
	rng   *rand.Rand
	total int
	next  int
}

var (
	hosts    = []string{"host-01", "host-02", "host-03", "host-04", "host-05"}
	services = []string{"checkout", "cart", "payments", "frontend"}
	methods  = []string{"GET", "GET", "GET", "POST", "PUT", "DELETE"}
	paths    = []string{"/api/orders", "/api/cart", "/api/payments", "/health", "/login", "/static/app.js"}
	// Status codes weighted towards success.
	statuses = []int{200, 200, 200, 200, 201, 204, 302, 404, 429, 500, 503}
)

// record returns the next (metadata, payload) pair.
func (g *generator) record() (metadata, payload nobex.ObjectValue) {
	// Oldest record first; the last one carries Start exactly.
	ts := g.opts.Start.Add(-time.Duration(g.total-1-g.next) * time.Millisecond)
	g.next++

	metadata = nobex.ObjectValue{Fields: []nobex.Field{
		{Key: keySource, Value: nobex.StringValue{V: g.opts.Source}},
	}}
	if g.opts.Type == Metrics {
		return metadata, g.metricPayload(ts)
	}
	return metadata, g.logPayload(ts)
}

func (g *generator) logPayload(ts time.Time) nobex.ObjectValue {
	service := pick(g.rng, services)
	status := pick(g.rng, statuses)
	level := "INFO"
	switch {
	case status >= 500:
		level = "ERROR"
	case status >= 400:
		level = "WARN"
	case g.rng.IntN(10) == 0:
		level = "DEBUG"
	}
	content := fmt.Sprintf("%s %s %d %dms client=192.0.2.%d host=%s.example.com",
		pick(g.rng, methods), pick(g.rng, paths), status, 1+g.rng.IntN(500), 1+g.rng.IntN(254), service)

	return nobex.ObjectValue{Fields: []nobex.Field{
		{Key: keyTimestamp, Value: nobex.TimestampValue{V: ts}},
		{Key: keyContent, Value: nobex.StringValue{V: content}},
		{Key: keyLoglevel, Value: nobex.StringValue{V: level}},
		{Key: keyStatus, Value: nobex.StringValue{V: statusFor(level)}},
		{Key: keyTraceID, Value: nobex.ID128Value{Hi: g.rng.Uint64(), Lo: g.rng.Uint64()}},
		{Key: keySpanID, Value: nobex.ID64Value{V: g.rng.Uint64()}},
		{Key: "host.name", Value: nobex.StringValue{V: pick(g.rng, hosts)}},
		{Key: "service.name", Value: nobex.StringValue{V: service}},
		{Key: "log.source", Value: nobex.StringValue{V: "/var/log/" + service + ".log"}},
		{Key: GeneratedByKey, Value: nobex.StringValue{V: GeneratedByValue}},
	}}
}

func (g *generator) metricPayload(ts time.Time) nobex.ObjectValue {
	// Cycle through the names so every metric gets points.
	name := g.opts.MetricNames[(g.next-1)%len(g.opts.MetricNames)]

	// An internally consistent pre-aggregated value: count samples, then
	// derive min/max/sum from them.
	count := 1 + g.rng.IntN(10)
	minVal, maxVal, sum := 0.0, 0.0, 0.0
	for i := range count {
		v := float64(g.rng.IntN(10_000)) / 100
		if i == 0 || v < minVal {
			minVal = v
		}
		if i == 0 || v > maxVal {
			maxVal = v
		}
		sum += v
	}

	return nobex.ObjectValue{Fields: []nobex.Field{
		{Key: "host.name", Value: nobex.StringValue{V: pick(g.rng, hosts)}},
		{Key: "service.name", Value: nobex.StringValue{V: pick(g.rng, services)}},
		{Key: GeneratedByKey, Value: nobex.StringValue{V: GeneratedByValue}},
		{Key: keyTimestamp, Value: nobex.TimestampValue{V: ts}},
		{Key: keyMetricKey, Value: nobex.StringValue{V: name}},
		{Key: keyMetricValue, Value: nobex.SummaryStatsValue{Min: minVal, Max: maxVal, Sum: sum, Count: int64(count)}},
	}}
}

// statusFor mirrors the exporter's loglevel -> status mapping.
func statusFor(level string) string {
	switch level {
	case "ERROR":
		return "ERROR"
	case "WARN":
		return "WARN"
	case "INFO", "DEBUG":
		return "INFO"
	default:
		return "NONE"
	}
}

// uuid draws a version-4 UUID from the seeded RNG.
func (g *generator) uuid() [16]byte {
	var u [16]byte
	for i := 0; i < 16; i += 8 {
		v := g.rng.Uint64()
		for j := range 8 {
			u[i+j] = byte(v >> (8 * j))
		}
	}
	u[6] = u[6]&0x0f | 0x40 // version 4
	u[8] = u[8]&0x3f | 0x80 // RFC 4122 variant
	return u
}

func pick[T any](rng *rand.Rand, from []T) T {
	return from[rng.IntN(len(from))]
}
