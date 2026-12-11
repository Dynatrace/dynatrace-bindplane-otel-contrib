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

package dtedgeprocessingreceiver

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/klauspost/compress/zstd"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/dtedgeprocessingreceiver/internal/metadata"
)

// birbURLPath is the HTTP path the receiver serves BIRB uploads on.
const birbURLPath = "/v1/birb"

// checksumHeader names the request header that identifies the trailing
// checksum type appended to the BIRB body
const checksumHeader = "dt-checksum-appended"

// healthCheckHeader names the request header that turns a BIRB POST into
// a lightweight readiness probe: the receiver skips body reading/parsing
// and immediately replies with 200 OK. This lets the upstream verify
// end-to-end reachability of the receiver — not just of the gateway in
// front of it — before it starts sending real data. The probe shares the
// BIRB path on purpose: the gateway only routes [birbURLPath], so a probe
// on any other path would prove nothing about this receiver.
const healthCheckHeader = "dt-health-check"

// healthCheckHeaderValue is the only probe version this receiver accepts.
// Versioning the value lets the probe contract evolve without a new header;
// an unrecognized version is rejected rather than guessed at, so a
// newer client fails loudly instead of having its probe misread as data.
const healthCheckHeaderValue = "v1"

// instanceIDHeader names the response header that carries the collector's
// service.instance.id. It is set on every response — accepted uploads,
// health checks and rejections alike — so the caller can always tell which
// collector instance answered. The header is omitted only when the
// collector's resource has no service.instance.id attribute.
const instanceIDHeader = "OTel-Collector-InstanceId"

// serviceInstanceIDKey is the resource attribute holding the collector's
// instance ID (OTel semantic convention service.instance.id).
const serviceInstanceIDKey = "service.instance.id"

// BirbReceiver runs an HTTP server that accepts BIRB bodies, decodes them,
// and forwards the resulting records to whichever consumers are registered.
// One instance is shared across signals (see internal/sharedcomponent) —
// logsConsumer and/or metricsConsumer may be nil if this component ID isn't
// referenced from that signal's pipeline.
//
// Concurrency: logsConsumer / metricsConsumer are written once each by
// register{Logs,Metrics}Consumer during factory-time pipeline construction,
// which the collector runs serially and strictly before Start binds the
// listener. Request-handling goroutines read those fields only after
// Start has returned. That ordering — factory writes happen-before Start
// happens-before request handlers — is what makes the unsynchronized reads
// on request goroutines safe.
type BirbReceiver struct {
	cfg              *Config                     // receiver configuration (HTTP server settings)
	server           *http.Server                // the running HTTP server, nil until Start
	listener         net.Listener                // the bound listener, nil until Start
	logsConsumer     consumer.Logs               // downstream consumer for decoded logs, nil if not in a logs pipeline
	metricsConsumer  consumer.Metrics            // downstream consumer for decoded metrics, nil if not in a metrics pipeline
	settings         component.TelemetrySettings // collector-provided logger, tracer and meter
	telemetryBuilder *metadata.TelemetryBuilder  // reports internal receiver metrics
	obsReport        *receiverhelper.ObsReport   // reports standard otelcol_receiver_* metrics

	// zstdDecoderPool recycles [*zstd.Decoder]s across decodeIRB invocations.
	// A decoder allocates its own ring buffers on first use; pooling amortizes
	// that cost across the many IRBs served by one receiver.
	//
	// The pool holds raw [*zstd.Decoder] values. The receiver always supplies
	// a decoder (pooled or freshly constructed) to [birb.OpenIRB] via
	// [birb.WithZstdDecoder], so the IRB reader never owns one and
	// [birb.IRBReader.Close] won't close it. On release the decoder goes back
	// into the pool; the reader is dropped.
	//
	// Pool size bound: a decoder only ever enters the pool when releaseIRBReader
	// runs (via decodeIRB's defer), so the live-decoder count is capped at the
	// number of concurrent decodeIRB calls. IRBs within one BIRB are decoded
	// sequentially by processBirb, so the effective cap is the number of
	// in-flight HTTP handler goroutines — bounded in practice by the server's
	// concurrency, not by sync.Pool itself. sync.Pool drops idle entries every
	// ~2 GC cycles, so unused decoders are reclaimed naturally.
	zstdDecoderPool sync.Pool
}

// registerLogsConsumer sets the consumer for decoded logs. Called once
// for this component ID's logs signal at factory time, strictly before
// [BirbReceiver.Start].
func (receiver *BirbReceiver) registerLogsConsumer(next consumer.Logs) {
	receiver.logsConsumer = next
}

// registerMetricsConsumer sets the consumer for decoded metrics. Called
// once for this component ID's metrics signal at factory time, strictly
// before [BirbReceiver.Start].
func (receiver *BirbReceiver) registerMetricsConsumer(next consumer.Metrics) {
	receiver.metricsConsumer = next
}

// getLogger returns the receiver's zap logger from its telemetry settings.
func (receiver *BirbReceiver) getLogger() *zap.Logger {
	return receiver.settings.Logger
}

// Start binds the HTTP listener and begins accepting requests.
func (receiver *BirbReceiver) Start(ctx context.Context, host component.Host) error {
	listener, err := receiver.cfg.ServerConfig.ToListener(ctx)
	if err != nil {
		receiver.getLogger().Error("Failed to set up listener", zap.Error(err))
		return err
	}
	receiver.listener = listener

	process := func(responseWriter http.ResponseWriter, request *http.Request) {
		if version, isProbe := healthCheckVersion(request); isProbe {
			if version != healthCheckHeaderValue {
				// Version is logged raw: a header sent with an empty value is
				// reported as "", which is what the client actually sent.
				receiver.getLogger().Warn(
					"Rejecting health check with unsupported version",
					zap.String("Version", version),
					zap.String("SupportedVersion", healthCheckHeaderValue),
				)
				http.Error(responseWriter, "Unsupported "+healthCheckHeader+" version", http.StatusBadRequest)
				return
			}
			// Readiness probe: skip body parsing and ACK immediately so the
			// caller can confirm this receiver is up before routing real traffic.
			responseWriter.WriteHeader(http.StatusOK)
			return
		}

		err := validateRequest(responseWriter, request)
		if err != nil {
			receiver.getLogger().Error("Failed to validate request", zap.Error(err))
			return
		}

		body, err := readBody(responseWriter, request)
		if err != nil {
			receiver.getLogger().Error("Failed to read request", zap.Error(err))
			return
		}

		checksum := birb.PickChecksumType(request.Header.Get(checksumHeader))
		receiver.processBirb(ctx, body, checksum)
		responseWriter.WriteHeader(http.StatusAccepted)
	}

	mux := http.NewServeMux()
	// The method is part of the pattern (Go 1.22+ routing), so anything other
	// than POST is answered 405 by the mux and never reaches the handler. That
	// keeps the health-check short circuit from ACKing a GET with 200 OK and
	// reporting readiness on a method the upstream may not even be allowed to
	// use for real uploads.
	mux.HandleFunc(http.MethodPost+" "+birbURLPath, process)

	handler := withInstanceIDHeader(mux, receiver.instanceID())

	receiver.server, err = receiver.cfg.ServerConfig.ToServer(ctx, host.GetExtensions(), receiver.settings, handler)
	if err != nil {
		receiver.getLogger().Error("Failed to start server", zap.Error(err))
		_ = listener.Close()
		return err
	}

	go func() {
		err := receiver.server.Serve(listener)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			receiver.getLogger().Error("BIRB server error", zap.Error(err))
		}
	}()

	return nil
}

// instanceID returns the collector's service.instance.id from its telemetry
// resource, or "" if the attribute is not set.
func (receiver *BirbReceiver) instanceID() string {
	v, ok := receiver.settings.Resource.Attributes().Get(serviceInstanceIDKey)
	if !ok {
		return ""
	}
	return v.AsString()
}

// withInstanceIDHeader wraps next so every response carries instanceID in
// [instanceIDHeader]. It wraps the whole mux rather than the BIRB handler so
// responses the mux generates itself (405 Method Not Allowed, 404) carry the
// header too. The header is set before next runs, i.e. before any status
// line is written. An empty instanceID leaves responses unchanged.
func withInstanceIDHeader(next http.Handler, instanceID string) http.Handler {
	if instanceID == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(instanceIDHeader, instanceID)
		next.ServeHTTP(w, r)
	})
}

// validateRequest
// - rejects requests without body -> 400 bad request
func validateRequest(responseWriter http.ResponseWriter, request *http.Request) error {
	if request.Body == nil {
		http.Error(responseWriter, "No body received", http.StatusBadRequest)
		return errors.New("no BIRB request body received")
	}
	return nil
}

// healthCheckVersion returns the probe version the caller asked for and whether
// [healthCheckHeader] was present at all. Presence — not a particular value —
// marks a request as a readiness probe: no legitimate BIRB upload sets the
// header, so an unrecognized version is a version skew to report, not a body to
// parse. Callers reject any version other than [healthCheckHeaderValue].
//
// The header map is read directly rather than through Header.Get, which cannot
// distinguish an absent header from one sent with an empty value. An empty
// value is a probe carrying no version — most likely a client that templated
// the version into nothing — and is rejected as unsupported rather than being
// mistaken for a BIRB upload and acknowledged with 202.
func healthCheckVersion(request *http.Request) (string, bool) {
	values, present := request.Header[http.CanonicalHeaderKey(healthCheckHeader)]
	if !present || len(values) == 0 {
		return "", false
	}
	return values[0], true
}

// readBody reads the full BIRB request body, enforcing the MaxBIRBBytes cap. It
// writes 413 when the body is too large and 400 when it is unreadable or too
// short to be a valid BIRB, returning the corresponding error.
//
// ASSUMPTION A-ACK: the at-most-once delivery model is documented in doc.go.
func readBody(responseWriter http.ResponseWriter, request *http.Request) ([]byte, error) {
	// read full BIRB
	birbData, err := io.ReadAll(http.MaxBytesReader(responseWriter, request.Body, MaxBIRBBytes))
	if len(birbData) > 0 && err == nil {
		return birbData, nil
	}

	if len(birbData) == 0 {
		responseWriter.WriteHeader(http.StatusBadRequest)
		return nil, errors.New("no birb data received")
	}

	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		http.Error(responseWriter, "Request too large", http.StatusRequestEntityTooLarge)
		return nil, errors.Join(errors.New("request too large"), err)
	}

	http.Error(responseWriter, "Failed to read request body", http.StatusBadRequest)
	return nil, errors.Join(errors.New("failed to read request body"), err)
}

// processBirb decodes a full BIRB body: it reads the table of contents, then
// for each IRB decompresses the batch, reads the batch metadata object, converts
// the records to logs, and forwards them to the consumer. Batches are
// independent — a failure decoding or delivering one is logged and the next is
// still processed.
//
// When checksum is not [birb.ChecksumNone], ReadBulk verifies and strips
// the trailing checksum before parsing the TOC; a mismatch surfaces as
// [birb.ErrChecksumMismatch] and aborts processing of the entire body.
func (receiver *BirbReceiver) processBirb(ctx context.Context, birbData []byte, checksum birb.ChecksumType) {
	expectedTenantUUID := receiver.cfg.TenantUUID

	// Step 1: read BIRB TOC, verifying + stripping the trailing checksum if requested.
	bulk, err := birb.ReadBulk(birbData, birb.WithChecksum(checksum))
	if err != nil {
		if errors.Is(err, birb.ErrChecksumMismatch) {
			receiver.getLogger().Error(
				"BIRB checksum verification failed",
				zap.String("Checksum", checksum.Identifier()),
				zap.Error(err),
			)
		} else {
			receiver.getLogger().Error("Failed to read birb", zap.Error(err))
		}
		return
	}
	receiver.recordRequestSize(ctx, birbData)

	receiver.getLogger().Debug(
		"Processing BIRB",
		zap.String("BulkUUID", bulk.TOC.BulkUUID.String()),
		zap.Int("Version", int(bulk.TOC.Version)),
	)

	entries := bulk.TOC.Entries

	// Step 2: decode the IRBs into pdata batches of at most MaxMergeBytes
	// (decoded protobuf size) each, delivering a batch before it would grow past
	// the cap.
	var batch bulkBatch
	for i, tocEntry := range entries {
		irbTenantUUID := tenant.Encode(tocEntry.TenantID)
		irbIngestDomainType := tocEntry.IngestDomainType

		receiver.getLogger().Debug(
			"Processing IRB",
			zap.Int("Index", i),
			zap.String("TenantUUID", irbTenantUUID),
			zap.Int("RecordCount", tocEntry.NumberOfRecords),
			zap.String("IngestDomainType", irbIngestDomainType.String()),
		)

		if irbTenantUUID != expectedTenantUUID {
			receiver.getLogger().Warn(
				"Rejecting IRB from invalid tenant",
				zap.Int("Index", i),
				zap.String("TenantUUID", irbTenantUUID),
				zap.String("ExpectedTenantUUID", expectedTenantUUID),
				zap.Int("RecordCount", tocEntry.NumberOfRecords),
				zap.String("IngestDomainType", irbIngestDomainType.String()),
			)
			continue
		}

		irb, err := receiver.decodeIRB(ctx, tocEntry.NumberOfRecords, irbIngestDomainType, tocEntry, bulk)
		if err != nil {
			receiver.getLogger().Error("Failed to process IRB", zap.Error(err))
			continue
		}
		if !batch.empty() && batch.size+irb.size > receiver.cfg.MaxMergeBytes {
			receiver.deliver(ctx, &batch)
			batch = bulkBatch{}
		}
		batch.merge(irb)
	}

	// Step 3: deliver the rest with one consumer call per signal. The exporter
	// emits one IRB per scope, so the wire shape is unchanged, but a persistent
	// sending queue pays one enqueue (marshal + fsync under the queue lock) per
	// merged batch instead of one per IRB.
	receiver.deliver(ctx, &batch)
}

// bulkBatch accumulates decoded IRBs of a single BIRB, one pdata value per
// signal, each IRB landing in its own resource/scope. size is the protobuf
// size of the pdata it holds, measured after decoding (the declared sizes in
// the table of contents are not trusted).
type bulkBatch struct {
	logs       plog.Logs
	hasLogs    bool
	metrics    pmetric.Metrics
	hasMetrics bool
	size       int
}

// logsSizer and metricsSizer measure decoded pdata the way a persistent
// sending queue serializes it.
var (
	logsSizer    = &plog.ProtoMarshaler{}
	metricsSizer = &pmetric.ProtoMarshaler{}
)

func (b *bulkBatch) empty() bool { return !b.hasLogs && !b.hasMetrics }

// merge moves the contents of o into b.
func (b *bulkBatch) merge(o bulkBatch) {
	if o.hasLogs {
		if !b.hasLogs {
			b.logs = plog.NewLogs()
			b.hasLogs = true
		}
		o.logs.ResourceLogs().MoveAndAppendTo(b.logs.ResourceLogs())
	}
	if o.hasMetrics {
		if !b.hasMetrics {
			b.metrics = pmetric.NewMetrics()
			b.hasMetrics = true
		}
		o.metrics.ResourceMetrics().MoveAndAppendTo(b.metrics.ResourceMetrics())
	}
	b.size += o.size
}

// decodeIRB decompresses a single IRB and, for a supported ingest domain type,
// converts its records to pdata, returned as a one-IRB batch. It returns an
// error for unsupported ingest domain types, for a batch whose signal has no
// consumer registered on this instance (e.g. a metrics batch arriving at a
// receiver only wired into a logs pipeline), or on any decode failure. Decode
// failures are reported to obsreport as refused records.
func (receiver *BirbReceiver) decodeIRB(ctx context.Context, numberOfRecords int, idt birb.IngestDomainType, tocEntry birb.TableOfContentsEntry, bulk *birb.BulkOfIngestRecordBatch) (bulkBatch, error) {
	var batch bulkBatch
	start := time.Now()
	irbReader, dec, err := receiver.acquireIRBReader(bulk, tocEntry)
	if err != nil {
		return batch, err
	}
	defer receiver.releaseIRBReader(irbReader, dec)
	receiver.recordBatchSizes(ctx, idt, tocEntry)

	switch idt {
	case birb.IngestDomainTypeLogsGeneric:
		if receiver.logsConsumer == nil {
			return batch, errors.New("no logs consumer registered for ingest domain type " + idt.String())
		}
		pDataLogs, err := convertLogsBatch(numberOfRecords, irbReader, receiver.getLogger())
		// Record duration once decompression, parsing and conversion are done,
		// before handing off downstream so consumer latency is excluded.
		receiver.telemetryBuilder.DtedgeprocessingReceiveBatchDeserializationDuration.Record(ctx, float64(time.Since(start).Milliseconds()), ingestDomainAttrs(idt))
		if err != nil {
			receiver.obsReport.EndLogsOp(receiver.obsReport.StartLogsOp(ctx), "birb", numberOfRecords, err)
			return batch, err
		}
		batch.logs, batch.hasLogs, batch.size = *pDataLogs, true, logsSizer.LogsSize(*pDataLogs)
		return batch, nil

	case birb.IngestDomainTypeMetricsGeneric:
		if receiver.metricsConsumer == nil {
			return batch, errors.New("no metrics consumer registered for ingest domain type " + idt.String())
		}
		pDataMetrics, err := convertMetricsBatch(numberOfRecords, irbReader, receiver.getLogger())
		receiver.telemetryBuilder.DtedgeprocessingReceiveBatchDeserializationDuration.Record(ctx, float64(time.Since(start).Milliseconds()), ingestDomainAttrs(idt))
		if err != nil {
			receiver.obsReport.EndMetricsOp(receiver.obsReport.StartMetricsOp(ctx), "birb", numberOfRecords, err)
			return batch, err
		}
		batch.metrics, batch.hasMetrics, batch.size = *pDataMetrics, true, metricsSizer.MetricsSize(*pDataMetrics)
		return batch, nil

	default:
		return batch, errors.New("Unsupported ingest domain type " + idt.String())
	}
}

// deliver forwards the accumulated bulk to the registered consumers, one call
// per signal. Delivery errors are logged; the HTTP response is unaffected
// (at-most-once, see doc.go).
func (receiver *BirbReceiver) deliver(ctx context.Context, batch *bulkBatch) {
	if batch.hasLogs {
		records := batch.logs.LogRecordCount()
		obsCtx := receiver.obsReport.StartLogsOp(ctx)
		err := receiver.logsConsumer.ConsumeLogs(obsCtx, batch.logs)
		receiver.obsReport.EndLogsOp(obsCtx, "birb", records, err)
		if err != nil {
			receiver.getLogger().Error("Failed to deliver logs", zap.Error(err))
		}
	}
	if batch.hasMetrics {
		points := batch.metrics.DataPointCount()
		obsCtx := receiver.obsReport.StartMetricsOp(ctx)
		err := receiver.metricsConsumer.ConsumeMetrics(obsCtx, batch.metrics)
		receiver.obsReport.EndMetricsOp(obsCtx, "birb", points, err)
		if err != nil {
			receiver.getLogger().Error("Failed to deliver metrics", zap.Error(err))
		}
	}
}

// domainAttributes returns the configuration dimension describing an IRB's
// ingest domain type (e.g. configuration="logs").
func domainAttributes(idt birb.IngestDomainType) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("configuration", idt.Table()),
	}
}

// ingestDomainAttrs wraps domainAttributes as a metric option, shared by the
// per-IRB metrics.
func ingestDomainAttrs(idt birb.IngestDomainType) metric.MeasurementOption {
	return metric.WithAttributes(domainAttributes(idt)...)
}

// recordRequestSize records the compressed size of the whole BIRB received over
// the wire. It carries no domain dimensions: a bulk may span IRBs of different
// ingest domains, so there is no single domain for the whole payload.
func (receiver *BirbReceiver) recordRequestSize(ctx context.Context, birbData []byte) {
	receiver.telemetryBuilder.DtedgeprocessingReceiveRequestSize.Record(ctx, int64(len(birbData)))
}

// recordBatchSizes records the compressed and uncompressed sizes of a single IRB
// (record batch), as declared in its table-of-contents entry, tagged with the
// ingest domain.
func (receiver *BirbReceiver) recordBatchSizes(ctx context.Context, idt birb.IngestDomainType, tocEntry birb.TableOfContentsEntry) {
	domainAttrs := ingestDomainAttrs(idt)
	receiver.telemetryBuilder.DtedgeprocessingReceiveBatchCompressedSize.Record(ctx, int64(tocEntry.CompressedLength), domainAttrs)
	receiver.telemetryBuilder.DtedgeprocessingReceiveBatchUncompressedSize.Record(ctx, int64(tocEntry.UncompressedLength), domainAttrs)
}

// acquireIRBReader opens an [*birb.IRBReader] for the given TOC entry, supplying
// it with a zstd decoder borrowed from [BirbReceiver.zstdDecoderPool] (or newly
// constructed when the pool is empty). Returning both the reader and the decoder
// lets [BirbReceiver.releaseIRBReader] put the decoder back without needing a
// getter on IRBReader.
//
// Callers MUST pair every acquire with a deferred [BirbReceiver.releaseIRBReader]
// — the decoder is a long-lived resource that will otherwise leak until GC.
func (receiver *BirbReceiver) acquireIRBReader(bulk *birb.BulkOfIngestRecordBatch, tocEntry birb.TableOfContentsEntry) (*birb.IRBReader, *zstd.Decoder, error) {
	dec, _ := receiver.zstdDecoderPool.Get().(*zstd.Decoder)
	if dec == nil {
		var err error
		if dec, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1)); err != nil {
			return nil, nil, err
		}
	}

	reader, err := bulk.OpenIRBEntry(tocEntry, birb.WithLogger(receiver.getLogger()), birb.WithZstdDecoder(dec))
	if err != nil {
		// Detach the decoder from the IRB's input reader
		_ = dec.Reset(nil)
		// Return the borrowed decoder to the pool so it isn't lost on error.
		receiver.zstdDecoderPool.Put(dec)
		return nil, nil, err
	}
	return reader, dec, nil
}

// releaseIRBReader closes reader and returns dec to [BirbReceiver.zstdDecoderPool]
// for a later [BirbReceiver.acquireIRBReader] call. Nil values are ignored (safe
// to defer even when acquire returned an error).
func (receiver *BirbReceiver) releaseIRBReader(reader *birb.IRBReader, dec *zstd.Decoder) {
	if reader != nil {
		if err := reader.Close(); err != nil {
			receiver.getLogger().Error("Failed to close birb", zap.Error(err))
		}
	}
	if dec == nil {
		return
	}
	// Detach the decoder from the just-finished IRB's input reader so the next
	// Reset(bytes.NewReader(...)) in acquireIRBReader is unambiguous. The nil
	// reader just drops state; it never returns an error from this entry point.
	_ = dec.Reset(nil)
	receiver.zstdDecoderPool.Put(dec)
}

// Shutdown drains in-flight requests and closes the server. It also drains the
// zstd-decoder pool and calls Close on every pooled decoder so their background
// goroutines exit.
func (receiver *BirbReceiver) Shutdown(ctx context.Context) error {
	var serverErr error
	if receiver.server != nil {
		serverErr = receiver.server.Shutdown(ctx)
	}
	// Server.Shutdown has returned, so no handler goroutines are running and
	// no further Put/Get calls can race with the drain.
	for {
		pooled := receiver.zstdDecoderPool.Get()
		if pooled == nil {
			break
		}
		pooled.(*zstd.Decoder).Close()
	}
	receiver.telemetryBuilder.Shutdown()
	return serverErr
}
