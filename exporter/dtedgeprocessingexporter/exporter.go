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

package dtedgeprocessingexporter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/exporter/dtedgeprocessingexporter/internal/metadata"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/klauspost/compress/zstd"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exporterhelper/xexporterhelper"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
)

// DtExporter forwards OpenTelemetry signals to a Dynatrace tenant.
//
// For logs and metrics the work is split around the sending queue:
// convertLogs/convertMetrics run on whichever goroutine calls ConsumeLogs/
// ConsumeMetrics (the receiver's request goroutines), before the queue, and
// turn the pdata into compressed IRBs; sendRequest runs on the queue's consumer
// goroutines and bundles the already-compressed IRBs into bulks and delivers
// them via sendBIRB. Traces are not converted yet and still take the pdata
// path: pushTraces runs on the queue's consumer goroutines. The HTTP client is
// built in start and released in shutdown.
type DtExporter struct {
	// Config is the resolved exporter configuration.
	Config Config
	// Logger is the component logger.
	Logger *zap.Logger
	// Settings carries the collector telemetry settings used to build the HTTP client.
	Settings component.TelemetrySettings

	// httpClient is built from the collector's confighttp settings in start.
	httpClient *http.Client
	dtTenant   tenant.Tenant
	// telemetryBuilder reports the exporter's own internal metrics.
	telemetryBuilder *metadata.TelemetryBuilder

	id component.ID

	// zstdEncoderPool recycles [*zstd.Encoder]s across convert*/pushTraces
	// invocations. The encoder is an expensive component of a [birb.IRBWriter]
	// to construct (~1 MB of hash tables + sliding window).
	//
	// The pool holds raw [*zstd.Encoder] values. The exporter always supplies
	// an encoder (pooled or freshly constructed) to [birb.NewIRBWriter], so the
	// writer never owns one and [birb.IRBWriter.Close] won't close it. On
	// release, the encoder goes back into the pool; the writer is dropped.
	//
	// Pool size bound: an encoder only ever enters the pool when a conversion
	// completes (via releaseIRBWriter in the convert*/pushTraces defers), so the
	// live-encoder count is capped at the number of goroutines converting at the
	// same time. For logs and metrics those are the callers of ConsumeLogs/
	// ConsumeMetrics, i.e. concurrent inbound requests — NOT bounded by the
	// sending_queue's num_consumers and not configurable on the exporter; only
	// traces still run on the consumers. At ~1 MB per encoder the pool can hold
	// roughly (concurrent callers x 1 MB) at its peak. sync.Pool itself imposes
	// no cap, but it drops idle entries every ~2 GC cycles, so unused encoders
	// are reclaimed naturally.
	zstdEncoderPool sync.Pool
}

// newDtExporter constructs a DtExporter from the resolved config and settings,
// initializing the async request/response channels used by the delivery
// pipeline. The channels are wired to goroutines later, in start.
func newDtExporter(cfg *Config, params exporter.Settings, telemetryBuilder *metadata.TelemetryBuilder) *DtExporter {
	dtExporter := DtExporter{
		Config:           *cfg,
		Logger:           params.Logger,
		Settings:         params.TelemetrySettings,
		telemetryBuilder: telemetryBuilder,
		id:               params.ID,
	}
	return &dtExporter
}

// start builds the HTTP client and launches the background send/receive
// goroutines. It is registered with exporterhelper.WithStart and runs once
// before the first push.
func (exporter *DtExporter) start(context context.Context, host component.Host) error {
	exporter.Logger.Info("starting Dynatrace exporter")

	nxVersion := fmt.Sprintf("%d.%d.0", nobex.DefaultVersion().Major, nobex.DefaultVersion().Minor)

	clientConfig := &exporter.Config.ClientConfig
	clientConfig.Headers.Set(HeaderNxVersion, configopaque.String(nxVersion))
	clientConfig.Headers.Set(HeaderDtTenant, configopaque.String(exporter.Config.DtTenantUUID))
	clientConfig.Headers.Set("Content-Type", ContentTypeBulk)
	if clientConfig.Endpoint == "" {
		ingestURL := url.URL{
			Scheme: "https",
			Host:   exporter.Config.DtTenantUUID + ".ingest.dynatrace.com",
			Path:   "/v3/birb",
		}
		clientConfig.Endpoint = ingestURL.String()
	}

	httpClient, err := clientConfig.ToClient(context, host.GetExtensions(), exporter.Settings)
	if err != nil {
		return fmt.Errorf("failed to create http client: %w", err)
	}

	exporter.httpClient = httpClient
	exporter.Logger.Debug("created http client", zap.String("endpoint", clientConfig.Endpoint))

	dtTenant, err := tenant.New(exporter.Config.DtTenantUUID)
	if err != nil {
		return fmt.Errorf("failed to create tenant: %w", err)
	}
	exporter.dtTenant = dtTenant
	return nil
}

// acquireIRBWriter constructs a fresh [birb.IRBWriter] for the given domain,
// supplying it with a zstd encoder borrowed from [DtExporter.zstdEncoderPool]
// (or newly constructed when the pool is empty). Returning both the writer
// and the encoder lets [DtExporter.releaseIRBWriter] put the encoder back
// without needing a getter on IRBWriter.
//
// Callers MUST pair every acquire with a deferred [DtExporter.releaseIRBWriter]
// — the encoder is a long-lived resource that will otherwise leak until GC.
func (exporter *DtExporter) acquireIRBWriter(recordType birb.IngestDomainType, fallbackSource string) (*birb.IRBWriter, *zstd.Encoder, error) {
	enc, _ := exporter.zstdEncoderPool.Get().(*zstd.Encoder)
	if enc == nil {
		var err error
		if enc, err = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1)); err != nil {
			return nil, nil, fmt.Errorf("dtedgeprocessingexporter: zstd encoder setup: %w", err)
		}
	}

	md := birb.IngestRecordBatchMetadata{
		RecordType:      recordType,
		Tenant:          exporter.dtTenant,
		IngestSource:    fallbackSource,
		BatchUUID:       birb.RandomUUID(),
		BatchProperties: nil,
	}
	writer, err := birb.NewIRBWriter(md, birb.WithIRBWriterZstdEncoder(enc))
	if err != nil {
		// Return the borrowed encoder to the pool so it isn't lost on error.
		exporter.zstdEncoderPool.Put(enc)
		return nil, nil, err
	}
	return writer, enc, nil
}

// releaseIRBWriter closes writer and returns enc to [DtExporter.zstdEncoderPool]
// for a later [DtExporter.acquireIRBWriter] call. Nil values are ignored (safe
// to defer even when acquire returned an error).
func (exporter *DtExporter) releaseIRBWriter(writer *birb.IRBWriter, enc *zstd.Encoder) {
	if writer != nil {
		if err := writer.Close(); err != nil {
			exporter.Logger.Warn("failed to close irb writer", zap.Error(err))
		}
	}
	if enc == nil {
		return
	}
	// Detach the encoder from the previous IRBWriter's output buffer so
	// the pooled encoder does not prevent the retired writer (and its
	// backing memory) from being garbage-collected while idle.
	enc.Reset(nil)
	exporter.zstdEncoderPool.Put(enc)
}

// convertLogs is the exporterhelper request converter for logs. It runs on the
// receiver goroutine, before the sending queue: each scopeLogs is converted
// into one or more IRB regions (one ingest record per log record) via
// createLogIRB, and the compressed batches become the queued request.
func (exporter *DtExporter) convertLogs(context context.Context, logs plog.Logs) (xexporterhelper.Request, error) {
	irbWriter, enc, err := exporter.acquireIRBWriter(birb.IngestDomainTypeLogsGeneric, fallbackIngestSourceLogs)
	if err != nil {
		return nil, err
	}
	defer exporter.releaseIRBWriter(irbWriter, enc)

	compressedIrbs := make([]birb.CompressedBatch, 0)

	// createLogIRB encodes every record and compresses the batch, so timing the
	// loop covers the whole pdata to IRB conversion. Nothing is recorded unless
	// the conversion both succeeded and produced batches, which keeps partial
	// work and empty payloads out of the histogram.
	conversionStart := time.Now()
	for _, resource := range logs.ResourceLogs().All() {
		resDims := newResourceDimensions(resource.Resource().Attributes(), isReservedLogResourceKey)
		for _, scope := range resource.ScopeLogs().All() {
			batches, err := createLogIRB(irbWriter, exporter.dtTenant, scope, exporter.Config.BPMetadata, resDims)
			if err != nil {
				return nil, consumererror.NewPermanent(err)
			}
			compressedIrbs = append(compressedIrbs, batches...)
		}
	}
	if len(compressedIrbs) > 0 {
		exporter.telemetryBuilder.DtedgeprocessingExportConversionDuration.Record(
			context,
			float64(time.Since(conversionStart).Milliseconds()),
			ingestDomainAttrs(birb.IngestDomainTypeLogsGeneric),
		)
	}

	exporter.reportIrbMetrics(context, compressedIrbs)
	return &irbRequest{batches: compressedIrbs}, nil
}

// convertMetrics is the exporterhelper request converter for metrics.
// For each scope, [isSfmMetric] splits the scope's metrics into two
// slices: matches go to [createSfmMetricIRB]; the rest go to
// [createMetricIRB]. Both share one IRBWriter — each converter
// Resets it before its own Finish. The compressed batches become the queued request.
func (exporter *DtExporter) convertMetrics(context context.Context, metrics pmetric.Metrics) (xexporterhelper.Request, error) {
	// Both converters share one IRBWriter; each Reset rebinds it to
	// its own ingest domain.
	irbWriter, enc, err := exporter.acquireIRBWriter(birb.IngestDomainTypeMetricsGeneric, fallbackIngestSourceMetrics)
	if err != nil {
		return nil, err
	}
	defer exporter.releaseIRBWriter(irbWriter, enc)

	compressedIrbs := make([]birb.CompressedBatch, 0)

	// Timed per domain, not once for the whole loop: a push can contain
	// both generic and SFM batches, and each domain gets its own
	// conversion-duration histogram below.
	conversionDurations := make(map[birb.IngestDomainType]time.Duration, 2)
	for _, resource := range metrics.ResourceMetrics().All() {
		resDims := newResourceDimensions(resource.Resource().Attributes(), isReservedMetricPayloadKey)
		for _, scope := range resource.ScopeMetrics().All() {
			var genericMetrics, sfmMetrics []pmetric.Metric
			for _, metricRecord := range scope.Metrics().All() {
				if isSfmMetric(metricRecord) {
					sfmMetrics = append(sfmMetrics, metricRecord)
				} else {
					genericMetrics = append(genericMetrics, metricRecord)
				}
			}
			scopeAttrs := scope.Scope().Attributes()
			scopeDims := resDims.withScope(scope.Scope())

			if len(genericMetrics) > 0 {
				conversionStart := time.Now()
				genericBatches, err := createMetricIRB(
					irbWriter,
					exporter.dtTenant,
					scopeAttrs,
					genericMetrics,
					exporter.Config.BPMetadata,
					exporter.Logger,
					scopeDims,
					exporter.Config.Metrics.HistogramBuckets,
				)
				conversionDurations[birb.IngestDomainTypeMetricsGeneric] += time.Since(conversionStart)
				if err != nil {
					return nil, consumererror.NewPermanent(err)
				}
				compressedIrbs = append(compressedIrbs, genericBatches...)
			}

			if len(sfmMetrics) > 0 {
				conversionStart := time.Now()
				sfmBatches, err := createSfmMetricIRB(
					irbWriter,
					exporter.dtTenant,
					scopeAttrs,
					sfmMetrics,
					exporter.Config.BPMetadata,
					exporter.Logger,
					scopeDims,
				)
				conversionDurations[birb.IngestDomainTypeMetricsSystemMetrics] += time.Since(conversionStart)
				if err != nil {
					return nil, consumererror.NewPermanent(err)
				}
				compressedIrbs = append(compressedIrbs, sfmBatches...)
			}
		}
	}
	for domain, duration := range conversionDurations {
		exporter.telemetryBuilder.DtedgeprocessingExportConversionDuration.Record(
			context,
			float64(duration.Milliseconds()),
			ingestDomainAttrs(domain),
		)
	}

	exporter.reportIrbMetrics(context, compressedIrbs)
	return &irbRequest{batches: compressedIrbs}, nil
}

// pushTraces is the exporterhelper consumer callback for traces. Delivery is
// not implemented yet, so traces stay on the pdata-queued exporterhelper path;
// switch to a converter + sendRequest once createSpansIRB produces batches.
func (exporter *DtExporter) pushTraces(context context.Context, traces ptrace.Traces) error {
	irbWriter, enc, err := exporter.acquireIRBWriter(birb.IngestDomainTypeSpansGeneric, fallbackIngestSourceTraces)
	if err != nil {
		return err
	}
	defer exporter.releaseIRBWriter(irbWriter, enc)

	compressedIrbs := make([]birb.CompressedBatch, 0)

	for _, resource := range traces.ResourceSpans().All() {
		for _, scope := range resource.ScopeSpans().All() {
			batches, err := createSpansIRB(irbWriter, exporter.dtTenant, scope)
			if nil != err {
				return consumererror.NewPermanent(err)
			}
			compressedIrbs = append(compressedIrbs, batches...)
		}
	}

	exporter.reportIrbMetrics(context, compressedIrbs)
	return exporter.createBulkAndSend(context, compressedIrbs, 0)
}

// sendRequest is the exporterhelper request consumer: it runs on a queue
// consumer goroutine and ships the already-compressed batches.
func (exporter *DtExporter) sendRequest(context context.Context, req xexporterhelper.Request) error {
	r, ok := req.(*irbRequest)
	if !ok {
		return consumererror.NewPermanent(fmt.Errorf("unexpected request type %T", req))
	}
	return exporter.createBulkAndSend(context, r.batches, 0)
}

func (exporter *DtExporter) reportIrbMetrics(context context.Context, compressedIrbs []birb.CompressedBatch) {
	// Recorded per batch, before the bulk is written: this measures what the
	// conversion produced, independently of whether delivery later succeeds.
	for _, batch := range compressedIrbs {
		dims := ingestDomainAttrs(batch.IngestDomainType)
		exporter.telemetryBuilder.DtedgeprocessingExportBatchUncompressedSize.Record(
			context,
			int64(batch.UncompressedLength),
			dims,
		)
		exporter.telemetryBuilder.DtedgeprocessingExportBatchCompressedSize.Record(
			context,
			int64(len(batch.IRBBytes)),
			dims,
		)
	}
}

// createBulkAndSend bundles the compressed IRBs into a single bulk and ships
// it. An empty batch produces nothing worth sending, so no request is made.
func (exporter *DtExporter) createBulkAndSend(context context.Context, compressedIrbs []birb.CompressedBatch, birbsSent int) error {
	if len(compressedIrbs) == 0 {
		return nil
	}

	cutoff := bulkCutoff(compressedIrbs)
	if cutoff < len(compressedIrbs) {
		exporter.Logger.Info(
			"splitting bulk",
			zap.Int("currentBirbIRBs", cutoff),
			zap.Int("totalIRBs", len(compressedIrbs)),
		)
	}

	err := exporter.writeBIRBAndSend(context, compressedIrbs[:cutoff])
	if err != nil { // error sending BIRB
		if birbsSent > 0 {
			// if we already successfully sent a previous BIRBs we try to send the next IRBs too and only log failures
			exporter.Logger.Warn("failed to send birb", zap.Error(err))
		} else {
			// if this was BIRB nr 0 then we immediately abort, return the error, and let Bindplane do a full retry
			return err
		}
	}

	// continue with the remaining IRBs
	return exporter.createBulkAndSend(context, compressedIrbs[cutoff:], birbsSent+1)
}

func (exporter *DtExporter) writeBIRBAndSend(context context.Context, compressedIrbs []birb.CompressedBatch) error {
	bulk, err := birb.WriteBulk(compressedIrbs, birb.WriteWithLogger(exporter.Logger))
	if err != nil {
		return err
	}
	if err := exporter.sendBIRB(context, bulk); err != nil {
		return err
	}
	// Only bulks the tenant accepted are counted. A failed first bulk aborts the
	// export before anything is recorded, so a retry never double counts.
	for _, batch := range compressedIrbs {
		attrs := metric.WithAttributes(
			ingestDomainKV(batch.IngestDomainType),
			attribute.String("exporter", exporter.id.String()),
			attribute.String("exporter_type", exporter.id.Type().String()),
			attribute.String("dt.tenant.uuid", exporter.Config.DtTenantUUID),
		)
		exporter.telemetryBuilder.ExporterRawBytes.Add(
			context,
			int64(batch.UncompressedLength),
			attrs,
		)
	}
	return nil
}

// sendBIRB POSTs a single encoded bulk to the tenant's ingest endpoint and
// interprets the response: 202 is success, other 2xx are logged as unexpected
// successes, 4xx are wrapped as permanent consumer errors (no retry), and 5xx
// trigger a throttle-retry using the configured initial back-off interval.
func (exporter *DtExporter) sendBIRB(context context.Context, bulk *birb.EncodedBulk) error {
	exporter.Logger.Info(
		"sending bulk",
		zap.Any("uuid", bulk.BulkUUID()),
		zap.String("URL", exporter.Config.ClientConfig.Endpoint),
		zap.Any("Header", exporter.Config.ClientConfig.Headers),
	)

	request, err := http.NewRequestWithContext(
		context,
		http.MethodPost,
		exporter.Config.ClientConfig.Endpoint,
		bulk,
	)
	if err != nil {
		exporter.Logger.Error("failed to create request", zap.Error(err))
		return consumererror.NewRetryableError(err)
	}
	// Set Content-Length explicitly so the transport sends the request with a
	// Content-Length header instead of falling back to Transfer-Encoding: chunked
	// (EncodedBulk isn't one of net/http's auto-length-detected reader types).
	request.ContentLength = bulk.Size()
	request.Header.Set("Content-Type", ContentTypeBulk)

	response, err := exporter.httpClient.Do(request)
	if err != nil {
		exporter.Logger.Error("failed to send birb", zap.Error(err))
		return consumererror.NewRetryableError(err)
	}

	defer func(Body io.ReadCloser) {
		err := Body.Close()
		if err != nil {
			exporter.Logger.Error("failed to close body", zap.Error(err))
		}
	}(response.Body)

	statusCode := response.StatusCode

	if statusCode == 202 {
		return nil
	}

	if statusCode >= 200 && statusCode < 300 {
		exporter.Logger.Warn("received unexpected success status code", zap.Int("statusCode", statusCode))
		return nil
	}

	message := fmt.Sprintf("received status code: %s", response.Status)
	exporter.Logger.Warn(message, zap.String("response", readResponseBody(response)))

	if statusCode >= 400 && statusCode < 500 {
		return consumererror.NewPermanent(errors.New(message))
	}
	return exporterhelper.NewThrottleRetry(errors.New(message), exporter.Config.BackOffConfig.InitialInterval)
}

// readResponseBody reads 1 KiB of the HTTP response for logging purposes. Larger responses will be ignored.
func readResponseBody(response *http.Response) string {
	responseText := strings.Builder{}
	_, _ = io.Copy(&responseText, io.LimitReader(response.Body, 1024))
	return responseText.String()
}

// shutdown stops the background goroutines and releases the HTTP client. It is
// registered with exporterhelper.WithShutdown and is safe to call even if start
// never ran.
func (exporter *DtExporter) shutdown(_ context.Context) error {
	exporter.Logger.Info("shutting down exporter")
	if exporter.httpClient != nil {
		exporter.httpClient.CloseIdleConnections()
	}
	// Drain the zstd-encoder pool and close every encoder we got back.
	for {
		pooled := exporter.zstdEncoderPool.Get()
		if pooled == nil {
			break
		}
		enc := pooled.(*zstd.Encoder)
		if err := enc.Close(); err != nil {
			exporter.Logger.Warn("failed to close pooled zstd encoder", zap.Error(err))
		}
	}
	if exporter.telemetryBuilder != nil {
		exporter.telemetryBuilder.Shutdown()
		exporter.telemetryBuilder = nil
	}
	exporter.Logger.Info("exporter shutdown complete")
	return nil
}
