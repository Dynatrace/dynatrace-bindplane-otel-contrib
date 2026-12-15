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
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/exporter/dtedgeprocessingexporter/internal/metadata"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const (
	metricHTTPClientRequestDuration = "http.client.request.duration"

	metricExportUncompressed = "otelcol_dtedgeprocessing_export_batch_uncompressed_size"
	metricExportCompressed   = "otelcol_dtedgeprocessing_export_batch_compressed_size"
	metricExportConversion   = "otelcol_dtedgeprocessing_export_conversion_duration"
)

var logsDomain = attribute.NewSet(
	attribute.String("configuration", "logs"),
)

// newExporterWithTelemetry builds a DtExporter whose TelemetryBuilder records
// into tt, with the HTTP client stubbed out so no request leaves the process.
func newExporterWithTelemetry(t *testing.T, tt *componenttest.Telemetry) *DtExporter {
	t.Helper()

	cfg := createDefaultConfig().(*Config)
	cfg.DtTenantUUID = "syn00001"

	settings := tt.NewTelemetrySettings()
	tb, err := metadata.NewTelemetryBuilder(settings)
	require.NoError(t, err)

	e := newDtExporter(cfg, exporter.Settings{
		ID:                component.NewIDWithName(typ, uuid.NewString()),
		TelemetrySettings: settings,
		BuildInfo:         component.NewDefaultBuildInfo(),
	}, tb)

	require.NoError(t, e.start(context.Background(), newMdatagenNopHost()))
	e.httpClient = &http.Client{Transport: &recordingRoundTripper{status: http.StatusAccepted}}
	t.Cleanup(func() { _ = e.shutdown(context.Background()) })

	return e
}

// buildLogsExporter wires a logs exporter through exporterhelper exactly like the
// factory does, but with the caller's push function and telemetry recorded into tt.
func buildLogsExporter(t *testing.T, tt *componenttest.Telemetry, cfg *Config, push func(context.Context, plog.Logs) error) exporter.Logs {
	t.Helper()
	set := exportertest.NewNopSettings(typ)
	set.TelemetrySettings = tt.NewTelemetrySettings()
	le, err := exporterhelper.NewLogs(
		context.Background(),
		set,
		cfg,
		push,
		exporterhelper.WithCapabilities(cfg.Capabilities()),
		exporterhelper.WithTimeout(cfg.TimeoutConfig),
		exporterhelper.WithRetry(cfg.BackOffConfig),
		exporterhelper.WithQueue(cfg.QueueBatchConfig),
	)
	require.NoError(t, err)
	return le
}

// intHistogramDP returns the single data point of an int64 histogram metric.
func intHistogramDP(t *testing.T, tt *componenttest.Telemetry, name string) metricdata.HistogramDataPoint[int64] {
	t.Helper()
	m, err := tt.GetMetric(name)
	require.NoError(t, err, "%s not recorded", name)
	h, ok := m.Data.(metricdata.Histogram[int64])
	require.True(t, ok, "%s is not an int64 histogram", name)
	require.Len(t, h.DataPoints, 1, "%s data points", name)
	return h.DataPoints[0]
}

// logAllMetrics dumps every captured metric name and scope (visible with -v).
func logAllMetrics(t *testing.T, tt *componenttest.Telemetry) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, tt.Reader.Collect(context.Background(), &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			t.Logf("captured metric: %-40s (scope %s, unit %q)", m.Name, sm.Scope.Name, m.Unit)
		}
	}
}

func requireMetricPresent(t *testing.T, tt *componenttest.Telemetry, name string) {
	t.Helper()
	_, err := tt.GetMetric(name)
	require.NoError(t, err, "expected metric %s to be recorded", name)
}

func requireMetricAbsent(t *testing.T, tt *componenttest.Telemetry, name string) {
	t.Helper()
	_, err := tt.GetMetric(name)
	require.Error(t, err, "expected metric %s to be absent", name)
}

func requireNoMetricMatching(t *testing.T, tt *componenttest.Telemetry, substr string) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, tt.Reader.Collect(context.Background(), &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			require.NotContains(t, m.Name, substr,
				"unexpected metric %q matching %q: exporterhelper may have gained one, revisit METRICS.md", m.Name, substr)
		}
	}
}

// TestBuiltinHTTPClientMetric proves the free otelhttp client metric fires.
func TestBuiltinHTTPClientMetric(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })

	clientConfig := confighttp.ClientConfig{
		Endpoint: srv.URL,
		Headers: configopaque.MapList{
			{Name: HeaderNxVersion, Value: configopaque.String("1.0")},
		},
	}
	client, err := clientConfig.ToClient(context.Background(), nil, tt.NewTelemetrySettings())
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL, http.NoBody)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusAccepted, resp.StatusCode)

	logAllMetrics(t, tt)

	m, err := tt.GetMetric(metricHTTPClientRequestDuration)
	require.NoError(t, err, "otelhttp client metric should be recorded")

	hist, ok := m.Data.(metricdata.Histogram[float64])
	require.True(t, ok, "%s should be a float64 histogram", metricHTTPClientRequestDuration)
	require.Len(t, hist.DataPoints, 1)

	dp := hist.DataPoints[0]
	require.Equal(t, uint64(1), dp.Count)

	statusCode, present := dp.Attributes.Value("http.response.status_code")
	require.True(t, present, "status code attribute present")
	require.Equal(t, int64(http.StatusAccepted), statusCode.AsInt64())
}

// TestExporterhelperMetrics_SuccessPath: a successful push emits queue and sent metrics.
func TestExporterhelperMetrics_SuccessPath(t *testing.T) {
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })

	cfg := createDefaultConfig().(*Config)
	cfg.DtTenantUUID = "syn00001"

	le := buildLogsExporter(t, tt, cfg, func(_ context.Context, _ plog.Logs) error {
		return nil
	})

	require.NoError(t, le.Start(context.Background(), newMdatagenNopHost()))
	require.NoError(t, le.ConsumeLogs(context.Background(), generateLifecycleTestLogs()))

	t.Log("--- metrics while running ---")
	logAllMetrics(t, tt)
	requireMetricPresent(t, tt, "otelcol_exporter_queue_capacity")
	requireMetricPresent(t, tt, "otelcol_exporter_queue_size")

	require.NoError(t, le.Shutdown(context.Background()))
	requireMetricPresent(t, tt, "otelcol_exporter_sent_log_records")
}

// TestExporterhelperMetrics_FailurePath: retryable failures exhaust into send_failed;
// permanent errors are not retried.
func TestExporterhelperMetrics_FailurePath(t *testing.T) {
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })

	cfg := createDefaultConfig().(*Config)
	cfg.DtTenantUUID = "syn00001"
	cfg.BackOffConfig = configretry.BackOffConfig{
		Enabled:         true,
		InitialInterval: time.Millisecond,
		MaxInterval:     time.Millisecond,
		Multiplier:      1,
		MaxElapsedTime:  500 * time.Millisecond,
	}
	cfg.QueueBatchConfig = configoptional.None[exporterhelper.QueueBatchConfig]()

	var attempts int
	le := buildLogsExporter(t, tt, cfg, func(_ context.Context, _ plog.Logs) error {
		attempts++
		return errors.New("simulated delivery failure")
	})

	require.NoError(t, le.Start(context.Background(), newMdatagenNopHost()))
	err := le.ConsumeLogs(context.Background(), generateLifecycleTestLogs())
	require.Error(t, err)
	require.NoError(t, le.Shutdown(context.Background()))

	t.Logf("push attempts (initial + retries): %d", attempts)
	logAllMetrics(t, tt)

	require.Greater(t, attempts, 1, "retry actually happened")
	requireMetricPresent(t, tt, "otelcol_exporter_send_failed_log_records")

	// No retry count metric exists in exporterhelper; if a future version adds one
	// this fires so we can update METRICS.md.
	requireNoMetricMatching(t, tt, "retr")

	// Permanent errors must not be retried.
	tt2 := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt2.Shutdown(context.Background())) })
	var permAttempts int
	lp := buildLogsExporter(t, tt2, cfg, func(_ context.Context, _ plog.Logs) error {
		permAttempts++
		return consumererror.NewPermanent(errors.New("permanent"))
	})
	require.NoError(t, lp.Start(context.Background(), newMdatagenNopHost()))
	require.Error(t, lp.ConsumeLogs(context.Background(), generateLifecycleTestLogs()))
	require.NoError(t, lp.Shutdown(context.Background()))
	require.Equal(t, 1, permAttempts, "permanent error must not be retried")
}

// TestPushLogsRecordsBatchSizes: converting logs records one observation per
// produced IRB batch on both size metrics, tagged with the logs domain.
func TestPushLogsRecordsBatchSizes(t *testing.T) {
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })

	e := newExporterWithTelemetry(t, tt)
	require.NoError(t, e.pushLogs(context.Background(), generateLifecycleTestLogs()))

	for _, name := range []string{metricExportUncompressed, metricExportCompressed} {
		dp := intHistogramDP(t, tt, name)
		require.Equal(t, uint64(1), dp.Count, "%s: one batch expected from the fixture", name)
		require.Equal(t, logsDomain.ToSlice(), dp.Attributes.ToSlice(), name)
		require.Positive(t, dp.Sum, "%s must be non-zero", name)
	}
}

// TestPushLogsRecordsConversionDuration: the conversion timer fires once per
// export callback, tagged with the logs domain.
func TestPushLogsRecordsConversionDuration(t *testing.T) {
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })

	e := newExporterWithTelemetry(t, tt)
	require.NoError(t, e.pushLogs(context.Background(), generateLifecycleTestLogs()))

	m, err := tt.GetMetric(metricExportConversion)
	require.NoError(t, err)
	h, ok := m.Data.(metricdata.Histogram[float64])
	require.True(t, ok, "conversion duration must be a float64 histogram")
	require.Len(t, h.DataPoints, 1)
	require.Equal(t, uint64(1), h.DataPoints[0].Count, "one observation per push")
	require.GreaterOrEqual(t, h.DataPoints[0].Sum, 0.0, "conversion duration must be non-negative")
	require.Equal(t, logsDomain.ToSlice(), h.DataPoints[0].Attributes.ToSlice())
}

// TestCompressedSmallerThanUncompressed guards the field pairing: mixing up the
// two values shows up as a ratio of 1.
func TestCompressedSmallerThanUncompressed(t *testing.T) {
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })

	e := newExporterWithTelemetry(t, tt)
	require.NoError(t, e.pushLogs(context.Background(), generateLifecycleTestLogs()))

	uncompressed := intHistogramDP(t, tt, metricExportUncompressed)
	compressed := intHistogramDP(t, tt, metricExportCompressed)
	require.Less(t, compressed.Sum, uncompressed.Sum,
		"compressed batch must be smaller than its uncompressed input")
}

// TestPushLogsEmptyRecordsNothing: an empty payload produces no batches so
// neither size metric nor the timer should record an observation.
func TestPushLogsEmptyRecordsNothing(t *testing.T) {
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })

	e := newExporterWithTelemetry(t, tt)
	require.NoError(t, e.pushLogs(context.Background(), plog.NewLogs()))

	for _, name := range []string{metricExportUncompressed, metricExportCompressed} {
		m, err := tt.GetMetric(name)
		if err != nil {
			continue
		}
		h, ok := m.Data.(metricdata.Histogram[int64])
		require.True(t, ok, name)
		require.Empty(t, h.DataPoints, "%s: no batches, so nothing to record", name)
	}

	if m, err := tt.GetMetric(metricExportConversion); err == nil {
		h, ok := m.Data.(metricdata.Histogram[float64])
		require.True(t, ok)
		require.Empty(t, h.DataPoints, "no batches, so nothing to time")
	}
}
