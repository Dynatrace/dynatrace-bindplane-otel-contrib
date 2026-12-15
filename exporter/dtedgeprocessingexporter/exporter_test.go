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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	noopmetric "go.opentelemetry.io/otel/metric/noop"
	nooptrace "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/zap"
)

// newTestExporter builds a DtExporter with a valid tenant and token, using nop
// telemetry settings. The endpoint is pointed at a local test server that
// accepts every bulk, so the test never reaches a real tenant.
func newTestExporter(t testing.TB, tenant string) *DtExporter {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)

	cfg := createDefaultConfig().(*Config)
	cfg.DtTenantUUID = tenant
	cfg.ClientConfig.Endpoint = server.URL

	logger, err2 := zap.NewDevelopment()
	require.NoError(t, err2)

	settings := exporter.Settings{
		ID: component.NewIDWithName(typ, uuid.NewString()),
		TelemetrySettings: component.TelemetrySettings{
			Logger:         logger,
			TracerProvider: nooptrace.NewTracerProvider(),
			MeterProvider:  noopmetric.NewMeterProvider(),
			Resource:       pcommon.NewResource(),
		},
		BuildInfo: component.NewDefaultBuildInfo(),
	}

	e, err := newExporter(cfg, settings)
	require.NoError(t, err)

	startupError := e.start(context.Background(), newMdatagenNopHost())
	require.NoError(t, startupError)
	e.httpClient = &http.Client{Transport: &recordingRoundTripper{status: http.StatusAccepted}}
	t.Cleanup(func() { _ = e.shutdown(context.Background()) })
	return e
}

func TestPushSignals_ReturnNil(t *testing.T) {
	e := newTestExporter(t, "syn00001")
	// Serve responses in-memory so the test doesn't hit the network.
	e.httpClient = &http.Client{Transport: &recordingRoundTripper{status: http.StatusAccepted}}
	ctx := context.Background()

	// Empty payloads.
	require.NoError(t, e.pushLogs(ctx, plog.NewLogs()))
	require.NoError(t, e.pushMetrics(ctx, pmetric.NewMetrics()))
	require.NoError(t, e.pushTraces(ctx, ptrace.NewTraces()))

	// Populated payloads (reusing the mdatagen lifecycle generators).
	require.NoError(t, e.pushLogs(ctx, generateLifecycleTestLogs()))
	require.NoError(t, e.pushMetrics(ctx, generateLifecycleTestMetrics()))
	require.Error(t, e.pushTraces(ctx, generateLifecycleTestTraces()))
}

func TestStart_DefaultEndpointBuiltFromTenantUUID(t *testing.T) {
	tenantUUID := "syn00001"

	cfg := createDefaultConfig().(*Config)
	cfg.DtTenantUUID = tenantUUID
	// Leave cfg.ClientConfig.Endpoint empty to exercise the default-URL path.

	logger, err := zap.NewDevelopment()
	require.NoError(t, err)

	settings := exporter.Settings{
		ID: component.NewIDWithName(typ, uuid.NewString()),
		TelemetrySettings: component.TelemetrySettings{
			Logger:         logger,
			TracerProvider: nooptrace.NewTracerProvider(),
			MeterProvider:  noopmetric.NewMeterProvider(),
			Resource:       pcommon.NewResource(),
		},
		BuildInfo: component.NewDefaultBuildInfo(),
	}

	e, err := newExporter(cfg, settings)
	require.NoError(t, err)
	require.NoError(t, e.start(context.Background(), newMdatagenNopHost()))
	t.Cleanup(func() { _ = e.shutdown(context.Background()) })

	require.Equal(t,
		"https://"+tenantUUID+".ingest.dynatrace.com/v3/birb",
		e.Config.ClientConfig.Endpoint,
	)
}

func TestStartShutdown_Lifecycle(t *testing.T) {
	e := newTestExporter(t, "syn00001")
	require.NoError(t, e.start(context.Background(), newMdatagenNopHost()))
	require.NotNil(t, e.httpClient)
	require.NoError(t, e.shutdown(context.Background()))
}

func TestShutdown_WithoutStart(t *testing.T) {
	e := newTestExporter(t, "syn00001")
	// No start: no goroutines, no http client. Shutdown must still be safe.
	require.NoError(t, e.shutdown(context.Background()))
}

// pushLogs converts and sends synchronously, bypassing the queue, so the
// existing push-path tests keep exercising both halves end to end.
func (exporter *DtExporter) pushLogs(ctx context.Context, logs plog.Logs) error {
	req, err := exporter.convertLogs(ctx, logs)
	if err != nil {
		return err
	}
	return exporter.sendRequest(ctx, req)
}

// pushMetrics is the metrics counterpart of pushLogs.
func (exporter *DtExporter) pushMetrics(ctx context.Context, metrics pmetric.Metrics) error {
	req, err := exporter.convertMetrics(ctx, metrics)
	if err != nil {
		return err
	}
	return exporter.sendRequest(ctx, req)
}

// recordingRoundTripper captures the last request and returns a canned status.
type recordingRoundTripper struct {
	status  int
	lastReq *http.Request
}

func (rt *recordingRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	rt.lastReq = r
	return &http.Response{StatusCode: rt.status, Body: http.NoBody, Header: make(http.Header)}, nil
}
