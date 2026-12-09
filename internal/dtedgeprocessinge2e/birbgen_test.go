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

package e2e

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receivertest"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/dtedgeprocessinge2e/gen"

	dtreceiver "github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/dtedgeprocessingreceiver"
)

// startSinkReceiver starts one receiver instance wired into both a logs and a
// metrics sink, and returns its BIRB URL.
func startSinkReceiver(t *testing.T) (string, *consumertest.LogsSink, *consumertest.MetricsSink) {
	t.Helper()

	l, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	factory := dtreceiver.NewFactory()
	cfg := factory.CreateDefaultConfig().(*dtreceiver.Config)
	cfg.ServerConfig.NetAddr.Endpoint = addr
	cfg.TenantUUID = tenantUUID
	settings := receivertest.NewNopSettings(factory.Type())

	logs, metrics := new(consumertest.LogsSink), new(consumertest.MetricsSink)
	// Both signals share one receiver (and one listener) per config.
	logsReceiver, err := factory.CreateLogs(t.Context(), settings, cfg, logs)
	require.NoError(t, err)
	_, err = factory.CreateMetrics(t.Context(), settings, cfg, metrics)
	require.NoError(t, err)
	require.NoError(t, logsReceiver.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { _ = logsReceiver.Shutdown(context.Background()) })

	return fmt.Sprintf("http://%s%s", addr, birbURLPath), logs, metrics
}

func postGenerated(t *testing.T, url string, opts gen.Options) {
	t.Helper()
	body, err := gen.Generate(opts)
	require.NoError(t, err)
	code, err := gen.Post(t.Context(), http.DefaultClient, url, body, opts.Checksum)
	require.NoError(t, err)
	require.Equal(t, http.StatusAccepted, code)
}

func TestBirbgen_LogsDecodeIntoLogRecords(t *testing.T) {
	url, logs, _ := startSinkReceiver(t)
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	postGenerated(t, url, gen.Options{
		Type:          gen.Logs,
		Tenants:       []string{tenantUUID},
		IRBsPerTenant: 2,
		RecordsPerIRB: 5,
		Start:         start,
		Checksum:      birb.ChecksumCRC32C,
	})

	// The receiver merges the IRBs of a bulk into one ConsumeLogs (the default
	// max_merge_bytes is far above this payload), each IRB in its own resource.
	// No record may be skipped for a missing or mistyped mandatory field.
	require.Len(t, logs.AllLogs(), 1)
	require.Equal(t, 10, logs.LogRecordCount())
	resources := logs.AllLogs()[0].ResourceLogs()
	require.Equal(t, 2, resources.Len(), "one resource per IRB")

	record := resources.At(1).ScopeLogs().At(0).LogRecords().At(4)
	require.Equal(t, start, record.Timestamp().AsTime(), "the last record carries -start")
	require.NotEmpty(t, record.Body().Str())
	require.NotEmpty(t, record.SeverityText())
	require.False(t, record.TraceID().IsEmpty())
	require.False(t, record.SpanID().IsEmpty())
}

func TestBirbgen_MetricsDecodeIntoHistogramPoints(t *testing.T) {
	url, _, metrics := startSinkReceiver(t)

	postGenerated(t, url, gen.Options{
		Type:          gen.Metrics,
		Tenants:       []string{tenantUUID},
		RecordsPerIRB: 6,
		MetricNames:   []string{"a.metric", "b.metric"},
	})

	require.Len(t, metrics.AllMetrics(), 1)
	require.Equal(t, 6, metrics.DataPointCount(), "no record may be dropped as malformed")

	scope := metrics.AllMetrics()[0].ResourceMetrics().At(0).ScopeMetrics().At(0)
	require.Equal(t, 2, scope.Metrics().Len())
	for i := range scope.Metrics().Len() {
		m := scope.Metrics().At(i)
		require.Equal(t, pmetric.MetricTypeHistogram, m.Type(), m.Name())
		require.Equal(t, 3, m.Histogram().DataPoints().Len(), m.Name())
	}
}

func TestBirbgen_ForeignTenantIRBsAreRejected(t *testing.T) {
	url, logs, _ := startSinkReceiver(t)

	postGenerated(t, url, gen.Options{
		Type:          gen.Logs,
		Tenants:       []string{tenantUUID, "syn99999"},
		RecordsPerIRB: 3,
	})

	require.Len(t, logs.AllLogs(), 1, "only the receiver's own tenant is forwarded")
	require.Equal(t, 3, logs.LogRecordCount())
}
