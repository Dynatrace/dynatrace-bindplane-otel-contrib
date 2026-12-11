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
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/dtedgeprocessingreceiver/internal/metadata"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/dtedgeprocessingreceiver/internal/metadatatest"
)

// These are integration tests: they drive the full decode path (processBirb /
// decodeIRB over a real BIRB fixture) and assert the metrics that come out. The
// per-batch size recording is unit-tested with controlled inputs in receiver_test.go
// (TestRecordBatchSizes); here we verify the recording is wired into the decode flow
// and reacts to the tenant and domain branches.

// logsFixture is a birbgen-generated logs BIRB (tenant fixtureTenant) with three
// logs::generic IRBs of 50 records each (see testdata/birb/README.md).
const logsFixture = "logs/synthetic-logs.birb"

const (
	metricRequestSize  = "otelcol_dtedgeprocessing_receive_request_size"
	metricCompressed   = "otelcol_dtedgeprocessing_receive_batch_compressed_size"
	metricUncompressed = "otelcol_dtedgeprocessing_receive_batch_uncompressed_size"
	metricDuration     = "otelcol_dtedgeprocessing_receive_batch_deserialization_duration"
)

// logsDomain is the expected dimension set for a logs::generic IRB.
var logsDomain = attribute.NewSet(
	attribute.String("configuration", "logs"),
)

// newReceiverWithTelemetry builds a receiver whose TelemetryBuilder and ObsReport
// both record into tt, so all emitted metrics can be inspected.
func newReceiverWithTelemetry(t *testing.T, tenantUUID string, tt *componenttest.Telemetry) *BirbReceiver {
	t.Helper()
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	cfg.ServerConfig.NetAddr.Endpoint = "localhost:0"
	cfg.TenantUUID = tenantUUID

	set := metadatatest.NewSettings(tt)
	tb, err := metadata.NewTelemetryBuilder(set.TelemetrySettings)
	require.NoError(t, err)

	obsReport, err := receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
		ReceiverID:             set.ID,
		Transport:              "http",
		ReceiverCreateSettings: set,
	})
	require.NoError(t, err)

	return &BirbReceiver{
		cfg:              cfg,
		logsConsumer:     &TestConsumer{},
		settings:         set.TelemetrySettings,
		telemetryBuilder: tb,
		obsReport:        obsReport,
	}
}

// readFixtureBulk reads the three-IRB logs fixture and its decoded bulk, for
// tests that feed a real TOC entry to decodeIRB directly.
func readFixtureBulk(t *testing.T) ([]byte, *birb.BulkOfIngestRecordBatch) {
	t.Helper()
	data := readFixture(t, logsFixture)
	bulk, err := birb.ReadBulk(data, birb.WithChecksum(birb.ChecksumNone))
	require.NoError(t, err)
	require.NotEmpty(t, bulk.TOC.Entries)
	return data, bulk
}

func newTelemetry(t *testing.T) *componenttest.Telemetry {
	t.Helper()
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })
	return tt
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

// requireMetricNotRecorded asserts a metric produced no data points (either
// absent entirely, or present with no observations).
func requireMetricNotRecorded(t *testing.T, tt *componenttest.Telemetry, name string) {
	t.Helper()
	m, err := tt.GetMetric(name)
	if err != nil {
		return
	}
	switch d := m.Data.(type) {
	case metricdata.Histogram[int64]:
		require.Empty(t, d.DataPoints, "%s should not be recorded", name)
	case metricdata.Histogram[float64]:
		require.Empty(t, d.DataPoints, "%s should not be recorded", name)
	default:
		t.Fatalf("unexpected data type for %s", name)
	}
}

// TestProcessBirbEmitsAllMetrics: decoding a real BIRB wires all four metrics.
// request_size is emitted once with no dimensions; the three per-batch metrics are
// emitted once per batch (the fixture has 3) tagged with the logs domain. Values
// are covered by the unit tests, so this asserts presence, counts and dimensions.
func TestProcessBirbEmitsAllMetrics(t *testing.T) {
	data, _ := readFixtureBulk(t)
	tt := newTelemetry(t)

	r := newReceiverWithTelemetry(t, fixtureTenant, tt)
	r.processBirb(context.Background(), data, birb.ChecksumNone)

	birbSize := intHistogramDP(t, tt, metricRequestSize)
	require.Equal(t, uint64(1), birbSize.Count)
	require.Empty(t, birbSize.Attributes.ToSlice())

	for _, name := range []string{metricCompressed, metricUncompressed} {
		dp := intHistogramDP(t, tt, name)
		require.Equal(t, uint64(3), dp.Count, name)
		require.Equal(t, logsDomain.ToSlice(), dp.Attributes.ToSlice(), name)
	}

	m, err := tt.GetMetric(metricDuration)
	require.NoError(t, err)
	dur, ok := m.Data.(metricdata.Histogram[float64])
	require.True(t, ok, "%s is not a float64 histogram", metricDuration)
	require.Len(t, dur.DataPoints, 1)
	require.Equal(t, uint64(3), dur.DataPoints[0].Count)
	require.Equal(t, logsDomain.ToSlice(), dur.DataPoints[0].Attributes.ToSlice())
}

// TestProcessBirbWrongTenantSkipsPerIRBMetrics: an IRB from a non-matching tenant
// is rejected, so request_size is still recorded (before the tenant check) but the
// per-batch metrics are not.
func TestProcessBirbWrongTenantSkipsPerIRBMetrics(t *testing.T) {
	data, _ := readFixtureBulk(t)
	tt := newTelemetry(t)

	r := newReceiverWithTelemetry(t, "othertenant", tt)
	r.processBirb(context.Background(), data, birb.ChecksumNone)

	require.Equal(t, uint64(1), intHistogramDP(t, tt, metricRequestSize).Count)
	requireMetricNotRecorded(t, tt, metricCompressed)
	requireMetricNotRecorded(t, tt, metricUncompressed)
	requireMetricNotRecorded(t, tt, metricDuration)
}

// TestProcessBirbEmitsAcceptedLogRecords: processing a valid BIRB increments
// the standard otelcol_receiver_accepted_log_records counter.
func TestProcessBirbEmitsAcceptedLogRecords(t *testing.T) {
	data, _ := readFixtureBulk(t)
	tt := newTelemetry(t)

	r := newReceiverWithTelemetry(t, fixtureTenant, tt)
	r.processBirb(context.Background(), data, birb.ChecksumNone)

	m, err := tt.GetMetric("otelcol_receiver_accepted_log_records")
	require.NoError(t, err)
	sum, ok := m.Data.(metricdata.Sum[int64])
	require.True(t, ok, "otelcol_receiver_accepted_log_records is not a Sum[int64]")
	require.Len(t, sum.DataPoints, 1)
	require.Positive(t, sum.DataPoints[0].Value)
}

// TestProcessBirbEmitsRefusedLogRecords: when the downstream consumer returns an
// error, the standard otelcol_receiver_refused_log_records counter increments.
func TestProcessBirbEmitsRefusedLogRecords(t *testing.T) {
	data, _ := readFixtureBulk(t)
	tt := newTelemetry(t)

	r := newReceiverWithTelemetry(t, fixtureTenant, tt)
	r.logsConsumer = consumertest.NewErr(errors.New("consume failed"))
	r.processBirb(context.Background(), data, birb.ChecksumNone)

	m, err := tt.GetMetric("otelcol_receiver_refused_log_records")
	require.NoError(t, err)
	sum, ok := m.Data.(metricdata.Sum[int64])
	require.True(t, ok, "otelcol_receiver_refused_log_records is not a Sum[int64]")
	require.Len(t, sum.DataPoints, 1)
	require.Positive(t, sum.DataPoints[0].Value)
}

// TestDecodeIRBUnsupportedDomainSkipsDuration: a non-logs IRB still records the
// sizes (read before the domain check, tagged with that domain) but not the
// processing duration, and returns an error.
func TestDecodeIRBUnsupportedDomainSkipsDuration(t *testing.T) {
	_, bulk := readFixtureBulk(t)
	entry := bulk.TOC.Entries[0]
	tt := newTelemetry(t)

	r := newReceiverWithTelemetry(t, fixtureTenant, tt)
	_, err := r.decodeIRB(context.Background(), entry.NumberOfRecords, birb.IngestDomainTypeMetricsGeneric, entry, bulk)
	require.Error(t, err)

	metricsDomain := attribute.NewSet(
		attribute.String("configuration", "metrics"),
	)
	comp := intHistogramDP(t, tt, metricCompressed)
	require.Equal(t, metricsDomain.ToSlice(), comp.Attributes.ToSlice())
	unc := intHistogramDP(t, tt, metricUncompressed)
	require.Equal(t, metricsDomain.ToSlice(), unc.Attributes.ToSlice())
	requireMetricNotRecorded(t, tt, metricDuration)
}
