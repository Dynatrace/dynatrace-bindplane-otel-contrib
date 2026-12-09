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
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"
)

// scopeMetricsAsSlice materializes a scope's MetricSlice into a
// []pmetric.Metric — the shape pushMetrics builds per scope before
// handing off to createMetricIRB / createSfmMetricIRB.
func scopeMetricsAsSlice(sm pmetric.ScopeMetrics) []pmetric.Metric {
	metrics := sm.Metrics()
	out := make([]pmetric.Metric, 0, metrics.Len())
	for _, m := range metrics.All() {
		out = append(out, m)
	}
	return out
}

func TestScopeMetricsToBatches_GaugeRoundTrip(t *testing.T) {
	ts := time.Date(2026, 7, 29, 10, 0, 0, 0, time.UTC)

	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("myapp.temperature")
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(ts))
	dp.SetDoubleValue(21.5)
	dp.Attributes().PutStr("host.name", "fixture-host-0")
	dp.Attributes().PutEmptyMap(DtSystemRecordMetadata).PutStr("dt.system.sender", "AGENT")

	dtTenant, err := tenant.New("abc12312")
	require.NoError(t, err)

	batches, err := createMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{}, true)
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Equal(t, 1, batches[0].NumberOfRecords)
	require.Equal(t, birb.IngestDomainTypeMetricsGeneric, batches[0].IngestDomainType)

	irbReader, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = irbReader.Close() })

	require.True(t, irbReader.HasNext())
	metaRef, err := irbReader.Next()
	require.NoError(t, err)
	require.Equal(t, "AGENT", nxStringField(t, metaRef, "dt.system.sender"))

	payloadRef, err := irbReader.Next()
	require.NoError(t, err)

	require.Equal(t, "fixture-host-0", nxStringField(t, payloadRef, "host.name"))
	require.Equal(t, "myapp.temperature", nxStringField(t, payloadRef, metricKey))

	tsRef, ok := payloadRef.Get(Timestamp)
	require.True(t, ok)
	require.Equal(t, nobex.TypeTimestamp, tsRef.Type())
	require.Equal(t, ts.UnixNano(), tsRef.Timestamp().UnixNano())

	valueRef, ok := payloadRef.Get(metricValue)
	require.True(t, ok)
	require.Equal(t, nobex.TypeSummaryStats, valueRef.Type())
	minVal, maxVal, sum, count := valueRef.SummaryStats()
	require.Equal(t, 21.5, minVal)
	require.Equal(t, 21.5, maxVal)
	require.Equal(t, 21.5, sum)
	require.Equal(t, int64(1), count)

	// metric.key/value/timestamp are not duplicated as plain dimensions.
	_, ok = payloadRef.Get(DtSystemRecordMetadata)
	require.False(t, ok, "record metadata must not be duplicated into the payload")
}

func TestScopeMetricsToBatches_SumIntValue(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("myapp.requests.count")
	dp := newDeltaSum(m).DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetIntValue(42)

	dtTenant, err := tenant.New("abc12312")
	require.NoError(t, err)

	batches, err := createMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{}, true)
	require.NoError(t, err)
	require.Len(t, batches, 1)

	irbReader, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = irbReader.Close() })

	require.True(t, irbReader.HasNext())
	_, err = irbReader.Next() // record metadata
	require.NoError(t, err)
	payloadRef, err := irbReader.Next()
	require.NoError(t, err)

	valueRef, ok := payloadRef.Get(metricValue)
	require.True(t, ok)
	minVal, maxVal, sum, count := valueRef.SummaryStats()
	require.Equal(t, 42.0, minVal)
	require.Equal(t, 42.0, maxVal)
	require.Equal(t, 42.0, sum)
	require.Equal(t, int64(1), count)
}

func TestScopeMetricsToBatches_HistogramPassesThroughStats(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("myapp.request.duration")
	dp := newDeltaHistogram(m).DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetCount(10)
	dp.SetSum(500)
	dp.SetMin(1)
	dp.SetMax(100)

	dtTenant, err := tenant.New("abc12312")
	require.NoError(t, err)

	batches, err := createMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{}, true)
	require.NoError(t, err)
	require.Len(t, batches, 1)

	irbReader, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = irbReader.Close() })

	require.True(t, irbReader.HasNext())
	_, err = irbReader.Next() // record metadata
	require.NoError(t, err)
	payloadRef, err := irbReader.Next()
	require.NoError(t, err)

	valueRef, ok := payloadRef.Get(metricValue)
	require.True(t, ok)
	minVal, maxVal, sum, count := valueRef.SummaryStats()
	require.Equal(t, 1.0, minVal)
	require.Equal(t, 100.0, maxVal)
	require.Equal(t, 500.0, sum)
	require.Equal(t, int64(10), count)
}

func TestHistogramSummaryStats_FallsBackToMeanWhenMinMaxAbsent(t *testing.T) {
	stats := histogramSummaryStats(4, 40, true, 0, false, 0, false)
	require.Equal(t, 10.0, stats.Min)
	require.Equal(t, 10.0, stats.Max)
	require.Equal(t, 40.0, stats.Sum)
	require.Equal(t, int64(4), stats.Count)
}

func TestHistogramSummaryStats_ZeroCountAvoidsDivideByZero(t *testing.T) {
	stats := histogramSummaryStats(0, 0, false, 0, false, 0, false)
	require.Equal(t, 0.0, stats.Min)
	require.Equal(t, 0.0, stats.Max)
	require.Equal(t, 0.0, stats.Sum)
	require.Equal(t, int64(0), stats.Count)
}

func TestIsReservedMetricPayloadKey(t *testing.T) {
	cases := []struct {
		key      string
		reserved bool
		reason   string
	}{
		// Exact-match reserved.
		{metricKey, true, "metric.key is the first-class name slot"},
		{metricValue, true, "value is the first-class value slot"},
		{metricType, true, "metric.type is a semantic-dictionary slot"},
		{Timestamp, true, "timestamp is emitted as a first-class field"},
		{DtSystemRecordMetadata, true, "record metadata is extracted separately"},
		// Prefix-match reserved.
		{"dt.system.sender", true, "dt.system.* prefix is reserved"},
		{"dt.system.custom_bucket", true, "any dt.system.* attribute is reserved"},
		{"dt.temp.workaround", true, "dt.temp.* prefix is reserved"},
		// Carve-out.
		{dtSystemMonitoringSourceKey, false, "dt.system.monitoring_source is an explicit allow-list carve-out"},
		// Regular dimensions must survive.
		{"host.name", false, "regular OTel resource attributes are payload dimensions"},
		{"k8s.pod.name", false, "regular OTel resource attributes are payload dimensions"},
		{"", false, "empty key is unusual but not reserved by rule"},
		// Adjacent-but-not-matching prefixes.
		{"dt.systemx.foo", false, "dt.systemx is not the dt.system. prefix"},
		{"dt.tempx.foo", false, "dt.tempx is not the dt.temp. prefix"},
	}
	for _, tc := range cases {
		got := isReservedMetricPayloadKey(tc.key)
		require.Equalf(t, tc.reserved, got, "%q: %s", tc.key, tc.reason)
	}
}

func TestAddSummaryStatsRecord_FiltersReservedNamespaces(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("myapp.gauge")
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetDoubleValue(1)
	// Regular dimensions — must survive.
	dp.Attributes().PutStr("host.name", "fixture-host-0")
	dp.Attributes().PutStr(dtSystemMonitoringSourceKey, "ONEAGENT")
	// Reserved — must be filtered out.
	dp.Attributes().PutStr("dt.system.leaked", "should-be-dropped")
	dp.Attributes().PutStr("dt.temp.workaround", "should-be-dropped")
	dp.Attributes().PutStr(metricType, "gauge")

	dtTenant, err := tenant.New("abc12312")
	require.NoError(t, err)

	batches, err := createMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{}, true)
	require.NoError(t, err)
	require.Len(t, batches, 1)

	r, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })
	_, err = r.Next() // record metadata
	require.NoError(t, err)
	payload, err := r.Next()
	require.NoError(t, err)

	require.Equal(t, "fixture-host-0", nxStringField(t, payload, "host.name"))
	require.Equal(t, "ONEAGENT", nxStringField(t, payload, dtSystemMonitoringSourceKey))

	for _, dropped := range []string{"dt.system.leaked", "dt.temp.workaround", metricType} {
		_, ok := payload.Get(dropped)
		require.Falsef(t, ok, "reserved key %q must not appear as a payload field", dropped)
	}
}

func TestScopeMetricsToBatches_DropsMonotonicCumulativeSum(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("myapp.cumulative.counter")
	sum := m.SetEmptySum()
	sum.SetIsMonotonic(true)
	sum.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	dp := sum.DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetDoubleValue(42)

	dtTenant, err := tenant.New("abc12312")
	require.NoError(t, err)

	batches, err := createMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{}, true)
	require.NoError(t, err)
	require.Empty(t, batches, "monotonic cumulative Sums have no valid on-wire target and must be dropped")
}

func TestScopeMetricsToBatches_EmitsNonMonotonicCumulativeSum(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("myapp.updown.counter")
	sum := m.SetEmptySum()
	sum.SetIsMonotonic(false)
	sum.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	dp := sum.DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetDoubleValue(7)

	dtTenant, err := tenant.New("abc12312")
	require.NoError(t, err)

	batches, err := createMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{}, true)
	require.NoError(t, err)
	require.Len(t, batches, 1, "non-monotonic (up-down) cumulative Sums are safe and must be emitted")
}

func TestScopeMetricsToBatches_EmptyScopeYieldsNoBatches(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	dtTenant, err := tenant.New("abc12312")
	require.NoError(t, err)

	batches, err := createMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{}, true)
	require.NoError(t, err)
	require.Empty(t, batches)
}

func TestCreateMetricIRB_StampsBindplaneBatchProperties(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	m := sm.Metrics().AppendEmpty()
	m.SetName("myapp.gauge")
	m.SetEmptyGauge().DataPoints().AppendEmpty().SetDoubleValue(1)

	dtTenant, err := tenant.New("abc12312")
	require.NoError(t, err)

	// bp_metadata may carry many keys from the template; only fleet.name,
	// configuration.name, project.id and instance.id are forwarded, under
	// renamed keys.
	bpMetadata := map[string]string{
		"fleet.name":         "fleet-1",
		"configuration.name": "config-1",
		"project.id":         "project-1",
		"instance.id":        "instance-1",
		"gateway":            "gateway-1", // must be ignored
	}
	batches, err := createMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), bpMetadata, zap.NewNop(), resourceDimensions{}, true)
	require.NoError(t, err)
	require.Len(t, batches, 1)

	r, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })

	wantProps := map[string]string{
		"dt.bindplane.fleet":         "fleet-1",
		"dt.bindplane.configuration": "config-1",
		"dt.bindplane.project":       "project-1",
		"dt.bindplane.instance.id":   "instance-1",
	}
	require.Len(t, r.Metadata.BatchProperties, len(wantProps))
	for k, want := range wantProps {
		got, ok := r.Metadata.BatchProperties[k]
		require.Truef(t, ok, "batch property %q missing", k)
		require.Equalf(t, birb.BatchPropertyKindString, got.Kind, "batch property %q wrong kind", k)
		require.Equalf(t, want, got.Str, "batch property %q value mismatch", k)
	}
}

func TestScopeMetricsToBatches_PreservesUpstreamRoutingKey(t *testing.T) {
	const routingKeyField = "dt.system.routing_key"

	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("myapp.requests.count")
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetDoubleValue(1)
	dp.Attributes().PutEmptyMap(DtSystemRecordMetadata).PutInt(routingKeyField, 12345)

	dtTenant, err := tenant.New("abc12312")
	require.NoError(t, err)

	batches, err := createMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{}, true)
	require.NoError(t, err)
	require.Len(t, batches, 1)

	r, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })

	metaRef, err := r.Next()
	require.NoError(t, err)
	routingKeyRef, ok := metaRef.Get(routingKeyField)
	require.Truef(t, ok, "field %q not found", routingKeyField)
	require.Equalf(t, nobex.TypeLong, routingKeyRef.Type(), "field %q not a long", routingKeyField)
	require.Equal(t, int64(12345), routingKeyRef.Long())
}

func TestScopeMetricsToBatches_OmitsRoutingKeyWhenAbsent(t *testing.T) {
	const routingKeyField = "dt.system.routing_key"

	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("myapp.requests.count")
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetDoubleValue(1)
	dp.Attributes().PutStr("host.name", "fixture-host-0")

	dtTenant, err := tenant.New("abc12312")
	require.NoError(t, err)

	batches, err := createMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{}, true)
	require.NoError(t, err)
	require.Len(t, batches, 1)

	r, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })

	metaRef, err := r.Next()
	require.NoError(t, err)
	_, ok := metaRef.Get(routingKeyField)
	require.Falsef(t, ok, "field %q must not be emitted; ingest computes it", routingKeyField)
}

func TestCreateMetricIRB_ReturnsNothingForEmptySlice(t *testing.T) {
	dtTenant, err := tenant.New("abc12312")
	require.NoError(t, err)

	batches, err := createMetricIRB(newWriter(t), dtTenant, pcommon.NewMap(), nil, nil, zap.NewNop(), resourceDimensions{}, true)
	require.NoError(t, err)
	require.Empty(t, batches)
}
