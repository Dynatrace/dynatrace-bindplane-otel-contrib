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
	"strings"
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

// decodedSfmRecord is a plain-Go snapshot of one SYSTEM_METRICS payload.
type decodedSfmRecord struct {
	fieldOrder     []string          // payload field names, in wire order
	dimensions     map[string]string // string fields before timestamp/metric.key/value
	longs          map[string]int64  // long fields before timestamp/metric.key/value
	dimensionTypes map[string]nobex.Type
	timestampNanos int64
	metricKey      string
	valueType      nobex.Type
	statsMin       float64
	statsMax       float64
	statsSum       float64
	statsCount     int64
}

// decodeSfmPayload reads the flat named-field payload into a decodedSfmRecord.
func decodeSfmPayload(t *testing.T, payload *nobex.NxRef) decodedSfmRecord {
	t.Helper()
	require.Equal(t, nobex.TypeObject, payload.Type())

	rec := decodedSfmRecord{dimensions: map[string]string{}, longs: map[string]int64{}, dimensionTypes: map[string]nobex.Type{}}
	for it := payload.Object(); it.HasNext(); {
		require.NoError(t, it.Next())
		key, v := it.Key(), it.Value()
		rec.fieldOrder = append(rec.fieldOrder, key)
		switch key {
		case Timestamp:
			require.Equal(t, nobex.TypeTimestamp, v.Type())
			rec.timestampNanos = v.TimestampNanos()
		case metricKey:
			require.Equal(t, nobex.TypeString, v.Type())
			rec.metricKey = v.Str()
		case metricValue:
			rec.valueType = v.Type()
			if v.Type() == nobex.TypeSummaryStats {
				rec.statsMin, rec.statsMax, rec.statsSum, rec.statsCount = v.SummaryStats()
			}
		default:
			rec.dimensionTypes[key] = v.Type()
			switch v.Type() {
			case nobex.TypeString:
				rec.dimensions[key] = v.Str()
			case nobex.TypeLong:
				rec.longs[key] = v.Long()
			}
		}
	}
	return rec
}

// TestIsSfmMetric covers the data-point-attribute-based classification:
// the first data point's dt.managed_by attribute drives routing. Missing
// data points, missing attribute, wrong type, or any other value → generic.
func TestIsSfmMetric(t *testing.T) {
	tests := []struct {
		name      string
		configure func(attrs pcommon.Map)
		want      bool
	}{
		{
			name:      "dt.managed_by=bindplane",
			configure: func(a pcommon.Map) { a.PutStr(dtManagedByKey, dtManagedByBindplaneValue) },
			want:      true,
		},
		{
			name:      "dt.managed_by=dynatrace-operator",
			configure: func(a pcommon.Map) { a.PutStr(dtManagedByKey, dtManagedByDynatraceOperatorValue) },
			want:      true,
		},
		{
			name:      "dt.managed_by=other-value",
			configure: func(a pcommon.Map) { a.PutStr(dtManagedByKey, "otelcol") },
			want:      false,
		},
		{
			name:      "dt.managed_by=empty-string",
			configure: func(a pcommon.Map) { a.PutStr(dtManagedByKey, "") },
			want:      false,
		},
		{
			name:      "dt.managed_by absent",
			configure: func(_ pcommon.Map) {},
			want:      false,
		},
		{
			name:      "dt.managed_by present but not a string",
			configure: func(a pcommon.Map) { a.PutBool(dtManagedByKey, true) },
			want:      false,
		},
		{
			name:      "unrelated data-point attribute only",
			configure: func(a pcommon.Map) { a.PutStr("host.name", "some-host") },
			want:      false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := pmetric.NewMetric()
			m.SetName("some.metric")
			dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
			dp.SetDoubleValue(1)
			tt.configure(dp.Attributes())
			require.Equal(t, tt.want, isSfmMetric(m))
		})
	}
}

// TestIsSfmMetric_NoDataPointsIsGeneric covers the edge case where the
// metric has a type set but no data points: firstDataPointAttrs returns
// (empty, false) and isSfmMetric returns false, so nothing routes to SFM
// on a signal we can't read.
func TestIsSfmMetric_NoDataPointsIsGeneric(t *testing.T) {
	m := pmetric.NewMetric()
	m.SetName("empty.gauge")
	m.SetEmptyGauge() // no data points

	require.False(t, isSfmMetric(m))
}

// TestIsSfmMetric_CheckedAcrossMetricTypes verifies the type dispatch in
// firstDataPointAttrs — the marker attribute must be read regardless of
// whether the metric is a Gauge, Sum, Histogram, ExponentialHistogram, or
// Summary.
func TestIsSfmMetric_CheckedAcrossMetricTypes(t *testing.T) {
	cases := []struct {
		name     string
		populate func(m pmetric.Metric) pcommon.Map
	}{
		{
			name: "Gauge",
			populate: func(m pmetric.Metric) pcommon.Map {
				return m.SetEmptyGauge().DataPoints().AppendEmpty().Attributes()
			},
		},
		{
			name: "Sum",
			populate: func(m pmetric.Metric) pcommon.Map {
				return m.SetEmptySum().DataPoints().AppendEmpty().Attributes()
			},
		},
		{
			name: "Histogram",
			populate: func(m pmetric.Metric) pcommon.Map {
				return m.SetEmptyHistogram().DataPoints().AppendEmpty().Attributes()
			},
		},
		{
			name: "ExponentialHistogram",
			populate: func(m pmetric.Metric) pcommon.Map {
				return m.SetEmptyExponentialHistogram().DataPoints().AppendEmpty().Attributes()
			},
		},
		{
			name: "Summary",
			populate: func(m pmetric.Metric) pcommon.Map {
				return m.SetEmptySummary().DataPoints().AppendEmpty().Attributes()
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := pmetric.NewMetric()
			m.SetName(tc.name)
			attrs := tc.populate(m)
			attrs.PutStr(dtManagedByKey, dtManagedByBindplaneValue)
			require.True(t, isSfmMetric(m))
		})
	}
}

// TestScopeMetricsToSfmBatches_PayloadIsFlatNamedFields verifies the
// SYSTEM_METRICS layout for every metric kind: dimensions first, then
// timestamp, metric.key and value (SUMMARY_STATS), with no positional array.
func TestScopeMetricsToSfmBatches_PayloadIsFlatNamedFields(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	sum := sm.Metrics().AppendEmpty()
	sum.SetName("some.sum")
	sDP := newDeltaSum(sum).DataPoints().AppendEmpty()
	sDP.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	sDP.SetDoubleValue(1)
	sDP.Attributes().PutStr("pipeline", "metrics")

	hist := sm.Metrics().AppendEmpty()
	hist.SetName("some.histogram")
	hDP := newDeltaHistogram(hist).DataPoints().AppendEmpty()
	hDP.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	hDP.SetCount(1)
	hDP.SetSum(1)
	hDP.Attributes().PutStr("pipeline", "metrics")

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)

	batches, err := createSfmMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{})
	require.NoError(t, err)
	require.Len(t, batches, 1)

	irbReader, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = irbReader.Close() })

	var records int
	for irbReader.HasNext() {
		_, err := irbReader.Next() // record metadata
		require.NoError(t, err)
		payloadRef, err := irbReader.Next()
		require.NoError(t, err)
		rec := decodeSfmPayload(t, payloadRef)
		require.Equal(t, []string{"pipeline", Timestamp, metricKey, metricValue}, rec.fieldOrder, "metric %q", rec.metricKey)
		require.Equal(t, nobex.TypeSummaryStats, rec.valueType, "metric %q", rec.metricKey)
		records++
	}
	require.Equal(t, 2, records)
}

func TestScopeMetricsToSfmBatches_HistogramRoundTripsTimestampAsNanos(t *testing.T) {
	ts := time.Date(2026, 7, 29, 10, 0, 0, 123_000_000, time.UTC)

	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("http.server.request.duration")
	dp := newDeltaHistogram(m).DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(ts))
	dp.SetCount(10)
	dp.SetSum(500)
	dp.SetMin(1)
	dp.SetMax(100)
	dp.Attributes().PutStr("pipeline", "metrics")

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)

	batches, err := createSfmMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{})
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Equal(t, birb.IngestDomainTypeMetricsSystemMetrics, batches[0].IngestDomainType)

	irbReader, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = irbReader.Close() })

	require.True(t, irbReader.HasNext())
	metaRef, err := irbReader.Next() // record metadata
	require.NoError(t, err)
	require.Equal(t, nobex.TypeObject, metaRef.Type())
	require.Equal(t, 0, metaRef.Count(), "SFM records carry empty metadata")

	payloadRef, err := irbReader.Next()
	require.NoError(t, err)

	rec := decodeSfmPayload(t, payloadRef)
	require.Equal(t, ts.UnixNano(), rec.timestampNanos)
	require.Equal(t, "http.server.request.duration", rec.metricKey)
	require.Equal(t, map[string]string{"pipeline": "metrics"}, rec.dimensions)
	require.Equal(t, nobex.TypeSummaryStats, rec.valueType)
	require.Equal(t, 1.0, rec.statsMin)
	require.Equal(t, 100.0, rec.statsMax)
	require.Equal(t, 500.0, rec.statsSum)
	require.Equal(t, int64(10), rec.statsCount)
}

func TestScopeMetricsToSfmBatches_NumberDataPointBecomesSingleObservationStats(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("otelcol_exporter_queue_size")
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetIntValue(7)

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)

	batches, err := createSfmMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{})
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

	rec := decodeSfmPayload(t, payloadRef)
	require.Equal(t, nobex.TypeSummaryStats, rec.valueType)
	require.Equal(t, 7.0, rec.statsMin)
	require.Equal(t, 7.0, rec.statsMax)
	require.Equal(t, 7.0, rec.statsSum)
	require.Equal(t, int64(1), rec.statsCount)
}

// A datapoint whose value was never set (NumberDataPointValueTypeEmpty) must
// be skipped, not emitted as a measured 0 (p.DoubleValue() returns 0 for an
// unset value, which would otherwise conflate "not set" with "measured 0").
func TestScopeMetricsToSfmBatches_UnsetValueDataPointSkipped(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("otelcol_exporter_queue_size")
	gauge := m.SetEmptyGauge()
	unset := gauge.DataPoints().AppendEmpty()
	unset.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	require.Equal(t, pmetric.NumberDataPointValueTypeEmpty, unset.ValueType())

	set := gauge.DataPoints().AppendEmpty()
	set.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	set.SetIntValue(7)

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)

	batches, err := createSfmMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{})
	require.NoError(t, err)
	require.Len(t, batches, 1)

	irbReader, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = irbReader.Close() })

	var records int
	for irbReader.HasNext() {
		_, err := irbReader.Next() // record metadata
		require.NoError(t, err)
		payloadRef, err := irbReader.Next()
		require.NoError(t, err)
		rec := decodeSfmPayload(t, payloadRef)
		require.Equal(t, 7.0, rec.statsSum, "only the set datapoint's record should exist")
		records++
	}
	require.Equal(t, 1, records, "the unset datapoint must not produce a record")
}

func TestScopeMetricsToSfmBatches_NoDimensionsWritesNoDimensionFields(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("otelcol_process_uptime")
	dp := newDeltaSum(m).DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetDoubleValue(1)

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)

	batches, err := createSfmMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{})
	require.NoError(t, err)
	require.Len(t, batches, 1)

	irbReader, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = irbReader.Close() })

	require.True(t, irbReader.HasNext())
	_, err = irbReader.Next()
	require.NoError(t, err)
	payloadRef, err := irbReader.Next()
	require.NoError(t, err)

	rec := decodeSfmPayload(t, payloadRef)
	require.Empty(t, rec.dimensions)
	require.Equal(t, []string{Timestamp, metricKey, metricValue}, rec.fieldOrder)
}

// Reserved keys never become dimensions; resource attributes fill in dimensions
// the datapoint lacks but never override its own, and keep their full value.
func TestScopeMetricsToSfmBatches_DimensionsFilterReservedAndMergeResource(t *testing.T) {
	metrics := pmetric.NewMetrics()
	rm := metrics.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("service.name", "from-resource")
	rm.Resource().Attributes().PutStr("host.name", "resource-host")
	rm.Resource().Attributes().PutStr("long", strings.Repeat("x", 300))
	sm := rm.ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("otelcol_exporter_queue_size")
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetIntValue(1)
	dp.Attributes().PutStr("service.name", "from-datapoint")
	dp.Attributes().PutInt("count", 3)
	dp.Attributes().PutStr("dt.system.bucket", "hijack")
	dp.Attributes().PutStr("dt.temp.scratch", "x")
	dp.Attributes().PutStr(metricKey, "spoofed")
	dp.Attributes().PutStr(metricValue, "spoofed")
	dp.Attributes().PutStr(Timestamp, "spoofed")

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)
	resDims := newResourceDimensions(rm.Resource().Attributes(), isReservedMetricPayloadKey)

	batches, err := createSfmMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resDims)
	require.NoError(t, err)
	require.Len(t, batches, 1)

	irbReader, err := birb.OpenIRB(batches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = irbReader.Close() })

	require.True(t, irbReader.HasNext())
	_, err = irbReader.Next()
	require.NoError(t, err)
	payloadRef, err := irbReader.Next()
	require.NoError(t, err)

	rec := decodeSfmPayload(t, payloadRef)
	require.Equal(t, "otelcol_exporter_queue_size", rec.metricKey)
	require.Equal(t, map[string]string{
		"service.name": "from-datapoint",
		"host.name":    "resource-host",
		"long":         strings.Repeat("x", 300),
	}, rec.dimensions)
	require.Equal(t, map[string]int64{"count": 3}, rec.longs, "an int attribute stays a long")
}

// Monotonic cumulative Sums (running-total counters) have no valid SFM wire
// shape and must be dropped, mirroring the generic path's handling.
func TestScopeMetricsToSfmBatches_DropsMonotonicCumulativeSum(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("otelcol_receiver_accepted_log_records")
	sum := m.SetEmptySum()
	sum.SetIsMonotonic(true)
	sum.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	dp := sum.DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetIntValue(42)

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)

	batches, err := createSfmMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{})
	require.NoError(t, err)
	require.Empty(t, batches, "monotonic cumulative Sum must be dropped, not emitted as a raw running total")
}

// A non-monotonic Sum (up-down counter) with Cumulative temporality is NOT
// dropped — only monotonic cumulative Sums lack a valid wire shape.
func TestScopeMetricsToSfmBatches_NonMonotonicCumulativeSumPassesThrough(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	m := sm.Metrics().AppendEmpty()
	m.SetName("otelcol_exporter_queue_size")
	sum := m.SetEmptySum()
	sum.SetIsMonotonic(false)
	sum.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	dp := sum.DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetIntValue(3)

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)

	batches, err := createSfmMetricIRB(newWriter(t), dtTenant, sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{})
	require.NoError(t, err)
	require.Len(t, batches, 1, "non-monotonic cumulative Sum (up-down counter) must still be emitted")
}

func TestScopeMetricsToSfmBatches_EmptySliceProducesNoBatch(t *testing.T) {
	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)

	batches, err := createSfmMetricIRB(newWriter(t), dtTenant, pcommon.NewMap(), nil, nil, zap.NewNop(), resourceDimensions{})
	require.NoError(t, err)
	require.Empty(t, batches, "no sfm metrics in scope must not produce an empty batch")
}

// Proves one shared *birb.IRBWriter, Reset+Finished twice (generic then
// sfm), produces two correct independent batches, as convertMetrics does
// for a scope that mixes both kinds of metric.
func TestSharedWriter_GenericThenSfmProduceDistinctBatches(t *testing.T) {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()

	generic := sm.Metrics().AppendEmpty()
	generic.SetName("myapp.temperature")
	genericDP := generic.SetEmptyGauge().DataPoints().AppendEmpty()
	genericDP.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	genericDP.SetDoubleValue(21.5)

	sfm := sm.Metrics().AppendEmpty()
	sfm.SetName("otelcol_exporter_queue_size")
	sfmDP := sfm.SetEmptyGauge().DataPoints().AppendEmpty()
	sfmDP.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	sfmDP.SetDoubleValue(3)

	dtTenant, err := tenant.New("syn00001")
	require.NoError(t, err)
	writer := newWriter(t)

	genericBatches, err := createMetricIRB(
		writer, dtTenant, sm.Scope().Attributes(), []pmetric.Metric{generic}, nil, zap.NewNop(), resourceDimensions{}, true,
	)
	require.NoError(t, err)
	require.Len(t, genericBatches, 1)
	require.Equal(t, birb.IngestDomainTypeMetricsGeneric, genericBatches[0].IngestDomainType)

	sfmBatches, err := createSfmMetricIRB(
		writer, dtTenant, sm.Scope().Attributes(), []pmetric.Metric{sfm}, nil, zap.NewNop(), resourceDimensions{},
	)
	require.NoError(t, err)
	require.Len(t, sfmBatches, 1)
	require.Equal(t, birb.IngestDomainTypeMetricsSystemMetrics, sfmBatches[0].IngestDomainType)

	genericReader, err := birb.OpenIRB(genericBatches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = genericReader.Close() })
	require.True(t, genericReader.HasNext())
	_, err = genericReader.Next() // record metadata
	require.NoError(t, err)
	genericPayload, err := genericReader.Next()
	require.NoError(t, err)
	require.Equal(t, "myapp.temperature", nxStringField(t, genericPayload, metricKey))

	sfmReader, err := birb.OpenIRB(sfmBatches[0].IRBBytes)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sfmReader.Close() })
	require.True(t, sfmReader.HasNext())
	_, err = sfmReader.Next() // record metadata
	require.NoError(t, err)
	sfmPayload, err := sfmReader.Next()
	require.NoError(t, err)
	rec := decodeSfmPayload(t, sfmPayload)
	require.Equal(t, "otelcol_exporter_queue_size", rec.metricKey)
}
