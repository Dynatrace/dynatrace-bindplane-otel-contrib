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
	"math"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"
)

// metricPaths are the two metric conversion paths. Every validation rule in
// metrics_validation.go applies to both, so the tests run against each.
var metricPaths = []struct {
	name    string
	convert convertFunc
}{
	{"generic", genericWithBuckets(true)},
	{"sfm", createSfmMetricIRB},
}

// convertFunc is the shape of createSfmMetricIRB; createMetricIRB is adapted
// to it with genericWithBuckets.
type convertFunc func(*birb.IRBWriter, tenant.Tenant, pcommon.Map, []pmetric.Metric, map[string]string, *zap.Logger, resourceDimensions) ([]birb.CompressedBatch, error)

// genericWithBuckets returns createMetricIRB with its bucket option fixed.
func genericWithBuckets(withBuckets bool) convertFunc {
	return func(w *birb.IRBWriter, tn tenant.Tenant, scopeAttrs pcommon.Map, ms []pmetric.Metric, bp map[string]string, l *zap.Logger, d resourceDimensions) ([]birb.CompressedBatch, error) {
		return createMetricIRB(w, tn, scopeAttrs, ms, bp, l, d, withBuckets)
	}
}

// newDeltaHistogram sets m to an empty Histogram with Delta temporality, the
// only temporality the exporter emits.
func newDeltaHistogram(m pmetric.Metric) pmetric.Histogram {
	h := m.SetEmptyHistogram()
	h.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	return h
}

// newDeltaSum sets m to an empty Sum with Delta temporality.
func newDeltaSum(m pmetric.Metric) pmetric.Sum {
	s := m.SetEmptySum()
	s.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	return s
}

// convertOne builds a single metric with build and returns the payloads that
// convert produced for it.
func convertOne(t *testing.T, convert convertFunc, build func(m pmetric.Metric)) []map[string]payloadField {
	t.Helper()
	sm := pmetric.NewMetrics().ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	m := sm.Metrics().AppendEmpty()
	m.SetName("probe.metric")
	build(m)
	batches, err := convert(newWriter(t), newTestTenant(t), sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{})
	require.NoError(t, err)
	return payloadsOf(t, batches...)
}

func histogramWithTemporality(temporality pmetric.AggregationTemporality) func(pmetric.Metric) {
	return func(m pmetric.Metric) {
		h := m.SetEmptyHistogram()
		h.SetAggregationTemporality(temporality)
		dp := h.DataPoints().AppendEmpty()
		dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
		dp.SetCount(2)
		dp.SetSum(10)
	}
}

func exponentialHistogramWithTemporality(temporality pmetric.AggregationTemporality) func(pmetric.Metric) {
	return func(m pmetric.Metric) {
		h := m.SetEmptyExponentialHistogram()
		h.SetAggregationTemporality(temporality)
		dp := h.DataPoints().AppendEmpty()
		dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
		dp.SetCount(2)
		dp.SetSum(10)
	}
}

func TestMetricConversion_HistogramTemporality(t *testing.T) {
	cases := []struct {
		name    string
		build   func(pmetric.Metric)
		records int
	}{
		{"delta histogram is emitted", histogramWithTemporality(pmetric.AggregationTemporalityDelta), 1},
		{"cumulative histogram is dropped", histogramWithTemporality(pmetric.AggregationTemporalityCumulative), 0},
		{"unspecified histogram is dropped", histogramWithTemporality(pmetric.AggregationTemporalityUnspecified), 0},
		{"delta exponential histogram is emitted", exponentialHistogramWithTemporality(pmetric.AggregationTemporalityDelta), 1},
		{"cumulative exponential histogram is dropped", exponentialHistogramWithTemporality(pmetric.AggregationTemporalityCumulative), 0},
		{"unspecified exponential histogram is dropped", exponentialHistogramWithTemporality(pmetric.AggregationTemporalityUnspecified), 0},
	}
	for _, path := range metricPaths {
		for _, tc := range cases {
			t.Run(path.name+"/"+tc.name, func(t *testing.T) {
				require.Len(t, convertOne(t, path.convert, tc.build), tc.records)
			})
		}
	}
}

func TestMetricConversion_SummaryIsDropped(t *testing.T) {
	for _, path := range metricPaths {
		t.Run(path.name, func(t *testing.T) {
			payloads := convertOne(t, path.convert, func(m pmetric.Metric) {
				dp := m.SetEmptySummary().DataPoints().AppendEmpty()
				dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
				dp.SetCount(5)
				dp.SetSum(50)
				dp.QuantileValues().AppendEmpty().SetValue(9)
			})
			require.Empty(t, payloads)
		})
	}
}

func TestMetricConversion_SumTemporality(t *testing.T) {
	sumWith := func(temporality pmetric.AggregationTemporality, monotonic bool) func(pmetric.Metric) {
		return func(m pmetric.Metric) {
			s := m.SetEmptySum()
			s.SetAggregationTemporality(temporality)
			s.SetIsMonotonic(monotonic)
			dp := s.DataPoints().AppendEmpty()
			dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
			dp.SetIntValue(3)
		}
	}
	cases := []struct {
		name    string
		build   func(pmetric.Metric)
		records int
	}{
		{"delta monotonic is emitted", sumWith(pmetric.AggregationTemporalityDelta, true), 1},
		{"delta non-monotonic is emitted", sumWith(pmetric.AggregationTemporalityDelta, false), 1},
		{"cumulative non-monotonic is emitted", sumWith(pmetric.AggregationTemporalityCumulative, false), 1},
		{"cumulative monotonic is dropped", sumWith(pmetric.AggregationTemporalityCumulative, true), 0},
		{"unspecified monotonic is dropped", sumWith(pmetric.AggregationTemporalityUnspecified, true), 0},
		{"unspecified non-monotonic is dropped", sumWith(pmetric.AggregationTemporalityUnspecified, false), 0},
	}
	for _, path := range metricPaths {
		for _, tc := range cases {
			t.Run(path.name+"/"+tc.name, func(t *testing.T) {
				require.Len(t, convertOne(t, path.convert, tc.build), tc.records)
			})
		}
	}
}

func TestMetricConversion_InvalidValuesAreDropped(t *testing.T) {
	ts := pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0))
	gauge := func(v float64) func(pmetric.Metric) {
		return func(m pmetric.Metric) {
			dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
			dp.SetTimestamp(ts)
			dp.SetDoubleValue(v)
		}
	}
	histogram := func(set func(pmetric.HistogramDataPoint)) func(pmetric.Metric) {
		return func(m pmetric.Metric) {
			dp := newDeltaHistogram(m).DataPoints().AppendEmpty()
			dp.SetTimestamp(ts)
			set(dp)
		}
	}
	exponential := func(set func(pmetric.ExponentialHistogramDataPoint)) func(pmetric.Metric) {
		return func(m pmetric.Metric) {
			h := m.SetEmptyExponentialHistogram()
			h.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
			dp := h.DataPoints().AppendEmpty()
			dp.SetTimestamp(ts)
			set(dp)
		}
	}
	cases := []struct {
		name    string
		build   func(pmetric.Metric)
		records int
	}{
		{"finite gauge is emitted", gauge(1.5), 1},
		{"NaN gauge is dropped", gauge(math.NaN()), 0},
		{"+Inf gauge is dropped", gauge(math.Inf(1)), 0},
		{"-Inf gauge is dropped", gauge(math.Inf(-1)), 0},
		{"NaN sum value is dropped", func(m pmetric.Metric) {
			dp := newDeltaSum(m).DataPoints().AppendEmpty()
			dp.SetTimestamp(ts)
			dp.SetDoubleValue(math.NaN())
		}, 0},
		{"valid histogram is emitted", histogram(func(dp pmetric.HistogramDataPoint) {
			dp.SetCount(2)
			dp.SetSum(10)
			dp.SetMin(1)
			dp.SetMax(9)
		}), 1},
		{"empty histogram is emitted", histogram(func(dp pmetric.HistogramDataPoint) { dp.SetSum(0) }), 1},
		{"histogram with NaN sum is dropped", histogram(func(dp pmetric.HistogramDataPoint) {
			dp.SetCount(2)
			dp.SetSum(math.NaN())
		}), 0},
		{"histogram with infinite max is dropped", histogram(func(dp pmetric.HistogramDataPoint) {
			dp.SetCount(2)
			dp.SetSum(10)
			dp.SetMax(math.Inf(1))
		}), 0},
		{"histogram with count 0 and a non-zero sum is dropped", histogram(func(dp pmetric.HistogramDataPoint) {
			dp.SetSum(10)
		}), 0},
		{"histogram whose count overflows int64 is dropped", histogram(func(dp pmetric.HistogramDataPoint) {
			dp.SetCount(math.MaxUint64)
			dp.SetSum(10)
		}), 0},
		{"valid exponential histogram is emitted", exponential(func(dp pmetric.ExponentialHistogramDataPoint) {
			dp.SetCount(2)
			dp.SetSum(10)
		}), 1},
		{"exponential histogram with NaN min is dropped", exponential(func(dp pmetric.ExponentialHistogramDataPoint) {
			dp.SetCount(2)
			dp.SetSum(10)
			dp.SetMin(math.NaN())
		}), 0},
	}
	for _, path := range metricPaths {
		for _, tc := range cases {
			t.Run(path.name+"/"+tc.name, func(t *testing.T) {
				require.Len(t, convertOne(t, path.convert, tc.build), tc.records)
			})
		}
	}
}

func TestMetricConversion_HistogramWithoutSumIsDropped(t *testing.T) {
	histogram := func(count uint64, sum *float64) func(pmetric.Metric) {
		return func(m pmetric.Metric) {
			dp := newDeltaHistogram(m).DataPoints().AppendEmpty()
			dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
			dp.SetCount(count)
			if sum != nil {
				dp.SetSum(*sum)
			}
		}
	}
	ten := 10.0
	cases := []struct {
		name    string
		build   func(pmetric.Metric)
		records int
	}{
		{"histogram with sum is emitted", histogram(2, &ten), 1},
		{"histogram without sum is dropped", histogram(2, nil), 0},
		{"empty histogram without sum is dropped", histogram(0, nil), 0},
	}
	for _, path := range metricPaths {
		for _, tc := range cases {
			t.Run(path.name+"/"+tc.name, func(t *testing.T) {
				require.Len(t, convertOne(t, path.convert, tc.build), tc.records)
			})
		}
	}
}

func TestMetricConversion_ExponentialHistogramWithoutSumIsDropped(t *testing.T) {
	histogram := func(withSum bool) func(pmetric.Metric) {
		return func(m pmetric.Metric) {
			h := m.SetEmptyExponentialHistogram()
			h.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
			dp := h.DataPoints().AppendEmpty()
			dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
			dp.SetCount(2)
			if withSum {
				dp.SetSum(10)
			}
		}
	}
	for _, path := range metricPaths {
		t.Run(path.name+"/with sum is emitted", func(t *testing.T) {
			require.Len(t, convertOne(t, path.convert, histogram(true)), 1)
		})
		t.Run(path.name+"/without sum is dropped", func(t *testing.T) {
			require.Empty(t, convertOne(t, path.convert, histogram(false)))
		})
	}
}
