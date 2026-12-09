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

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"
)

// The checks in this file are shared by the METRICS.generic and
// SYSTEM_METRICS paths. They drop shapes Dynatrace cannot represent
// faithfully: anything dropped here would be rejected server side anyway,
// or worse, accepted with a misleading value.

// isDeltaHistogram reports whether a Histogram or ExponentialHistogram
// metric can be emitted. Only Delta temporality is accepted: a cumulative
// histogram's count/sum/min/max describe everything since the start time,
// not the reporting interval, so writing them as per-interval
// SUMMARY_STATS over-counts on every export. Non-delta metrics are logged
// at WARN and dropped as a whole.
func isDeltaHistogram(name string, temporality pmetric.AggregationTemporality, points int, logger *zap.Logger) bool {
	if temporality == pmetric.AggregationTemporalityDelta {
		return true
	}
	logger.Warn(
		"dropping non-delta histogram: only delta temporality is supported; use cumulativetodeltaprocessor upstream to convert to delta",
		zap.String("metric", name),
		zap.Stringer("temporality", temporality),
		zap.Int("datapoints_dropped", points),
	)
	return false
}

// isSupportedSum reports whether a Sum metric can be emitted, logging at
// WARN and dropping the whole metric when it cannot:
//   - Unspecified temporality is invalid OTLP data: without it the value
//     cannot be interpreted as either a per-interval change or a running
//     total.
//   - A monotonic Cumulative Sum (running-total counter) has no target
//     shape: Dynatrace has no cumulative counter type and
//     there is no way to emit one without a stateful delta conversion.
//
// Delta Sums and non-monotonic Cumulative Sums (up-down counters) pass.
func isSupportedSum(name string, sum pmetric.Sum, logger *zap.Logger) bool {
	temporality := sum.AggregationTemporality()
	var msg string
	switch {
	case temporality == pmetric.AggregationTemporalityDelta:
		return true
	case temporality == pmetric.AggregationTemporalityCumulative && !sum.IsMonotonic():
		return true
	case temporality == pmetric.AggregationTemporalityCumulative:
		msg = "dropping monotonic cumulative Sum: not expressible as SUMMARY_STATS; use cumulativetodeltaprocessor upstream to convert to delta"
	default:
		msg = "dropping Sum without a valid aggregation temporality"
	}
	logger.Warn(
		msg,
		zap.String("metric", name),
		zap.Stringer("temporality", temporality),
		zap.Bool("monotonic", sum.IsMonotonic()),
		zap.Int("datapoints_dropped", sum.DataPoints().Len()),
	)
	return false
}

// histogramHasSum reports whether an explicit-bucket histogram point
// carries a sum, logging at DEBUG when it does not so the caller can skip
// the point's SUMMARY_STATS record. Without a sum, SUMMARY_STATS would carry
// sum 0 and a made-up mean of 0 for absent min/max, which reads as real
// data. Empty points without a sum are skipped too. The point's bucket
// records do not depend on the sum and are still written.
func histogramHasSum(name string, p pmetric.HistogramDataPoint, logger *zap.Logger) bool {
	if p.HasSum() {
		return true
	}
	logger.Debug("skipping SUMMARY_STATS record of histogram data point without sum", zap.String("metric", name), zap.Uint64("count", p.Count()))
	return false
}

// exponentialHistogramHasSum is [histogramHasSum] for exponential histogram
// points. They are written as SUMMARY_STATS too, so a missing sum would
// produce the same made-up record.
func exponentialHistogramHasSum(name string, p pmetric.ExponentialHistogramDataPoint, logger *zap.Logger) bool {
	if p.HasSum() {
		return true
	}
	logger.Debug("skipping exponential histogram data point without sum", zap.String("metric", name), zap.Uint64("count", p.Count()))
	return false
}

// dropSummary logs that a Summary metric is dropped. A Summary carries
// count, sum and pre-computed quantiles; the quantiles cannot be
// aggregated across series or time in Dynatrace, and SUMMARY_STATS has no
// slot for them, so the only thing left to write would be a mean-only
// {mean, mean, sum, count} tuple with made-up min/max.
func dropSummary(name string, points int, logger *zap.Logger) {
	logger.Warn(
		"dropping Summary metric: not supported by Dynatrace; emit a histogram instead",
		zap.String("metric", name),
		zap.Int("datapoints_dropped", points),
	)
}

// isValidSummaryStats reports whether stats is a value Dynatrace accepts,
// logging at DEBUG when it is not so the caller can skip the data point:
//   - min, max and sum must be finite (no NaN or ±Inf);
//   - count must not be negative (a uint64 count above MaxInt64 wraps);
//   - an empty point (count 0) must have min == max == sum == 0.
//
// It is applied to the final tuple, after histogramSummaryStats has filled
// in absent min/max.
func isValidSummaryStats(name string, stats nobex.SummaryStatsValue, logger *zap.Logger) bool {
	valid := true
	switch {
	case stats.Count < 0:
		valid = false
	case stats.Count == 0:
		valid = stats.Min == 0 && stats.Max == 0 && stats.Sum == 0
	case !isFinite(stats.Min), !isFinite(stats.Max), !isFinite(stats.Sum):
		valid = false
	}
	if !valid {
		logger.Debug(
			"skipping data point with invalid value",
			zap.String("metric", name),
			zap.Float64("min", stats.Min),
			zap.Float64("max", stats.Max),
			zap.Float64("sum", stats.Sum),
			zap.Int64("count", stats.Count),
		)
	}
	return valid
}

func isFinite(f float64) bool {
	return !math.IsNaN(f) && !math.IsInf(f, 0)
}
