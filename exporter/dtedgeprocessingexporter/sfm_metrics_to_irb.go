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
	"fmt"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"
)

// RESERVED WIRE CONTRACT — DO NOT SET FROM CUSTOMER OR THIRD-PARTY CODE.
//
// The dt.managed_by attribute is a Dynatrace-reserved key. It may be
// stamped ONLY by Bindplane collectors, the Dynatrace Operator, or
// Dynatrace-owned processors that
// are authoritative about the origin of the data. Setting this attribute
// on data points from customer pipelines, arbitrary OpenTelemetry
// processors, or any code path Dynatrace does not control constitutes
// misuse of the wire contract: it will misroute the affected metrics into
// the SYSTEM_METRICS ingest domain, which carries different
// retention, billing, quota, access-control, and downstream-visibility
// semantics than customer-owned telemetry and/or might be dropped.
//
// Data-point-attribute-based SFM routing: a metric whose data points carry
// dt.managed_by="bindplane" or dt.managed_by="dynatrace-operator" is
// self-monitoring data and routes to SYSTEM_METRICS. All other metrics go to METRICS/generic.
// A single resource can carry both kinds, so the check has to run per
// metric. Points on the same metric are assumed homogeneous
// (a managing pipeline stamps the attribute uniformly across
// a metric's points), so the first data point is assumed to be representative.
const (
	dtManagedByKey                    = "dt.managed_by"
	dtManagedByBindplaneValue         = "bindplane"
	dtManagedByDynatraceOperatorValue = "dynatrace-operator"
)

// isSfmMetric reports whether the metric's data points carry the
// self-monitoring marker (see [dtManagedByKey]). Metrics with
// no data points fall through to the generic path.
func isSfmMetric(metric pmetric.Metric) bool {
	attrs, ok := firstDataPointAttrs(metric)
	if !ok {
		return false
	}
	v, ok := attrs.Get(dtManagedByKey)
	if !ok || v.Type() != pcommon.ValueTypeStr {
		return false
	}
	switch v.Str() {
	case dtManagedByBindplaneValue, dtManagedByDynatraceOperatorValue:
		return true
	default:
		return false
	}
}

// firstDataPointAttrs returns the attribute map of the metric's first
// data point, or (empty, false) when the metric has no points or is of
// an unset type. Which point-slice to read is dispatched on the metric's
// type — the same switch pattern that addMetricRecords / addSfmMetricRecords
// use downstream.
func firstDataPointAttrs(metric pmetric.Metric) (pcommon.Map, bool) {
	switch metric.Type() {
	case pmetric.MetricTypeGauge:
		if dps := metric.Gauge().DataPoints(); dps.Len() > 0 {
			return dps.At(0).Attributes(), true
		}
	case pmetric.MetricTypeSum:
		if dps := metric.Sum().DataPoints(); dps.Len() > 0 {
			return dps.At(0).Attributes(), true
		}
	case pmetric.MetricTypeHistogram:
		if dps := metric.Histogram().DataPoints(); dps.Len() > 0 {
			return dps.At(0).Attributes(), true
		}
	case pmetric.MetricTypeExponentialHistogram:
		if dps := metric.ExponentialHistogram().DataPoints(); dps.Len() > 0 {
			return dps.At(0).Attributes(), true
		}
	case pmetric.MetricTypeSummary:
		if dps := metric.Summary().DataPoints(); dps.Len() > 0 {
			return dps.At(0).Attributes(), true
		}
	}
	return pcommon.Map{}, false
}

// createSfmMetricIRB writes one METRICS/SYSTEM_METRICS IRB: a flat named-field
// payload (dimensions, timestamp, metric.key, value as SUMMARY_STATS), the
// same layout and dimension types as METRICS.generic. Every metric kind is written
// as SUMMARY_STATS; Gauge/Sum become {v,v,v,1}.
func createSfmMetricIRB(
	writer *birb.IRBWriter,
	dtTenant tenant.Tenant,
	scopeAttrs pcommon.Map,
	metrics []pmetric.Metric,
	bpMetadata map[string]string,
	logger *zap.Logger,
	resDims resourceDimensions,
) ([]birb.CompressedBatch, error) {
	if len(metrics) == 0 {
		return nil, nil
	}

	md, header := buildIRBMetadataForScope(
		birb.IngestDomainTypeMetricsSystemMetrics,
		dtTenant,
		scopeAttrs,
		fallbackIngestSourceMetrics,
		bpMetadata,
	)
	if err := writer.Reset(md, birb.WithIRBWriterHeader(header)); err != nil {
		return nil, fmt.Errorf("reset IRB writer for sfm metric scope: %w", err)
	}

	for _, m := range metrics {
		if err := addSfmMetricRecords(writer, m, logger, resDims); err != nil {
			return nil, err
		}
	}

	batches, err := writer.Finish()
	if err != nil {
		return nil, fmt.Errorf("finish IRB: %w", err)
	}
	return batches, nil
}

// addSfmMetricRecords writes the ingest records of every datapoint, applying
// the same per-type rules and debug logging as addMetricRecords.
func addSfmMetricRecords(writer *birb.IRBWriter, metric pmetric.Metric, logger *zap.Logger, resDims resourceDimensions) error {
	switch metric.Type() {
	case pmetric.MetricTypeGauge:
		return addSfmNumberDataPoints(writer, metric.Name(), metric.Gauge().DataPoints(), logger, resDims)
	case pmetric.MetricTypeSum:
		return addSfmSum(writer, metric, logger, resDims)
	case pmetric.MetricTypeHistogram:
		hist := metric.Histogram()
		if !isDeltaHistogram(metric.Name(), hist.AggregationTemporality(), hist.DataPoints().Len(), logger) {
			return nil
		}
		return addSfmHistogramPoints(writer, metric.Name(), hist.DataPoints(), logger, resDims)
	case pmetric.MetricTypeExponentialHistogram:
		hist := metric.ExponentialHistogram()
		if !isDeltaHistogram(metric.Name(), hist.AggregationTemporality(), hist.DataPoints().Len(), logger) {
			return nil
		}
		return addSfmExponentialHistogramPoints(writer, metric.Name(), hist.DataPoints(), logger, resDims)
	case pmetric.MetricTypeSummary:
		dropSummary(metric.Name(), metric.Summary().DataPoints().Len(), logger)
	case pmetric.MetricTypeEmpty:
		// SetName called but no datapoint added.
		logger.Debug("skipping empty metric: no datapoint type set", zap.String("metric", metric.Name()))
	}
	return nil
}

// addSfmSum handles MetricTypeSum, applying the same temporality rules as
// the generic path (see [isSupportedSum]).
func addSfmSum(writer *birb.IRBWriter, metric pmetric.Metric, logger *zap.Logger, resDims resourceDimensions) error {
	sum := metric.Sum()
	if !isSupportedSum(metric.Name(), sum, logger) {
		return nil
	}
	return addSfmNumberDataPoints(writer, metric.Name(), sum.DataPoints(), logger, resDims)
}

// addSfmHistogramPoints writes the records of each histogram point. Bucket
// records are always written on the SYSTEM_METRICS path.
func addSfmHistogramPoints(
	writer *birb.IRBWriter, name string, points pmetric.HistogramDataPointSlice, logger *zap.Logger, resDims resourceDimensions,
) error {
	for i := 0; i < points.Len(); i++ {
		p := points.At(i)
		plan, ok := planHistogramPoint(name, p, true, logger)
		if !ok {
			continue
		}
		if plan.stats != nil {
			if err := addSfmRecord(writer, name, p.Timestamp(), p.Attributes(), *plan.stats, resDims, logger); err != nil {
				return err
			}
		}
		for _, b := range plan.buckets {
			dims := withBucketBound(sfmDimensions(p.Attributes(), resDims), b.le)
			if err := writer.AddRecord(nobex.ObjectValue{}, sfmPayload(plan.bucketKey, p.Timestamp(), dims, bucketStats(b))); err != nil {
				return err
			}
		}
	}
	return nil
}

func addSfmExponentialHistogramPoints(
	writer *birb.IRBWriter, name string, points pmetric.ExponentialHistogramDataPointSlice, logger *zap.Logger, resDims resourceDimensions,
) error {
	for i := 0; i < points.Len(); i++ {
		p := points.At(i)
		if !exponentialHistogramHasSum(name, p, logger) {
			continue
		}
		// Same reason as the histogram case above.
		if p.Positive().BucketCounts().Len() > 0 || p.Negative().BucketCounts().Len() > 0 || p.ZeroCount() > 0 {
			logger.Debug(
				"dropping exponential histogram bucket counts: SUMMARY_STATS wire shape only carries min/max/sum/count",
				zap.String("metric", name),
			)
		}
		stats := histogramSummaryStats(p.Count(), p.Sum(), p.HasSum(), p.Min(), p.HasMin(), p.Max(), p.HasMax())
		if err := addSfmRecord(writer, name, p.Timestamp(), p.Attributes(), stats, resDims, logger); err != nil {
			return err
		}
	}
	return nil
}

// addSfmNumberDataPoints writes one single-observation SUMMARY_STATS record
// (min=max=sum=value, count=1) per point.
func addSfmNumberDataPoints(writer *birb.IRBWriter, name string, points pmetric.NumberDataPointSlice, logger *zap.Logger, dims resourceDimensions) error {
	for i := 0; i < points.Len(); i++ {
		p := points.At(i)
		var value float64
		switch p.ValueType() {
		case pmetric.NumberDataPointValueTypeInt:
			value = float64(p.IntValue())
		case pmetric.NumberDataPointValueTypeDouble:
			value = p.DoubleValue()
		default:
			// NumberDataPointValueTypeEmpty: value slot never set. Skip
			// rather than emit 0, which would conflate "not set" with
			// "measured 0".
			logger.Debug("skipping NumberDataPoint with unset value", zap.String("metric", name))
			continue
		}
		if err := addSfmRecord(writer, name, p.Timestamp(), p.Attributes(), nobex.SummaryStatsValue{Min: value, Max: value, Sum: value, Count: 1}, dims, logger); err != nil {
			return err
		}
	}
	return nil
}

func addSfmRecord(
	writer *birb.IRBWriter,
	name string,
	timestamp pcommon.Timestamp,
	attrs pcommon.Map,
	stats nobex.SummaryStatsValue,
	resDims resourceDimensions,
	logger *zap.Logger,
) error {
	if !isValidSummaryStats(name, stats, logger) {
		return nil
	}
	dims := sfmDimensions(attrs, resDims)
	return writer.AddRecord(nobex.ObjectValue{}, sfmPayload(name, timestamp, dims, stats))
}

// sfmPayload builds the flat payload: dimensions, then timestamp, metric.key
// and value.
func sfmPayload(
	name string,
	timestamp pcommon.Timestamp,
	dims []nobex.Field,
	stats nobex.SummaryStatsValue,
) nobex.ObjectValue {
	dims = append(dims,
		nobex.Field{Key: Timestamp, Value: nobex.TimestampValue{V: timestamp.AsTime()}}, // nanosecond precision
		nobex.Field{Key: metricKey, Value: nobex.StringValue{V: name}},
		nobex.Field{Key: metricValue, Value: stats},
	)
	return nobex.ObjectValue{Fields: dims}
}

// sfmDimensions returns the record's dimensions: the data point attributes,
// then the resource and scope dimensions the data point does not override,
// all in their original types like on the METRICS.generic path. Reserved keys
// are skipped (see [isReservedMetricPayloadKey]).
func sfmDimensions(attrs pcommon.Map, resDims resourceDimensions) []nobex.Field {
	fields := make([]nobex.Field, 0, attrs.Len()+len(resDims.fields)+3)
	for k, v := range attrs.All() {
		if isReservedMetricPayloadKey(k) {
			continue
		}
		fields = append(fields, nobex.Field{Key: k, Value: nxValueFromPValue(v)})
	}
	return resDims.appendMissing(fields, attrs)
}
