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
	"strings"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"
)

// fallbackIngestSourceMetrics is stamped on every emitted metric IRB
// when the upstream scope attribute dt.system.batch_metadata.src is
// absent.
const fallbackIngestSourceMetrics = "/api/v2/otlp/v1/metrics"

// metricType is included as a reserved-slot placeholder even though the
// exporter never emits a metric.type field. Reserving the key keeps a datapoint
// attribute called "metric.type" from being folded into the payload
// where it could collide with the semantic-dictionary slot.
const (
	metricKey   = "metric.key"
	metricValue = "value"
	metricType  = "metric.type"
)

// Reserved dimension key namespaces. Any datapoint attribute whose key
// starts with dt.system. or dt.temp. is treated as reserved by the
// Dynatrace semantic dictionary and must not be folded into the record
// payload as a plain dimension.
const (
	dtSystemPrefix              = "dt.system."
	dtTempPrefix                = "dt.temp."
	dtSystemMonitoringSourceKey = "dt.system.monitoring_source"
)

// isReservedMetricPayloadKey reports whether a datapoint attribute key
// is represented by a first-class payload field or an otherwise reserved
// slot, and should be skipped when folding attributes into the payload
// object.
//
//   - exact-match reserved: metric.key, value, metric.type, timestamp,
//     and dt.system.record_metadata (the last is extracted separately as
//     the record metadata object in [addSummaryStatsRecord]).
//   - prefix-match reserved: dt.system.*, dt.temp.*.
//   - carve-out: dt.system.monitoring_source is allowed through
func isReservedMetricPayloadKey(key string) bool {
	switch key {
	case metricKey, metricValue, metricType, Timestamp, DtSystemRecordMetadata:
		return true
	case dtSystemMonitoringSourceKey:
		return false
	}
	return strings.HasPrefix(key, dtSystemPrefix) || strings.HasPrefix(key, dtTempPrefix)
}

// createMetricIRB writes one METRICS.generic IRB from the given
// metrics, stamped with scopeAttrs' metadata. Every datapoint becomes
// one ingest record carrying its metric name and value as a NobeX
// SUMMARY_STATS{min,max,sum,count} tuple, plus one record per bucket for
// explicit-bucket histograms (see Histogram buckets below).
//
// # Cumulative Sum handling
//
// A [pmetric.Sum] datapoint carries a *value* whose interpretation
// depends on its AggregationTemporality: for Delta it's the per-interval
// change, for Cumulative it's the running total since a reset. Dynatrace
// has no cumulative counter type, so a monotonic cumulative Sum has no
// valid target shape;
// this exporter drops it at WARN, as it does any Sum without a valid
// temporality (see [isSupportedSum]). Non-monotonic Cumulative Sums
// (up-down counters) and Delta Sums pass through unchanged.
//
// # Histogram temporality
//
// Histograms and ExponentialHistograms are emitted only with Delta
// temporality (see [isDeltaHistogram]); anything else is dropped at WARN.
//
// # Histogram buckets
//
// When withBuckets is true, every explicit-bucket histogram point
// additionally produces one <name>_bucket record per bucket (see
// [histogramBuckets] and the package-level description in
// histogram_buckets.go). It is set from the metrics.histogram_buckets option.
//
// # Summary handling
//
// [pmetric.Summary] metrics are dropped at WARN (see [dropSummary]).
//
// When the metrics slice is empty, createMetricIRB returns (nil, nil)
// without touching writer state, so an unused domain doesn't produce
// an empty batch.
func createMetricIRB(
	writer *birb.IRBWriter,
	dtTenant tenant.Tenant,
	scopeAttrs pcommon.Map,
	metrics []pmetric.Metric,
	bpMetadata map[string]string,
	logger *zap.Logger,
	resDims resourceDimensions,
	withBuckets bool,
) ([]birb.CompressedBatch, error) {
	if len(metrics) == 0 {
		return nil, nil
	}

	md, header := buildIRBMetadataForScope(
		birb.IngestDomainTypeMetricsGeneric,
		dtTenant,
		scopeAttrs,
		fallbackIngestSourceMetrics,
		bpMetadata,
	)
	if err := writer.Reset(md, birb.WithIRBWriterHeader(header)); err != nil {
		return nil, fmt.Errorf("reset IRB writer for metric scope: %w", err)
	}

	for _, m := range metrics {
		if err := addMetricRecords(writer, m, logger, resDims, withBuckets); err != nil {
			return nil, err
		}
	}

	batches, err := writer.Finish()
	if err != nil {
		return nil, fmt.Errorf("finish IRB: %w", err)
	}
	return batches, nil
}

// addMetricRecords writes the ingest records of every datapoint in metric,
// dispatching on the metric's point type: one SUMMARY_STATS record per
// datapoint, plus bucket records for explicit-bucket histograms. See
// createMetricIRB's doc block for what is dropped; the debug logs below
// surface each drop the moment it actually costs data.
func addMetricRecords(writer *birb.IRBWriter, metric pmetric.Metric, logger *zap.Logger, resDims resourceDimensions, withBuckets bool) error {
	switch metric.Type() {
	case pmetric.MetricTypeGauge:
		return addNumberDataPoints(writer, metric.Name(), metric.Gauge().DataPoints(), logger, resDims)
	case pmetric.MetricTypeSum:
		sum := metric.Sum()
		if !isSupportedSum(metric.Name(), sum, logger) {
			return nil
		}
		return addNumberDataPoints(writer, metric.Name(), sum.DataPoints(), logger, resDims)
	case pmetric.MetricTypeHistogram:
		hist := metric.Histogram()
		points := hist.DataPoints()
		if !isDeltaHistogram(metric.Name(), hist.AggregationTemporality(), points.Len(), logger) {
			return nil
		}
		for i := 0; i < points.Len(); i++ {
			p := points.At(i)
			plan, ok := planHistogramPoint(metric.Name(), p, withBuckets, logger)
			if !ok {
				continue
			}
			if !withBuckets && p.BucketCounts().Len() > 0 {
				logger.Debug(
					"not writing histogram bucket records: turned off by metrics.histogram_buckets",
					zap.String("metric", metric.Name()),
					zap.Int("buckets_dropped", p.BucketCounts().Len()),
				)
			}
			if plan.stats != nil {
				if err := addSummaryStatsRecord(writer, metric.Name(), p.Timestamp(), p.Attributes(), *plan.stats, resDims, logger); err != nil {
					return err
				}
			}
			for _, b := range plan.buckets {
				if err := addMetricRecord(writer, plan.bucketKey, p.Timestamp(), p.Attributes(), bucketStats(b), resDims, b.le); err != nil {
					return err
				}
			}
		}
	case pmetric.MetricTypeExponentialHistogram:
		hist := metric.ExponentialHistogram()
		points := hist.DataPoints()
		if !isDeltaHistogram(metric.Name(), hist.AggregationTemporality(), points.Len(), logger) {
			return nil
		}
		for i := 0; i < points.Len(); i++ {
			p := points.At(i)
			if !exponentialHistogramHasSum(metric.Name(), p, logger) {
				continue
			}
			// Exponential-bucket distribution is dropped on the wire for the same reason as bucket-histograms above.
			if p.Positive().BucketCounts().Len() > 0 || p.Negative().BucketCounts().Len() > 0 || p.ZeroCount() > 0 {
				logger.Debug(
					"dropping exponential histogram bucket counts: SUMMARY_STATS wire shape only carries min/max/sum/count",
					zap.String("metric", metric.Name()),
				)
			}
			stats := histogramSummaryStats(p.Count(), p.Sum(), p.HasSum(), p.Min(), p.HasMin(), p.Max(), p.HasMax())
			if err := addSummaryStatsRecord(writer, metric.Name(), p.Timestamp(), p.Attributes(), stats, resDims, logger); err != nil {
				return err
			}
		}
	case pmetric.MetricTypeSummary:
		dropSummary(metric.Name(), metric.Summary().DataPoints().Len(), logger)
	case pmetric.MetricTypeEmpty:
		// Zero-value MetricType. Happens when a producer called SetName (and possibly SetEmpty{Gauge,Sum,...}) but
		// never added a datapoint.
		logger.Debug("skipping empty metric: no datapoint type set", zap.String("metric", metric.Name()))
	}
	return nil
}

// addNumberDataPoints writes one ingest record per NumberDataPoint,
// collapsing each into a single-observation SUMMARY_STATS tuple
// (min=max=sum=value, count=1). Datapoints with NumberDataPointValueTypeEmpty
// (a producer set the metric name but never set a value) are skipped
// with a DEBUG log rather than emitted as an ambiguous 0.
func addNumberDataPoints(writer *birb.IRBWriter, name string, points pmetric.NumberDataPointSlice, logger *zap.Logger, resDims resourceDimensions) error {
	for i := 0; i < points.Len(); i++ {
		p := points.At(i)
		var value float64
		switch p.ValueType() {
		case pmetric.NumberDataPointValueTypeInt:
			value = float64(p.IntValue())
		case pmetric.NumberDataPointValueTypeDouble:
			value = p.DoubleValue()
		default:
			// NumberDataPointValueTypeEmpty — value slot never set.
			// p.DoubleValue() would return 0 here (safe, no panic), but
			// emitting 0 conflates "not set" with "measured 0" and misleads
			// downstream aggregation. Skip instead.
			logger.Debug("skipping NumberDataPoint with unset value", zap.String("metric", name))
			continue
		}
		stats := nobex.SummaryStatsValue{Min: value, Max: value, Sum: value, Count: 1}
		if err := addSummaryStatsRecord(writer, name, p.Timestamp(), p.Attributes(), stats, resDims, logger); err != nil {
			return err
		}
	}
	return nil
}

// histogramSummaryStats derives the SUMMARY_STATS{min,max,sum,count} tuple
// from a bucket histogram's own count/sum/min/max. Sum defaults to 0 when
// absent (HasSum false). min/max default to the mean (sum/count) when the
// source point doesn't carry them at all (e.g. some Prometheus-sourced
// histograms never set them) — an unconfirmed approximation, not a
// wire-format guarantee.
// Count == 0 leaves min/max at 0 to avoid dividing by zero.
func histogramSummaryStats(
	count uint64, sum float64, hasSum bool, minVal float64, hasMin bool, maxVal float64, hasMax bool,
) nobex.SummaryStatsValue {
	if !hasSum {
		sum = 0
	}
	mean := 0.0
	if count > 0 {
		mean = sum / float64(count)
	}
	if !hasMin {
		minVal = mean
	}
	if !hasMax {
		maxVal = mean
	}
	return nobex.SummaryStatsValue{Min: minVal, Max: maxVal, Sum: sum, Count: int64(count)}
}

// addSummaryStatsRecord writes one ingest record: metadata is the
// datapoint's dt.system.record_metadata attribute (empty when absent);
// payload carries the remaining attributes as dimensions, then the resource's,
// followed by timestamp, metric.key and value — mirroring the shape the receiver's
// convertMetricsBatch expects. There is no wire field for StartTimestamp,
// so it is dropped. A point whose stats are invalid (see
// [isValidSummaryStats]) is skipped without error.
func addSummaryStatsRecord(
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
	return addMetricRecord(writer, name, timestamp, attrs, stats, resDims, "")
}

// addMetricRecord writes one ingest record with the given key and value,
// without validating it. A non-empty le adds the bucket bound dimension,
// which replaces any attribute or resource dimension with the same key.
func addMetricRecord(
	writer *birb.IRBWriter,
	key string,
	timestamp pcommon.Timestamp,
	attrs pcommon.Map,
	stats nobex.SummaryStatsValue,
	resDims resourceDimensions,
	le string,
) error {
	var metadata nobex.ObjectValue
	if rm, ok := attrs.Get(DtSystemRecordMetadata); ok && rm.Type() == pcommon.ValueTypeMap {
		metadata = nxObjectFromPMap(rm.Map())
	}

	fields := make([]nobex.Field, 0, attrs.Len()+3)
	for k, v := range attrs.All() {
		if isReservedMetricPayloadKey(k) {
			continue
		}
		fields = append(fields, nobex.Field{Key: k, Value: nxValueFromPValue(v)})
	}
	// Resource attributes come before the first-class fields and
	// never override the datapoint's own.
	fields = resDims.appendMissing(fields, attrs)
	fields = withBucketBound(fields, le)
	fields = append(fields,
		nobex.Field{Key: Timestamp, Value: nobex.TimestampValue{V: timestamp.AsTime()}}, // nanosecond precision
		nobex.Field{Key: metricKey, Value: nobex.StringValue{V: key}},
		nobex.Field{Key: metricValue, Value: stats},
	)

	return writer.AddRecord(metadata, nobex.ObjectValue{Fields: fields})
}
