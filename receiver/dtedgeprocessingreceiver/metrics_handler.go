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
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"
)

// convertMetricsBatch converts the records of one decompressed
// METRICS.generic IRB into pmetric.Metrics.
//
// # Wire contract
//
// The upstream wire contract for METRICS.generic records is the
// Dynatrace Metrics Ingestion Protocol (MINT); see
// https://docs.dynatrace.com/docs/ingest-from/extend-dynatrace/extend-metrics/reference/metric-ingestion-protocol
// for the full spec. Two consequences follow from that spec:
//
//   - The value field is always a NobeX SUMMARY_STATS
//     {min,max,sum,count} tuple — the same shape MINT supports for
//     pre-aggregated gauges ("For the gauge format, you can specify
//     the following statistic summaries: min, max, sum, count"). A
//     record whose value carries any other NobeX type is
//     out-of-contract; extractMetricValue drops it with a DEBUG log.
//   - Aggregation temporality is Delta by contract, not a choice:
//     MINT count values are per-interval deltas ("Data points of the
//     count type are deltas between the previous and current data
//     points"; the protocol has no cumulative counter type), and MINT
//     gauges have no temporality. Neither is expressible on the
//     SUMMARY_STATS wire, so the receiver stamps
//     [pmetric.AggregationTemporalityDelta] unconditionally.
//
// # Batch and record layout
//
// Batch metadata becomes scope attributes (see
// populateBatchScopeAttributes). Each record carries one data
// point for one metric, identified by its metric.key field; records
// sharing a metric.key within the batch are grouped under one
// pmetric.Metric. The SUMMARY_STATS value maps onto a bucket-less
// pmetric.HistogramDataPoint — the only pdata point type that
// carries min/max/sum/count natively (Gauge/Sum have a single
// value, Summary has no min/max). All remaining payload fields
// (everything but metric.key, value, and timestamp) become
// datapoint attributes.
//
// # pdata metric type is not round-tripped
//
// MINT records don't carry OTel pdata metric types, so there is
// no upstream Gauge/Sum/Histogram distinction to recover. The
// receiver maps every record onto a bucket-less
// pmetric.HistogramDataPoint uniformly; downstream consumers
// keyed on metric.Type() see Histogram regardless of the original
// observation.
//
// # Error handling
//
// Records missing a mandatory field (metric.key, value, or
// timestamp) are logged and skipped; a structural read error that
// leaves the parser inconsistent aborts the batch and returns an
// error.
func convertMetricsBatch(numberOfRecords int, irbReader *birb.IRBReader, logger *zap.Logger) (*pmetric.Metrics, error) {
	metrics := pmetric.NewMetrics()
	resourceMetrics := metrics.ResourceMetrics().AppendEmpty()

	// scope level
	scopeMetrics := resourceMetrics.ScopeMetrics().AppendEmpty()
	populateBatchScopeAttributes(scopeMetrics.Scope().Attributes(), numberOfRecords, irbReader)

	// metricsByKey groups same-name records into one pmetric.Metric, the way
	// every OTel metrics producer must (a Metric is a name plus its points,
	// not a single point).
	metricsByKey := make(map[string]pmetric.Metric)

	for irbReader.HasNext() {
		recordMetadata, err := readRecordMetadata(irbReader)
		if err != nil {
			logger.Debug("Failed to read next metadata object", zap.Error(err))
			return nil, err // inconsistent state -> so we abort
		}

		payloadNxRef, err := irbReader.Next() // record payload
		if err != nil {
			logger.Debug("Failed to read next payload object", zap.Error(err))
			return nil, err // inconsistent state -> so we abort
		}

		metricKey, err := extractMetricKey(payloadNxRef)
		if err != nil {
			logger.Debug("Failed to extract metric.key", zap.Error(err))
			continue // skip this record, but keep processing the rest
		}

		timestamp, err := extractTimestamp(payloadNxRef)
		if err != nil {
			logger.Debug("Failed to extract timestamp", zap.Error(err))
			continue // skip this record, but keep processing the rest
		}

		value, err := extractMetricValue(payloadNxRef)
		if err != nil {
			logger.Debug("Failed to extract value", zap.Error(err))
			continue // skip this record, but keep processing the rest
		}

		metric, ok := metricsByKey[metricKey]
		if !ok {
			metric = scopeMetrics.Metrics().AppendEmpty()
			metric.SetName(metricKey)
			metric.SetEmptyHistogram().SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
			metricsByKey[metricKey] = metric
		}

		createMetricDataPoint(metric.Histogram().DataPoints(), *timestamp, value, recordMetadata, payloadNxRef)
	}

	return &metrics, nil
}

// createMetricDataPoint appends one histogram data point built from the
// record's SUMMARY_STATS value. All payload fields other than metric.key,
// value and timestamp become datapoint attributes (dimensions); the record
// metadata is nested under the dt.system.record_metadata attribute.
// recordMetadata is moved into the data point and is empty afterwards.
func createMetricDataPoint(
	dataPoints pmetric.HistogramDataPointSlice,
	timestamp pcommon.Timestamp,
	value *metricSummaryStats,
	recordMetadata *pcommon.Map,
	payloadNxRef *nobex.NxRef,
) {
	dp := dataPoints.AppendEmpty()
	dp.SetTimestamp(timestamp)
	dp.SetCount(uint64(value.count))
	dp.SetSum(value.sum)
	dp.SetMin(value.min)
	dp.SetMax(value.max)

	dimensions := ConvertObjectValue(payloadNxRef)
	dimensions.Remove(MetricKey)
	dimensions.Remove(MetricValue)
	dimensions.Remove(Timestamp)
	dimensions.MoveTo(dp.Attributes())

	metadataMap := dp.Attributes().PutEmptyMap(DtSystemRecordMetadata)
	recordMetadata.MoveTo(metadataMap)
}
