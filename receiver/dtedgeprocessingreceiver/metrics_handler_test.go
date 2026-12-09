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
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"
)

// newMetricsRecordDeserializer mirrors newRecordDeserializer (logs_handler_test.go)
// but tags the batch as METRICS.generic.
func newMetricsRecordDeserializer(t *testing.T, values ...nobex.ObjectValue) *birb.IRBReader {
	t.Helper()

	var buf []byte
	for _, v := range values {
		out, err := nobex.Serialize(nobex.DefaultVersion(), v)
		require.NoError(t, err)
		buf = append(buf, out[8:]...)
	}

	deserializer := nobex.NewNxRefDeserializer(buf)

	dtTenant, _ := tenant.New("amy12345")
	metadata := birb.IngestRecordBatchMetadata{
		RecordType:      birb.IngestDomainTypeMetricsGeneric,
		IngestSource:    "my-source",
		BatchProperties: make(map[string]birb.BatchProperty),
		BatchUUID:       uuid.New(),
		Tenant:          dtTenant,
	}

	header := birb.IngestRecordBatchHeaderV2{
		Version:                     1,
		OriginTimestamp:             time.Now().UnixNano(),
		PreviousCheckpoint:          1,
		PreviousCheckpointTimestamp: time.Now().UnixNano(),
	}

	return &birb.IRBReader{
		Header:            header,
		Metadata:          metadata,
		NxRefDeserializer: deserializer,
	}
}

// validMetricPayload builds a METRICS.generic record payload with the fields
// convertMetricsBatch requires (metric.key, value, timestamp) plus one
// dimension.
func validMetricPayload(metricKey string, value nobex.SummaryStatsValue, dimension string) nobex.ObjectValue {
	return nobex.ObjectValue{Fields: []nobex.Field{
		{Key: "host.name", Value: nobex.StringValue{V: dimension}},
		{Key: Timestamp, Value: nobex.LongValue{V: 200}},
		{Key: MetricKey, Value: nobex.StringValue{V: metricKey}},
		{Key: MetricValue, Value: value},
	}}
}

func TestConvertMetricsBatch_GroupsByMetricKey(t *testing.T) {
	// Two records for "requests.count", one for "request.duration" — the
	// first two must land as two data points on the same pmetric.Metric, the
	// third as a separate metric.
	irbReader := newMetricsRecordDeserializer(t,
		nobex.ObjectValue{}, // record metadata (empty)
		validMetricPayload("requests.count", nobex.SummaryStatsValue{Min: 1, Max: 1, Sum: 1, Count: 1}, "host-0"),
		nobex.ObjectValue{},
		validMetricPayload("requests.count", nobex.SummaryStatsValue{Min: 2, Max: 2, Sum: 2, Count: 1}, "host-1"),
		nobex.ObjectValue{},
		validMetricPayload("request.duration", nobex.SummaryStatsValue{Min: 3, Max: 5, Sum: 8, Count: 2}, "host-0"),
	)

	metrics, err := convertMetricsBatch(3, irbReader, zap.NewNop())
	require.NoError(t, err)

	scopeMetrics := metrics.ResourceMetrics().At(0).ScopeMetrics().At(0)
	require.Equal(t, 2, scopeMetrics.Metrics().Len())

	byName := make(map[string]int) // name -> data point count
	for i := 0; i < scopeMetrics.Metrics().Len(); i++ {
		m := scopeMetrics.Metrics().At(i)
		byName[m.Name()] = m.Histogram().DataPoints().Len()
	}
	require.Equal(t, map[string]int{"requests.count": 2, "request.duration": 1}, byName)
}

func TestCreateMetricDataPoint_PopulatesPoint(t *testing.T) {
	irbReader := newMetricsRecordDeserializer(t,
		nobex.ObjectValue{Fields: []nobex.Field{
			{Key: "fixture.metadata.key", Value: nobex.StringValue{V: "present"}},
		}},
		validMetricPayload("myapp.requests.count", nobex.SummaryStatsValue{Min: 1, Max: 5, Sum: 9, Count: 3}, "host-0"),
	)

	metrics, err := convertMetricsBatch(1, irbReader, zap.NewNop())
	require.NoError(t, err)

	scopeMetrics := metrics.ResourceMetrics().At(0).ScopeMetrics().At(0)
	require.Equal(t, 1, scopeMetrics.Metrics().Len())

	metric := scopeMetrics.Metrics().At(0)
	require.Equal(t, "myapp.requests.count", metric.Name())
	require.Equal(t, pmetric.MetricTypeHistogram, metric.Type())
	require.Equal(t, 1, metric.Histogram().DataPoints().Len())

	dp := metric.Histogram().DataPoints().At(0)
	require.Equal(t, uint64(3), dp.Count())
	require.Equal(t, 9.0, dp.Sum())
	require.Equal(t, 1.0, dp.Min())
	require.Equal(t, 5.0, dp.Max())

	// The dimension survives as an attribute.
	host, ok := dp.Attributes().Get("host.name")
	require.True(t, ok)
	require.Equal(t, "host-0", host.Str())

	// metric.key, value and timestamp are consumed, not duplicated as attributes.
	_, ok = dp.Attributes().Get(MetricKey)
	require.False(t, ok)
	_, ok = dp.Attributes().Get(MetricValue)
	require.False(t, ok)
	_, ok = dp.Attributes().Get(Timestamp)
	require.False(t, ok)

	// Record metadata is nested under dt.system.record_metadata, same as logs.
	meta, ok := dp.Attributes().Get(DtSystemRecordMetadata)
	require.True(t, ok)
	fixtureMetaVal, ok := meta.Map().Get("fixture.metadata.key")
	require.True(t, ok)
	require.Equal(t, "present", fixtureMetaVal.Str())
}

func TestConvertMetricsBatch_SkipsRecordsMissingMandatoryFields(t *testing.T) {
	irbReader := newMetricsRecordDeserializer(t,
		nobex.ObjectValue{},
		nobex.ObjectValue{Fields: []nobex.Field{ // missing metric.key
			{Key: Timestamp, Value: nobex.LongValue{V: 200}},
			{Key: MetricValue, Value: nobex.SummaryStatsValue{Min: 1, Max: 1, Sum: 1, Count: 1}},
		}},
		nobex.ObjectValue{},
		nobex.ObjectValue{Fields: []nobex.Field{ // missing value
			{Key: Timestamp, Value: nobex.LongValue{V: 200}},
			{Key: MetricKey, Value: nobex.StringValue{V: "missing.value"}},
		}},
		nobex.ObjectValue{},
		nobex.ObjectValue{Fields: []nobex.Field{ // missing timestamp
			{Key: MetricKey, Value: nobex.StringValue{V: "missing.timestamp"}},
			{Key: MetricValue, Value: nobex.SummaryStatsValue{Min: 1, Max: 1, Sum: 1, Count: 1}},
		}},
		nobex.ObjectValue{},
		validMetricPayload("ok.metric", nobex.SummaryStatsValue{Min: 1, Max: 1, Sum: 1, Count: 1}, "host-0"),
	)

	metrics, err := convertMetricsBatch(4, irbReader, zap.NewNop())
	require.NoError(t, err)

	scopeMetrics := metrics.ResourceMetrics().At(0).ScopeMetrics().At(0)
	require.Equal(t, 1, scopeMetrics.Metrics().Len())
	require.Equal(t, "ok.metric", scopeMetrics.Metrics().At(0).Name())
}

// TestConvertMetricsBatch_SyntheticFixture decodes a birbgen-generated
// METRICS.generic BIRB end to end: two IRBs of four records each, cycling over
// two metric names.
func TestConvertMetricsBatch_SyntheticFixture(t *testing.T) {
	bulk, err := birb.ReadBulk(readFixture(t, "metrics/synthetic-metrics.birb"))
	require.NoError(t, err)
	require.Len(t, bulk.TOC.Entries, 2, "fixture has two batches")

	type metricPoints struct {
		name   string
		points int
	}
	var got []metricPoints
	for _, entry := range bulk.TOC.Entries {
		require.Equal(t, birb.IngestDomainTypeMetricsGeneric, entry.IngestDomainType)

		irbReader, err := bulk.OpenIRBEntry(entry)
		require.NoError(t, err)

		metrics, err := convertMetricsBatch(entry.NumberOfRecords, irbReader, zap.NewNop())
		require.NoError(t, err)
		require.NoError(t, irbReader.Close())

		scopeMetrics := metrics.ResourceMetrics().At(0).ScopeMetrics().At(0)
		for i := 0; i < scopeMetrics.Metrics().Len(); i++ {
			m := scopeMetrics.Metrics().At(i)
			got = append(got, metricPoints{m.Name(), m.Histogram().DataPoints().Len()})
		}
	}

	// Each batch: 4 records over 2 metric names, so 2 data points per metric.
	require.ElementsMatch(t, []metricPoints{
		{"myapp.requests.count", 2},
		{"myapp.request.duration", 2},
		{"myapp.requests.count", 2},
		{"myapp.request.duration", 2},
	}, got)
}
