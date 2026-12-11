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
	"io"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// irbSpec describes one IRB of a generated bulk.
type irbSpec struct {
	domain  birb.IngestDomainType
	tenant  string
	records int
}

// logsIRB and metricsIRB are shorthands for irbSpec.
func logsIRB(tenantUUID string, records int) irbSpec {
	return irbSpec{domain: birb.IngestDomainTypeLogsGeneric, tenant: tenantUUID, records: records}
}

func metricsIRB(tenantUUID string, records int) irbSpec {
	return irbSpec{domain: birb.IngestDomainTypeMetricsGeneric, tenant: tenantUUID, records: records}
}

// buildBulkBytes encodes a BIRB with one IRB per spec, as it would arrive on
// the wire. Every record carries what the receiver requires (a timestamp and
// content, or a metric key and a SUMMARY_STATS value), so none is dropped.
func buildBulkBytes(t *testing.T, specs ...irbSpec) []byte {
	t.Helper()

	var batches []birb.CompressedBatch
	for _, spec := range specs {
		dtTenant, err := tenant.New(spec.tenant)
		require.NoError(t, err)

		w, err := birb.NewIRBWriter(birb.IngestRecordBatchMetadata{
			RecordType:   spec.domain,
			Tenant:       dtTenant,
			IngestSource: "test",
			BatchUUID:    birb.RandomUUID(),
		})
		require.NoError(t, err)

		for i := range spec.records {
			payload := nobex.ObjectValue{Fields: []nobex.Field{
				{Key: Timestamp, Value: nobex.LongValue{V: int64(1 + i)}},
				{Key: Content, Value: nobex.StringValue{V: "line"}},
			}}
			if spec.domain == birb.IngestDomainTypeMetricsGeneric {
				payload = nobex.ObjectValue{Fields: []nobex.Field{
					{Key: Timestamp, Value: nobex.LongValue{V: int64(1 + i)}},
					{Key: MetricKey, Value: nobex.StringValue{V: "test.metric"}},
					{Key: MetricValue, Value: nobex.SummaryStatsValue{Min: 1, Max: 2, Sum: 3, Count: 2}},
				}}
			}
			require.NoError(t, w.AddRecord(nobex.ObjectValue{}, payload))
		}
		finished, err := w.Finish()
		require.NoError(t, err)
		require.NoError(t, w.Close())
		batches = append(batches, finished...)
	}

	encoded, err := birb.WriteBulk(batches)
	require.NoError(t, err)
	raw, err := io.ReadAll(encoded)
	require.NoError(t, err)
	return raw
}

// buildTwoLogsBulkBytes is a bulk of two single-record logs IRBs.
func buildTwoLogsBulkBytes(t *testing.T, tenantUUID string) []byte {
	t.Helper()
	return buildBulkBytes(t, logsIRB(tenantUUID, 1), logsIRB(tenantUUID, 1))
}

// TestProcessBirb_OneConsumePerBulk: a bulk with two logs IRBs reaches the
// consumer in a single ConsumeLogs call, one resource per IRB, so a persistent
// sending queue pays one enqueue per request rather than one per IRB.
func TestProcessBirb_OneConsumePerBulk(t *testing.T) {
	const tenantUUID = "syn00023"
	r, logsConsumer := newReceiver(tenantUUID)

	r.processBirb(context.Background(), buildTwoLogsBulkBytes(t, tenantUUID), birb.ChecksumNone)

	batches := logsConsumer.GetLogs()
	require.Len(t, batches, 1, "one consumer call per bulk")
	require.Equal(t, 2, batches[0].ResourceLogs().Len(), "one resource per IRB")
	require.Equal(t, 2, batches[0].LogRecordCount())
}

// TestProcessBirb_MaxMergeBytes: IRBs are merged into one consumer call only
// while the merged decoded (protobuf) size stays within max_merge_bytes.
func TestProcessBirb_MaxMergeBytes(t *testing.T) {
	const tenantUUID = "syn00023"
	run := func(t *testing.T, maxMerge int) []plog.Logs {
		t.Helper()
		r, logsConsumer := newReceiver(tenantUUID)
		r.cfg.MaxMergeBytes = maxMerge
		r.processBirb(context.Background(), buildTwoLogsBulkBytes(t, tenantUUID), birb.ChecksumNone)
		return logsConsumer.GetLogs()
	}

	// cap 0 delivers each IRB alone; their sizes give the exact cap boundary.
	single := run(t, 0)
	require.Len(t, single, 2)
	both := logsSizer.LogsSize(single[0]) + logsSizer.LogsSize(single[1])

	tests := []struct {
		name      string
		maxMerge  int
		wantCalls int
	}{
		{name: "default cap merges small IRBs", maxMerge: NewFactory().CreateDefaultConfig().(*Config).MaxMergeBytes, wantCalls: 1},
		{name: "cap exactly at merged size merges", maxMerge: both, wantCalls: 1},
		{name: "cap one byte short splits", maxMerge: both - 1, wantCalls: 2},
		{name: "IRB larger than cap goes alone", maxMerge: 1, wantCalls: 2},
		{name: "zero delivers each IRB separately", maxMerge: 0, wantCalls: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			batches := run(t, tt.maxMerge)
			require.Len(t, batches, tt.wantCalls)
			total := 0
			for _, b := range batches {
				total += b.LogRecordCount()
			}
			require.Equal(t, 2, total, "no records lost or duplicated")
		})
	}
}

// Both signals of one bulk are merged per signal: one ConsumeLogs and one
// ConsumeMetrics call, each with a resource per IRB of its signal. IRBs of a
// foreign tenant are skipped and never merged in.
func TestProcessBirb_MixedSignalsOneCallPerSignal(t *testing.T) {
	const tenantUUID = "syn00023"
	r, logsConsumer := newReceiver(tenantUUID)
	metricsSink := new(consumertest.MetricsSink)
	r.registerMetricsConsumer(metricsSink)

	r.processBirb(context.Background(), buildBulkBytes(t,
		logsIRB(tenantUUID, 3),
		metricsIRB(tenantUUID, 4),
		logsIRB(tenantUUID, 2),
		logsIRB("other999", 5), // foreign tenant
	), birb.ChecksumNone)

	logBatches := logsConsumer.GetLogs()
	require.Len(t, logBatches, 1, "one ConsumeLogs call for the bulk")
	require.Equal(t, 2, logBatches[0].ResourceLogs().Len(), "one resource per own-tenant logs IRB")
	require.Equal(t, 5, logBatches[0].LogRecordCount(), "the foreign tenant's 5 records are not merged in")

	require.Len(t, metricsSink.AllMetrics(), 1, "one ConsumeMetrics call for the bulk")
	require.Equal(t, 4, metricsSink.DataPointCount())
}

// An IRB that fails to decode is dropped on its own: the IRBs around it are
// still merged and delivered.
func TestProcessBirb_FailedIRBDoesNotAffectOthers(t *testing.T) {
	const tenantUUID = "syn00023"
	r, logsConsumer := newReceiver(tenantUUID)

	raw := buildBulkBytes(t, logsIRB(tenantUUID, 50), logsIRB(tenantUUID, 50), logsIRB(tenantUUID, 50))
	bulk, err := birb.ReadBulk(raw)
	require.NoError(t, err)
	middle := bulk.TOC.Entries[1]
	region := bulk.TOC.EncodedSize() + middle.CompressedOffset
	for i := region + 40; i < region+middle.CompressedLength; i++ { // keep the IRB header, wreck the zstd stream
		raw[i] = 0xFF
	}

	r.processBirb(context.Background(), raw, birb.ChecksumNone)

	batches := logsConsumer.GetLogs()
	require.Len(t, batches, 1)
	require.Equal(t, 2, batches[0].ResourceLogs().Len(), "the first and the last IRB")
	require.Equal(t, 100, batches[0].LogRecordCount())
}

// Merging keeps each IRB's batch metadata: every resource's scope carries its
// own batch UUID.
func TestProcessBirb_MergedResourcesKeepTheirBatchMetadata(t *testing.T) {
	const tenantUUID = "syn00023"
	r, logsConsumer := newReceiver(tenantUUID)

	r.processBirb(context.Background(), buildTwoLogsBulkBytes(t, tenantUUID), birb.ChecksumNone)

	batches := logsConsumer.GetLogs()
	require.Len(t, batches, 1)
	require.Equal(t, 2, batches[0].ResourceLogs().Len())

	uuids := map[string]bool{}
	for i := range batches[0].ResourceLogs().Len() {
		attrs := batches[0].ResourceLogs().At(i).ScopeLogs().At(0).Scope().Attributes()
		md, ok := attrs.Get(DtSystemBatchMetadata)
		require.True(t, ok, "resource %d has no batch metadata", i)
		id, ok := md.Map().Get(DtBatchUUID)
		require.True(t, ok, "resource %d has no batch UUID", i)
		uuids[string(id.Bytes().AsRaw())] = true
	}
	require.Len(t, uuids, 2, "each IRB keeps its own batch UUID")
}

// logRecordsCounter returns the value of an otelcol_receiver_*_log_records
// counter, which must have exactly one data point.
func logRecordsCounter(t *testing.T, tt *componenttest.Telemetry, name string) int64 {
	t.Helper()
	m, err := tt.GetMetric(name)
	require.NoError(t, err, "%s not recorded", name)
	sum, ok := m.Data.(metricdata.Sum[int64])
	require.True(t, ok, "%s is not an int64 sum", name)
	require.Len(t, sum.DataPoints, 1, name)
	return sum.DataPoints[0].Value
}

// The standard receiver counters are kept per merged batch: one accepted (or
// refused) count covering every IRB delivered together.
func TestProcessBirb_AccountingCoversTheMergedBatch(t *testing.T) {
	const tenantUUID = "syn00023"

	t.Run("accepted", func(t *testing.T) {
		tt := newTelemetry(t)
		r := newReceiverWithTelemetry(t, tenantUUID, tt)

		r.processBirb(context.Background(), buildTwoLogsBulkBytes(t, tenantUUID), birb.ChecksumNone)

		require.Equal(t, int64(2), logRecordsCounter(t, tt, "otelcol_receiver_accepted_log_records"))
	})

	t.Run("refused", func(t *testing.T) {
		tt := newTelemetry(t)
		r := newReceiverWithTelemetry(t, tenantUUID, tt)
		r.logsConsumer = consumertest.NewErr(errors.New("consume failed"))

		r.processBirb(context.Background(), buildTwoLogsBulkBytes(t, tenantUUID), birb.ChecksumNone)

		require.Equal(t, int64(2), logRecordsCounter(t, tt, "otelcol_receiver_refused_log_records"),
			"a failed delivery refuses the whole merged batch")
	})
}

// A downstream component may modify the pdata it is handed in place (a single
// mutating consumer receives it uncloned). The accepted count must reflect what
// the receiver delivered, not what is left of it afterwards.
func TestProcessBirb_AcceptedCountIgnoresDownstreamMutation(t *testing.T) {
	const tenantUUID = "syn00023"
	tt := newTelemetry(t)
	r := newReceiverWithTelemetry(t, tenantUUID, tt)

	delivered := 0
	dropAll, err := consumer.NewLogs(func(_ context.Context, ld plog.Logs) error {
		delivered += ld.LogRecordCount()
		ld.ResourceLogs().RemoveIf(func(plog.ResourceLogs) bool { return true }) // like a filter that drops everything
		return nil
	})
	require.NoError(t, err)
	r.logsConsumer = dropAll

	r.processBirb(context.Background(), buildTwoLogsBulkBytes(t, tenantUUID), birb.ChecksumNone)

	require.Equal(t, 2, delivered)
	require.Equal(t, int64(2), logRecordsCounter(t, tt, "otelcol_receiver_accepted_log_records"))
}
