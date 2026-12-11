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

package gen

import (
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/stretchr/testify/require"
)

var fixedStart = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// decodedRecord is the payload of one record, materialized as field name ->
// NobeX type plus the few values the tests compare.
type decodedRecord struct {
	types     map[string]nobex.Type
	timestamp time.Time
	content   string
	metricKey string
	generator string
	stats     [4]float64 // min, max, sum, count
}

type decodedIRB struct {
	tenant    string
	domain    birb.IngestDomainType
	source    string
	batchUUID [16]byte
	metadata  []map[string]nobex.Type
	records   []decodedRecord
}

func decode(t *testing.T, data []byte, checksum birb.ChecksumType) []decodedIRB {
	t.Helper()
	bulk, err := birb.ReadBulk(data, birb.WithChecksum(checksum))
	require.NoError(t, err)

	irbs := make([]decodedIRB, 0, len(bulk.TOC.Entries))
	for _, entry := range bulk.TOC.Entries {
		reader, err := bulk.OpenIRBEntry(entry)
		require.NoError(t, err)

		irb := decodedIRB{
			tenant:    tenant.Encode(entry.TenantID),
			domain:    entry.IngestDomainType,
			source:    reader.Metadata.IngestSource,
			batchUUID: [16]byte(entry.BatchUUID),
		}
		for reader.HasNext() {
			md, err := reader.Next()
			require.NoError(t, err)
			irb.metadata = append(irb.metadata, fieldTypes(t, md))

			payload, err := reader.Next()
			require.NoError(t, err)
			rec := decodedRecord{types: fieldTypes(t, payload)}
			if ref, ok := payload.Get(keyTimestamp); ok && ref.Type() == nobex.TypeTimestamp {
				rec.timestamp = ref.Timestamp()
			}
			if ref, ok := payload.Get(keyContent); ok {
				rec.content = ref.Str()
			}
			if ref, ok := payload.Get(keyMetricKey); ok {
				rec.metricKey = ref.Str()
			}
			if ref, ok := payload.Get(GeneratedByKey); ok && ref.Type() == nobex.TypeString {
				rec.generator = ref.Str()
			}
			if ref, ok := payload.Get(keyMetricValue); ok && ref.Type() == nobex.TypeSummaryStats {
				minVal, maxVal, sum, count := ref.SummaryStats()
				rec.stats = [4]float64{minVal, maxVal, sum, float64(count)}
			}
			irb.records = append(irb.records, rec)
		}
		require.NoError(t, reader.Close())
		irbs = append(irbs, irb)
	}
	return irbs
}

func fieldTypes(t *testing.T, obj *nobex.NxRef) map[string]nobex.Type {
	t.Helper()
	types := map[string]nobex.Type{}
	for it := obj.Object(); it.HasNext(); {
		require.NoError(t, it.Next())
		types[it.Key()] = it.Value().Type()
	}
	return types
}

func TestGenerate_LogsRecordsCarryReceiverFields(t *testing.T) {
	data, err := Generate(Options{Type: Logs, RecordsPerIRB: 5, Start: fixedStart})
	require.NoError(t, err)

	irbs := decode(t, data, birb.ChecksumNone)
	require.Len(t, irbs, 1)
	irb := irbs[0]
	require.Equal(t, DefaultTenant, irb.tenant)
	require.Equal(t, birb.IngestDomainTypeLogsGeneric, irb.domain)
	require.Equal(t, DefaultLogSource, irb.source)
	require.Len(t, irb.records, 5)

	for i, rec := range irb.records {
		// The receiver skips records without a timestamp or string content,
		// and reads trace/span ids as ID128/ID64.
		require.Equal(t, nobex.TypeTimestamp, rec.types[keyTimestamp], "record %d", i)
		require.Equal(t, nobex.TypeString, rec.types[keyContent], "record %d", i)
		require.Equal(t, nobex.TypeString, rec.types[keyLoglevel], "record %d", i)
		require.Equal(t, nobex.TypeID128, rec.types[keyTraceID], "record %d", i)
		require.Equal(t, nobex.TypeID64, rec.types[keySpanID], "record %d", i)
		require.NotEmpty(t, rec.content, "record %d", i)
		require.Equal(t, nobex.TypeString, irb.metadata[i][keySource], "record %d metadata", i)
		require.Equal(t, GeneratedByValue, rec.generator, "record %d must be marked as generated", i)
	}

	// Oldest first, 1 ms apart, the newest exactly at Start.
	require.True(t, irb.records[4].timestamp.Equal(fixedStart))
	require.True(t, irb.records[0].timestamp.Equal(fixedStart.Add(-4*time.Millisecond)))
}

func TestGenerate_MetricsRecordsCarryReceiverFields(t *testing.T) {
	names := []string{"a.metric", "b.metric"}
	data, err := Generate(Options{Type: Metrics, RecordsPerIRB: 6, MetricNames: names, Start: fixedStart})
	require.NoError(t, err)

	irbs := decode(t, data, birb.ChecksumNone)
	require.Len(t, irbs, 1)
	require.Equal(t, birb.IngestDomainTypeMetricsGeneric, irbs[0].domain)
	require.Equal(t, DefaultMetricSource, irbs[0].source)
	require.Len(t, irbs[0].records, 6)

	seen := map[string]int{}
	for i, rec := range irbs[0].records {
		require.Equal(t, nobex.TypeTimestamp, rec.types[keyTimestamp], "record %d", i)
		require.Equal(t, nobex.TypeString, rec.types[keyMetricKey], "record %d", i)
		// The receiver drops metric records whose value isn't SUMMARY_STATS.
		require.Equal(t, nobex.TypeSummaryStats, rec.types[keyMetricValue], "record %d", i)

		minVal, maxVal, sum, count := rec.stats[0], rec.stats[1], rec.stats[2], rec.stats[3]
		require.GreaterOrEqual(t, count, 1.0, "record %d", i)
		require.LessOrEqual(t, minVal, maxVal, "record %d", i)
		require.GreaterOrEqual(t, sum, minVal*count-1e-9, "record %d: sum below count*min", i)
		require.LessOrEqual(t, sum, maxVal*count+1e-9, "record %d: sum above count*max", i)
		require.Equal(t, GeneratedByValue, rec.generator, "record %d must be marked as generated", i)
		seen[rec.metricKey]++
	}
	require.Equal(t, map[string]int{"a.metric": 3, "b.metric": 3}, seen, "names are cycled evenly")
}

func TestGenerate_ExplicitSourceOverridesTypeDefault(t *testing.T) {
	for _, typ := range []SignalType{Logs, Metrics} {
		data, err := Generate(Options{Type: typ, Source: "my-source"})
		require.NoError(t, err)
		require.Equal(t, "my-source", decode(t, data, birb.ChecksumNone)[0].source, typ)
	}
}

func TestGenerate_OneGroupOfIRBsPerTenant(t *testing.T) {
	data, err := Generate(Options{
		Type:          Logs,
		Tenants:       []string{"syn00001", "syn00002"},
		IRBsPerTenant: 2,
		RecordsPerIRB: 3,
	})
	require.NoError(t, err)

	irbs := decode(t, data, birb.ChecksumNone)
	require.Len(t, irbs, 4)
	var tenants []string
	uuids := map[[16]byte]bool{}
	for _, irb := range irbs {
		tenants = append(tenants, irb.tenant)
		require.Len(t, irb.records, 3)
		uuids[irb.batchUUID] = true
	}
	require.Equal(t, []string{"syn00001", "syn00001", "syn00002", "syn00002"}, tenants)
	require.Len(t, uuids, 4, "every IRB gets its own batch UUID")
}

func TestGenerate_SameSeedSameRecords(t *testing.T) {
	opts := Options{Type: Logs, IRBsPerTenant: 2, RecordsPerIRB: 4, Seed: 42, Start: fixedStart}

	first, err := Generate(opts)
	require.NoError(t, err)
	second, err := Generate(opts)
	require.NoError(t, err)

	// The bulk UUID is drawn by the birb writer, so compare decoded content
	// rather than raw bytes.
	require.Equal(t, decode(t, first, birb.ChecksumNone), decode(t, second, birb.ChecksumNone))

	opts.Seed = 43
	other, err := Generate(opts)
	require.NoError(t, err)
	require.NotEqual(t, decode(t, first, birb.ChecksumNone), decode(t, other, birb.ChecksumNone))
}

func TestGenerate_AppendsRequestedChecksum(t *testing.T) {
	for _, ct := range []birb.ChecksumType{birb.ChecksumSHA1, birb.ChecksumCRC32C} {
		t.Run(ct.Identifier(), func(t *testing.T) {
			data, err := Generate(Options{Type: Logs, Checksum: ct})
			require.NoError(t, err)

			require.NoError(t, birb.VerifyChecksum(data, ct))
			require.Len(t, decode(t, data, ct), 1)
		})
	}
}

func TestGenerate_RejectsInvalidOptions(t *testing.T) {
	tests := []struct {
		name string
		opts Options
	}{
		{name: "missing type", opts: Options{}},
		{name: "unknown type", opts: Options{Type: "spans"}},
		{name: "invalid tenant", opts: Options{Type: Logs, Tenants: []string{"not a tenant"}}},
		{name: "negative records", opts: Options{Type: Logs, RecordsPerIRB: -1}},
		{name: "negative IRBs", opts: Options{Type: Logs, IRBsPerTenant: -1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Generate(tc.opts)
			require.Error(t, err)
		})
	}
}

func TestParseChecksum(t *testing.T) {
	for in, want := range map[string]birb.ChecksumType{
		"none": birb.ChecksumNone, "sha1": birb.ChecksumSHA1, "CRC32C": birb.ChecksumCRC32C,
	} {
		got, err := ParseChecksum(in)
		require.NoError(t, err, in)
		require.Equal(t, want, got, in)
	}
	_, err := ParseChecksum("md5")
	require.Error(t, err)
}
