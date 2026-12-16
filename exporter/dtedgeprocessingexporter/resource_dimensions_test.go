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
	"context"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"
)

// payloadField is a decoded payload field: its NobeX type and, for strings, its value.
type payloadField struct {
	typ nobex.Type
	str string
}

// payloadsOf decodes every record payload of the given batches into field maps.
func payloadsOf(t *testing.T, batches ...birb.CompressedBatch) []map[string]payloadField {
	t.Helper()
	var out []map[string]payloadField
	for _, batch := range batches {
		reader, err := birb.OpenIRB(batch.IRBBytes)
		require.NoError(t, err)
		for reader.HasNext() {
			_, err := reader.Next() // record metadata
			require.NoError(t, err)
			payload, err := reader.Next()
			require.NoError(t, err)

			fields := map[string]payloadField{}
			for it := payload.Object(); it.HasNext(); {
				require.NoError(t, it.Next())
				f := payloadField{typ: it.Value().Type()}
				if f.typ == nobex.TypeString {
					f.str = it.Value().Str()
				}
				fields[it.Key()] = f
			}
			out = append(out, fields)
		}
		require.NoError(t, reader.Close())
	}
	return out
}

// newAttrs builds an attribute map from plain Go values.
func newAttrs(t *testing.T, kv map[string]any) pcommon.Map {
	t.Helper()
	m := pcommon.NewMap()
	require.NoError(t, m.FromRaw(kv))
	return m
}

func TestNewResourceDimensions_SelectsEligibleKeys(t *testing.T) {
	attrs := newAttrs(t, map[string]any{
		"service.name":                "svc",
		"k8s.pod.name":                "pod-1",
		"dt.system.added_by_receiver": "x", // would be added by the receiver: reserved namespace
		"dt.temp.scratch":             "x",
		"metric.key":                  "spoof",
		"value":                       "spoof",
		"timestamp":                   "spoof",
		"content":                     "spoof",
		"dt.system.monitoring_source": "carve-out",
	})

	keys := func(d resourceDimensions) []string {
		var out []string
		for _, f := range d.fields {
			out = append(out, f.Key)
		}
		return out
	}

	t.Run("metrics: first-class fields and reserved namespaces are skipped", func(t *testing.T) {
		// dt.system.monitoring_source is the one dt.system.* key a record may carry as a dimension.
		assert.ElementsMatch(t,
			[]string{"service.name", "k8s.pod.name", "content", "dt.system.monitoring_source"},
			keys(newResourceDimensions(attrs, isReservedMetricPayloadKey)))
	})

	t.Run("logs: first-class fields and reserved namespaces are skipped", func(t *testing.T) {
		assert.ElementsMatch(t,
			[]string{"service.name", "k8s.pod.name", "metric.key", "value"},
			keys(newResourceDimensions(attrs, isReservedLogResourceKey)))
	})

	t.Run("nothing eligible gives the zero value", func(t *testing.T) {
		assert.Equal(t, resourceDimensions{}, newResourceDimensions(pcommon.NewMap(), isReservedMetricPayloadKey))
		assert.Equal(t, resourceDimensions{}, newResourceDimensions(
			newAttrs(t, map[string]any{"dt.system.a": "x", "dt.temp.b": "y"}), isReservedMetricPayloadKey))
	})

	t.Run("the zero value is a no-op", func(t *testing.T) {
		var d resourceDimensions
		in := []nobex.Field{{Key: "k"}}
		assert.Equal(t, in, d.appendMissing(in, pcommon.NewMap()))
	})
}

func TestIsReservedLogResourceKey(t *testing.T) {
	for _, key := range []string{
		"content", "timestamp", "loglevel", "status", "trace_id", "span_id", "log.record.original",
		"dt.system.record_metadata", "dt.system.anything", "dt.temp.anything",
	} {
		assert.True(t, isReservedLogResourceKey(key), key)
	}
	for _, key := range []string{"service.name", "k8s.pod.name", "dt.systemx.foo", "dt.tempx.foo", "dt.openpipeline.source"} {
		assert.False(t, isReservedLogResourceKey(key), key)
	}
}

func newTestTenant(t *testing.T) tenant.Tenant {
	t.Helper()
	dtTenant, err := tenant.New("abc12312")
	require.NoError(t, err)
	return dtTenant
}

func TestCreateLogIRB_ResourceAttributes(t *testing.T) {
	res := newAttrs(t, map[string]any{
		"service.name":                "from-resource",
		"k8s.pod.uid":                 "uid-1",
		"host.cpu.count":              int64(8),
		"deployment.canary":           true,
		"dt.system.added_by_receiver": "must-not-leak",
		"content":                     "must-not-override-the-body",
	})
	logs := plog.NewLogs()
	sl := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	for i := 0; i < 2; i++ {
		lr := sl.LogRecords().AppendEmpty()
		lr.Body().SetStr("the line")
		lr.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
		lr.Attributes().PutStr("service.name", "from-record")
	}
	dims := newResourceDimensions(res, isReservedLogResourceKey)

	t.Run("with resource dimensions", func(t *testing.T) {
		batches, err := createLogIRB(newWriter(t), newTestTenant(t), sl, nil, dims)
		require.NoError(t, err)
		payloads := payloadsOf(t, batches...)
		require.Len(t, payloads, 2, "every record gets the resource attributes, not only the first")
		for _, p := range payloads {
			assert.Equal(t, "from-record", p["service.name"].str, "the record's own attribute wins")
			assert.Equal(t, "uid-1", p["k8s.pod.uid"].str)
			assert.Equal(t, nobex.TypeLong, p["host.cpu.count"].typ, "types survive")
			assert.Equal(t, nobex.TypeBool, p["deployment.canary"].typ)
			assert.Equal(t, "the line", p["content"].str, "a reserved key never overrides a first-class field")
			assert.NotContains(t, p, "dt.system.added_by_receiver", "receiver-added attributes are reserved")
		}
	})

	t.Run("zero dimensions leave the records untouched", func(t *testing.T) {
		batches, err := createLogIRB(newWriter(t), newTestTenant(t), sl, nil, resourceDimensions{})
		require.NoError(t, err)
		for _, p := range payloadsOf(t, batches...) {
			assert.NotContains(t, p, "k8s.pod.uid")
			assert.NotContains(t, p, "host.cpu.count")
			assert.Equal(t, "from-record", p["service.name"].str)
		}
	})
}

func TestCreateMetricIRB_ResourceAttributes(t *testing.T) {
	res := newAttrs(t, map[string]any{
		"service.name":                "from-resource",
		"service.instance.id":         "localhost:8888",
		"server.port":                 int64(8888),
		"dt.system.added_by_receiver": "must-not-leak",
		"dt.temp.scratch":             "must-not-leak",
		"metric.key":                  "spoof",
		"value":                       "spoof",
	})
	md := pmetric.NewMetrics()
	sm := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	m := sm.Metrics().AppendEmpty()
	m.SetName("probe.gauge")
	g := m.SetEmptyGauge().DataPoints()
	for i := 0; i < 2; i++ {
		dp := g.AppendEmpty()
		dp.SetDoubleValue(1.5)
		dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
		dp.Attributes().PutStr("service.name", "from-datapoint")
		dp.Attributes().PutStr("dp.attr", "x")
	}
	dims := newResourceDimensions(res, isReservedMetricPayloadKey)

	t.Run("with resource dimensions", func(t *testing.T) {
		batches, err := createMetricIRB(newWriter(t), newTestTenant(t), sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), dims, true)
		require.NoError(t, err)
		payloads := payloadsOf(t, batches...)
		require.Len(t, payloads, 2)
		for _, p := range payloads {
			assert.Equal(t, "from-datapoint", p["service.name"].str, "the datapoint's own attribute wins")
			assert.Equal(t, "localhost:8888", p["service.instance.id"].str)
			assert.Equal(t, nobex.TypeLong, p["server.port"].typ)
			assert.Equal(t, "x", p["dp.attr"].str)
			assert.Equal(t, "probe.gauge", p[metricKey].str, "a resource attribute cannot override the metric name")
			assert.Equal(t, nobex.TypeSummaryStats, p[metricValue].typ, "nor the value")
			assert.NotContains(t, p, "dt.system.added_by_receiver")
			assert.NotContains(t, p, "dt.temp.scratch")
		}
	})

	t.Run("zero dimensions leave the records untouched", func(t *testing.T) {
		batches, err := createMetricIRB(newWriter(t), newTestTenant(t), sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{}, true)
		require.NoError(t, err)
		for _, p := range payloadsOf(t, batches...) {
			assert.NotContains(t, p, "service.instance.id")
			assert.Equal(t, "from-datapoint", p["service.name"].str)
		}
	})
}

func TestCreateSfmMetricIRB_ResourceAttributes(t *testing.T) {
	res := newAttrs(t, map[string]any{
		"service.instance.id":         "localhost:8888",
		"service.name":                "from-resource",
		"server.port":                 int64(8888),
		"long.value":                  strings.Repeat("x", 300),
		"dt.system.added_by_receiver": "must-not-leak",
	})
	build := func(withDatapointAttrs bool) pmetric.ScopeMetrics {
		md := pmetric.NewMetrics()
		sm := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
		m := sm.Metrics().AppendEmpty()
		m.SetName("probe.sfm")
		dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetDoubleValue(2)
		dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
		dp.Attributes().PutStr("dt.managed_by", "bindplane")
		if withDatapointAttrs {
			dp.Attributes().PutStr("service.name", "from-datapoint")
		}
		return sm
	}
	decode := func(t *testing.T, batches []birb.CompressedBatch) decodedSfmRecord {
		t.Helper()
		reader, err := birb.OpenIRB(batches[0].IRBBytes)
		require.NoError(t, err)
		t.Cleanup(func() { _ = reader.Close() })
		require.True(t, reader.HasNext())
		_, err = reader.Next()
		require.NoError(t, err)
		payload, err := reader.Next()
		require.NoError(t, err)
		return decodeSfmPayload(t, payload)
	}
	dims := newResourceDimensions(res, isReservedMetricPayloadKey)

	t.Run("with resource dimensions", func(t *testing.T) {
		sm := build(true)
		batches, err := createSfmMetricIRB(newWriter(t), newTestTenant(t), sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), dims)
		require.NoError(t, err)
		rec := decode(t, batches)
		assert.Equal(t, "from-datapoint", rec.dimensions["service.name"], "the datapoint's own attribute wins")
		assert.Equal(t, "localhost:8888", rec.dimensions["service.instance.id"])
		assert.Equal(t, int64(8888), rec.longs["server.port"], "SFM dimensions keep their type")
		assert.Len(t, rec.dimensions["long.value"], 300, "values are not cut")
		assert.NotContains(t, rec.dimensions, "dt.system.added_by_receiver")
	})

	t.Run("a datapoint without attributes still gets the dimensions", func(t *testing.T) {
		sm := pmetric.NewMetrics().ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
		m := sm.Metrics().AppendEmpty()
		m.SetName("probe.sfm")
		dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetDoubleValue(2)
		dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
		batches, err := createSfmMetricIRB(newWriter(t), newTestTenant(t), sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), dims)
		require.NoError(t, err)
		rec := decode(t, batches)
		assert.Equal(t, "localhost:8888", rec.dimensions["service.instance.id"])
	})

	t.Run("zero dimensions leave the records untouched", func(t *testing.T) {
		sm := build(false)
		batches, err := createSfmMetricIRB(newWriter(t), newTestTenant(t), sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resourceDimensions{})
		require.NoError(t, err)
		rec := decode(t, batches)
		assert.NotContains(t, rec.dimensions, "service.instance.id")
	})
}

// sentPayloads pushes md or logs through the exporter and decodes every record it sent.
func sentPayloads(t *testing.T, e *DtExporter, push func(context.Context) error) []map[string]payloadField {
	t.Helper()
	var bodies [][]byte
	e.httpClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		bodies = append(bodies, body)
		return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody, Header: make(http.Header)}, nil
	})}
	require.NoError(t, push(context.Background()))

	var out []map[string]payloadField
	for _, body := range bodies {
		bulk, err := birb.ReadBulk(body)
		require.NoError(t, err)
		for _, entry := range bulk.TOC.Entries {
			region, err := bulk.IRBRegion(entry)
			require.NoError(t, err)
			out = append(out, payloadsOf(t, birb.CompressedBatch{IRBBytes: region})...)
		}
	}
	return out
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestExporter_ResourceAttributes(t *testing.T) {
	metricsFor := func() pmetric.Metrics {
		md := pmetric.NewMetrics()
		for _, svc := range []string{"svc-a", "svc-b"} { // two resources in one request
			rm := md.ResourceMetrics().AppendEmpty()
			rm.Resource().Attributes().PutStr("service.name", svc)
			if svc == "svc-b" {
				rm.Resource().Attributes().PutStr("only.on.b", "yes")
			}
			m := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
			m.SetName("probe." + svc)
			dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
			dp.SetDoubleValue(1)
			dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
		}
		return md
	}
	logsFor := func() plog.Logs {
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("service.name", "svc-a")
		rl.Resource().Attributes().PutStr("dt.system.added_by_receiver", "must-not-leak")
		lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		lr.Body().SetStr("hello")
		lr.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
		return ld
	}

	t.Run("metrics: each resource's attributes reach only its own records", func(t *testing.T) {
		e := newTestExporter(t, "syn00001")
		byMetric := map[string]map[string]payloadField{}
		for _, p := range sentPayloads(t, e, func(ctx context.Context) error { return e.pushMetrics(ctx, metricsFor()) }) {
			byMetric[p[metricKey].str] = p
		}
		require.Len(t, byMetric, 2)
		assert.Equal(t, "svc-a", byMetric["probe.svc-a"]["service.name"].str)
		assert.NotContains(t, byMetric["probe.svc-a"], "only.on.b", "resource B's attributes must not leak into resource A's records")
		assert.Equal(t, "svc-b", byMetric["probe.svc-b"]["service.name"].str)
		assert.Equal(t, "yes", byMetric["probe.svc-b"]["only.on.b"].str)
	})

	t.Run("logs: copied, except what the receiver reserves", func(t *testing.T) {
		e := newTestExporter(t, "syn00001")
		payloads := sentPayloads(t, e, func(ctx context.Context) error { return e.pushLogs(ctx, logsFor()) })
		require.Len(t, payloads, 1)
		assert.Equal(t, "svc-a", payloads[0]["service.name"].str)
		assert.NotContains(t, payloads[0], "dt.system.added_by_receiver")
	})
}

func TestResourceDimensions_WithScope(t *testing.T) {
	scope := func(name, version string) pcommon.InstrumentationScope {
		s := pcommon.NewInstrumentationScope()
		s.SetName(name)
		s.SetVersion(version)
		return s
	}
	res := newResourceDimensions(newAttrs(t, map[string]any{
		"service.name":   "svc",
		otelScopeNameKey: "from-resource",
		"server.port":    int64(8888),
	}), isReservedMetricPayloadKey)

	t.Run("adds name and version, scope wins over resource", func(t *testing.T) {
		got := res.withScope(scope("io.opentelemetry.http", "1.2.3"))
		fields := map[string]nobex.Value{}
		for _, f := range got.fields {
			fields[f.Key] = f.Value
		}
		assert.Equal(t, map[string]nobex.Value{
			"service.name":      nobex.StringValue{V: "svc"},
			"server.port":       nobex.LongValue{V: 8888},
			otelScopeNameKey:    nobex.StringValue{V: "io.opentelemetry.http"},
			otelScopeVersionKey: nobex.StringValue{V: "1.2.3"},
		}, fields)
		assert.Len(t, got.fields, 4, "the overridden resource key must not be duplicated")
	})

	t.Run("does not modify the resource dimensions it extends", func(t *testing.T) {
		before := slices.Clone(res.fields)
		_ = res.withScope(scope("a", "b"))
		assert.Equal(t, before, res.fields)
	})

	t.Run("empty values are not added", func(t *testing.T) {
		got := res.withScope(scope("only-name", ""))
		var keys []string
		for _, f := range got.fields {
			keys = append(keys, f.Key)
		}
		assert.Contains(t, keys, otelScopeNameKey)
		assert.NotContains(t, keys, otelScopeVersionKey)
		assert.Equal(t, res, res.withScope(scope("", "")), "an empty scope leaves the dimensions as they are")
	})

	t.Run("works without resource dimensions", func(t *testing.T) {
		got := resourceDimensions{}.withScope(scope("lib", ""))
		assert.Equal(t, []nobex.Field{{Key: otelScopeNameKey, Value: nobex.StringValue{V: "lib"}}}, got.fields)
	})

	t.Run("adds scope attributes, skipping reserved keys", func(t *testing.T) {
		s := scope("lib", "1.0")
		s.Attributes().PutStr("library.flavor", "otel")
		s.Attributes().PutInt("library.shards", 3)
		s.Attributes().PutStr("service.name", "from-scope")
		s.Attributes().PutStr(otelScopeVersionKey, "from-attribute")
		s.Attributes().PutEmptyMap("dt.system.batch_metadata").PutStr("src", "x")
		got := res.withScope(s)

		fields := map[string]nobex.Value{}
		for _, f := range got.fields {
			fields[f.Key] = f.Value
		}
		assert.Equal(t, nobex.StringValue{V: "otel"}, fields["library.flavor"])
		assert.Equal(t, nobex.LongValue{V: 3}, fields["library.shards"], "generic dimensions keep their type")
		assert.Equal(t, nobex.StringValue{V: "from-scope"}, fields["service.name"], "a scope attribute wins over the resource")
		assert.Equal(t, nobex.StringValue{V: "from-attribute"}, fields[otelScopeVersionKey], "a scope attribute wins over the built-in version")
		assert.Equal(t, nobex.StringValue{V: "lib"}, fields[otelScopeNameKey])
		assert.NotContains(t, fields, "dt.system.batch_metadata")
		assert.Len(t, got.fields, len(fields), "no key may appear twice")
	})

	t.Run("values are not cut", func(t *testing.T) {
		got := resourceDimensions{}.withScope(scope(strings.Repeat("x", 300), ""))
		assert.Len(t, got.fields[0].Value.(nobex.StringValue).V, 300)
	})
}

func TestExporter_ScopeDimensions(t *testing.T) {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("service.name", "svc")
	for _, tc := range []struct{ metric, scope, version string }{
		{"probe.http", "io.opentelemetry.http", "1.2.3"},
		{"probe.db", "io.opentelemetry.db", ""},
		{"probe.noscope", "", ""},
	} {
		sm := rm.ScopeMetrics().AppendEmpty()
		sm.Scope().SetName(tc.scope)
		sm.Scope().SetVersion(tc.version)
		if tc.scope != "" {
			sm.Scope().Attributes().PutStr("scope.label", tc.scope)
		}
		sm.Scope().Attributes().PutEmptyMap("dt.system.batch_metadata").PutStr("src", "x")
		for _, sfm := range []bool{false, true} {
			m := sm.Metrics().AppendEmpty()
			m.SetName(tc.metric)
			dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
			dp.SetDoubleValue(1)
			dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
			if sfm {
				m.SetName(tc.metric + ".sfm")
				dp.Attributes().PutStr(dtManagedByKey, dtManagedByBindplaneValue)
			}
		}
	}

	e := newTestExporter(t, "syn00001")
	byMetric := map[string]map[string]payloadField{}
	for _, p := range sentPayloads(t, e, func(ctx context.Context) error { return e.pushMetrics(ctx, md) }) {
		byMetric[p[metricKey].str] = p
	}
	require.Len(t, byMetric, 6)
	for _, suffix := range []string{"", ".sfm"} {
		withVersion, db, none := byMetric["probe.http"+suffix], byMetric["probe.db"+suffix], byMetric["probe.noscope"+suffix]
		assert.Equal(t, "io.opentelemetry.http", withVersion[otelScopeNameKey].str)
		assert.Equal(t, "1.2.3", withVersion[otelScopeVersionKey].str)
		assert.Equal(t, "svc", withVersion["service.name"].str, "resource dimensions are kept")
		assert.Equal(t, "io.opentelemetry.db", db[otelScopeNameKey].str, "each scope's name reaches only its own records")
		assert.Equal(t, "io.opentelemetry.http", withVersion["scope.label"].str, "scope attributes become dimensions")
		assert.Equal(t, "io.opentelemetry.db", db["scope.label"].str, "each scope's attributes reach only its own records")
		assert.NotContains(t, none, "scope.label")
		assert.NotContains(t, withVersion, "dt.system.batch_metadata", "reserved scope attributes are not dimensions")
		assert.NotContains(t, db, otelScopeVersionKey)
		assert.NotContains(t, none, otelScopeNameKey)
		assert.NotContains(t, none, otelScopeVersionKey)
	}
}
