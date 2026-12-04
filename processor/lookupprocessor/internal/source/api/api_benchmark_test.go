// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

// benchmarkModes configures the cache for each sub-benchmark. "cache_miss"
// uses a one-entry cache and alternates two keys, so every lookup evicts the
// other key and calls the endpoint.
var benchmarkModes = []struct {
	name  string
	cache func(*lookupsource.CacheConfig)
	keys  []string
}{
	{name: "cache_disabled", cache: func(c *lookupsource.CacheConfig) { c.Enabled = false }, keys: []string{"k0"}},
	{name: "cache_hit", cache: func(*lookupsource.CacheConfig) {}, keys: []string{"k0"}},
	{name: "cache_miss", cache: func(c *lookupsource.CacheConfig) { c.Size = 1 }, keys: []string{"k0", "k1"}},
}

func BenchmarkAPISourceLookup(b *testing.B) {
	for _, mode := range benchmarkModes {
		b.Run(mode.name, func(b *testing.B) {
			source := createBenchmarkSource(b, mode.cache)
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				_, _, _ = source.Lookup(b.Context(), mode.keys[i%len(mode.keys)])
				i++
			}
		})
	}
}

func BenchmarkAPISourceLookupParallel(b *testing.B) {
	for _, mode := range benchmarkModes {
		b.Run(mode.name, func(b *testing.B) {
			source := createBenchmarkSource(b, mode.cache)
			b.ReportAllocs()
			b.SetParallelism(4)
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					_, _, _ = source.Lookup(b.Context(), mode.keys[i%len(mode.keys)])
					i++
				}
			})
		})
	}
}

func createBenchmarkSource(b *testing.B, cache func(*lookupsource.CacheConfig)) lookupsource.Source {
	b.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"host":"web-0","env":"prod","count":42}`))
	}))
	b.Cleanup(server.Close)

	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = server.URL + "/hosts/${key}"
	cache(&cfg.Cache)

	set := lookupsource.CreateSettings{TelemetrySettings: componenttest.NewNopTelemetrySettings()}
	source, err := NewFactory().CreateSource(b.Context(), set, cfg)
	require.NoError(b, err)
	require.NoError(b, source.Start(b.Context(), componenttest.NewNopHost()))
	b.Cleanup(func() { _ = source.Shutdown(b.Context()) })

	// Fail fast if the endpoint is not answering, so the numbers measure lookups.
	_, found, err := source.Lookup(b.Context(), "k0")
	require.NoError(b, err)
	require.True(b, found)
	return source
}
