// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package lookupprocessor

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/processor/processortest"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/storagetest"
)

// TestDNSCacheOpensStorageClient verifies that a dns source with cache.storage
// set opens one storage client, namespaced to the processor, when the
// processors built for every signal share the source.
func TestDNSCacheOpensStorageClient(t *testing.T) {
	testCacheOpensStorageClient(t, "dns", map[string]any{})
}

// TestRedisCacheOpensStorageClient is TestDNSCacheOpensStorageClient for redis.
func TestRedisCacheOpensStorageClient(t *testing.T) {
	testCacheOpensStorageClient(t, "redis", map[string]any{"endpoint": miniredis.RunT(t).Addr()})
}

// TestAPICacheOpensStorageClient is TestDNSCacheOpensStorageClient for api.
func TestAPICacheOpensStorageClient(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	testCacheOpensStorageClient(t, "api", map[string]any{"endpoint": server.URL + "/${key}"})
}

func testCacheOpensStorageClient(t *testing.T, sourceType string, sourceCfg map[string]any) {
	factory := NewFactory()
	settings := processortest.NewNopSettings(metadata.Type)
	settings.ID = component.MustNewIDWithName(metadata.Type.String(), sourceType)

	dir := t.TempDir()
	cfg := factory.CreateDefaultConfig().(*Config)
	raw := map[string]any{
		"cache": map[string]any{
			"enabled": true,
			"size":    10,
			"storage": storagetest.NewStorageID("test").String(),
		},
	}
	maps.Copy(raw, sourceCfg)
	cfg.Source = SourceConfig{Type: sourceType, Config: raw}
	cfg.Lookups = []LookupConfig{testLookupConfig(`resource.attributes["ip"]`)}

	logs, err := factory.CreateLogs(t.Context(), settings, cfg, consumertest.NewNop())
	require.NoError(t, err)
	traces, err := factory.CreateTraces(t.Context(), settings, cfg, consumertest.NewNop())
	require.NoError(t, err)
	metrics, err := factory.CreateMetrics(t.Context(), settings, cfg, consumertest.NewNop())
	require.NoError(t, err)

	host := storagetest.NewStorageHost().WithFileBackedStorageExtension("test", dir)
	procs := []component.Component{logs, traces, metrics}
	for _, proc := range procs {
		require.NoError(t, proc.Start(t.Context(), host))
	}
	for _, proc := range procs {
		require.NoError(t, proc.Shutdown(context.WithoutCancel(t.Context())))
	}

	// The file-backed test client writes its file on Close, named after the
	// kind, component ID and name it was opened with. The shared source opens
	// one client with no name, so the same entries serve every signal.
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	want := fmt.Sprintf("%s_%s_%s_", component.KindProcessor, settings.ID.Type(), settings.ID.Name())
	require.Len(t, entries, 1)
	assert.Equal(t, want, entries[0].Name())
}
