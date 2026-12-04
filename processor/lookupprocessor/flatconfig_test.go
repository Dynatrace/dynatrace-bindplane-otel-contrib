// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package lookupprocessor

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/confmap/confmaptest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor"
	"go.opentelemetry.io/collector/processor/processortest"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/metadata"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/source/api"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/source/redis"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

// fakePuppetDBConfig stands in for a module source registered through
// WithAdditionalSources, with its own non-zero reload default.
type fakePuppetDBConfig struct {
	Endpoint       string            `mapstructure:"endpoint"`
	Facts          map[string]string `mapstructure:"facts"`
	ReloadInterval time.Duration     `mapstructure:"reload_interval"`
}

func (*fakePuppetDBConfig) Validate() error { return nil }

// fakePuppetDBFactory returns, for host "web01", every configured fact under
// its attribute name with the value "<fact>-value".
func fakePuppetDBFactory() lookupsource.SourceFactory {
	return lookupsource.NewSourceFactory(
		"puppetdb",
		func() lookupsource.SourceConfig { return &fakePuppetDBConfig{ReloadInterval: 30 * time.Minute} },
		func(_ context.Context, _ lookupsource.CreateSettings, cfg lookupsource.SourceConfig) (lookupsource.Source, error) {
			facts := cfg.(*fakePuppetDBConfig).Facts
			return lookupsource.NewSource(
				func(_ context.Context, key string) (any, bool, error) {
					if key != "web01" {
						return nil, false, nil
					}
					result := make(map[string]any, len(facts))
					for fact, attr := range facts {
						result[attr] = fact + "-value"
					}
					return result, true, nil
				},
				func() string { return "puppetdb" },
				nil,
				nil,
			), nil
		},
	)
}

// flatTestFactory is the default factory plus the fake puppetdb module source.
func flatTestFactory() processor.Factory {
	return NewFactoryWithOptions(WithAdditionalSources(fakePuppetDBFactory()))
}

func loadBindplaneConfig(t *testing.T, name string) *Config {
	t.Helper()
	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "bindplane_config.yaml"))
	require.NoError(t, err)
	sub, err := cm.Sub(component.MustNewIDWithName(metadata.Type.String(), name).String())
	require.NoError(t, err)
	cfg := flatTestFactory().CreateDefaultConfig().(*Config)
	require.NoError(t, sub.Unmarshal(cfg))
	return cfg
}

func unmarshalConfig(t *testing.T, raw map[string]any) *Config {
	t.Helper()
	cfg := flatTestFactory().CreateDefaultConfig().(*Config)
	require.NoError(t, confmap.NewFromStringMap(raw).Unmarshal(cfg))
	return cfg
}

// decodeSource decodes a resolved source into its source's typed config.
func decodeSource(t *testing.T, src SourceConfig) lookupsource.SourceConfig {
	t.Helper()
	factory := (&lookupProcessorFactory{sources: flatTestFactory().CreateDefaultConfig().(*Config).sources}).sources[src.Type]
	require.NotNil(t, factory, "source %q is registered", src.Type)
	cfg := factory.CreateDefaultConfig()
	require.NoError(t, confmap.NewFromStringMap(src.Config).Unmarshal(cfg))
	return cfg
}

func writeTestFile(t *testing.T, name, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(path, []byte(contents), 0o600))
	return path
}

// TestBindplaneConfigValidation runs the Bindplane lookup processor's config
// validation cases and expects the same outcome for each.
func TestBindplaneConfigValidation(t *testing.T) {
	cases := map[string]error{
		"negative_reload_interval":             errNegativeInterval,
		"missing_field":                        errMissingField,
		"invalid_context":                      errInvalidContext,
		"missing_source":                       errMissingSource,
		"multiple_sources":                     errMultipleSources,
		"invalid_source_type":                  errInvalidSourceType,
		"source_type_mismatch":                 errSourceTypeMismatch,
		"negative_cache_max_entries":           errNegativeCacheMax,
		"valid_cache_max_entries":              errCacheUnsupported,
		"redis_missing_address":                errMissingRedisAddr,
		"api_missing_url":                      errMissingAPIURL,
		"valid_body_context_with_csv":          nil,
		"valid_attributes_context_with_csv":    nil,
		"valid_resource_context_with_csv":      nil,
		"valid_json":                           nil,
		"valid_json_with_explicit_source_type": nil,
		"json_source_type_mismatch":            errSourceTypeMismatch,
		"multiple_sources_csv_and_json":        errMultipleSources,
		"valid_redis":                          nil,
		"valid_api":                            nil,
		"valid_api_with_explicit_source_type":  nil,
		"rendered_csv":                         nil,
		"rendered_json":                        nil,
		"rendered_redis":                       nil,
		"rendered_redis_defaults":              nil,
		"rendered_api":                         nil,
		"rendered_api_zero_defaults":           nil,
		"rendered_puppetdb":                    nil,
	}
	for name, want := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := loadBindplaneConfig(t, name)
			err := cfg.Validate()
			if want != nil {
				require.ErrorIs(t, err, want)
				return
			}
			require.NoError(t, err)
			settings := processortest.NewNopSettings(metadata.Type)
			_, err = flatTestFactory().CreateLogs(t.Context(), settings, cfg, consumertest.NewNop())
			require.NoError(t, err)
		})
	}

	// An empty config names neither shape. The Bindplane processor reports a
	// missing context; here it reports the missing lookup. Both reject it.
	require.Error(t, loadBindplaneConfig(t, "missing_context").Validate())
}

func TestBindplaneConfigResolvesSource(t *testing.T) {
	redisWant := func(mod func(*redis.Config)) *redis.Config {
		cfg := redis.NewFactory().CreateDefaultConfig().(*redis.Config)
		mod(cfg)
		return cfg
	}
	apiWant := func(mod func(*api.Config)) *api.Config {
		cfg := api.NewFactory().CreateDefaultConfig().(*api.Config)
		mod(cfg)
		return cfg
	}

	tests := []struct {
		name       string
		sourceType string
		want       lookupsource.SourceConfig
		background BackgroundStartConfig
	}{
		{
			name:       "rendered_redis",
			sourceType: "redis",
			want: redisWant(func(c *redis.Config) {
				c.Endpoint = "redis.internal:6379"
				c.Username = "svc"
				c.Password = configopaque.String("s3cret")
				c.DB = 2
				c.TLS.Insecure = false
				c.KeyPrefix = "lookup"
				c.DialTimeout = 3 * time.Second
				c.LookupTimeout = 4 * time.Second
				c.Cache.TTL = 10 * time.Minute
				c.Cache.Size = 5000
				storageID := component.MustNewID("file_storage")
				c.Cache.StorageID = &storageID
			}),
			background: BackgroundStartConfig{Enabled: true, RetryInterval: time.Minute},
		},
		{
			name:       "rendered_redis_defaults",
			sourceType: "redis",
			want: redisWant(func(c *redis.Config) {
				c.Endpoint = "redis.internal:6379"
			}),
			background: BackgroundStartConfig{Enabled: true, RetryInterval: time.Minute},
		},
		{
			name:       "rendered_api",
			sourceType: "api",
			want: apiWant(func(c *api.Config) {
				c.Endpoint = "https://cmdb.internal/hosts/${fieldValue}"
				c.Method = http.MethodGet
				c.Headers = configopaque.MapList{{Name: "Authorization", Value: "Bearer token"}}
				c.Timeout = 2 * time.Second
				c.LookupTimeout = 6 * time.Second
				c.MaxRetries = 5
				c.InitialDelay = 50 * time.Millisecond
				c.RetryMultiplier = 3
				c.ResponseMapping = map[string]string{"team": "data.owner.team"}
			}),
			background: BackgroundStartConfig{Enabled: true, RetryInterval: time.Minute},
		},
		{
			name:       "rendered_api_zero_defaults",
			sourceType: "api",
			want: apiWant(func(c *api.Config) {
				c.Endpoint = "https://cmdb.internal/hosts/${fieldValue}"
			}),
			background: BackgroundStartConfig{Enabled: true, RetryInterval: time.Minute},
		},
		{
			name:       "rendered_puppetdb",
			sourceType: "puppetdb",
			want: &fakePuppetDBConfig{
				Endpoint:       "https://puppetdb.internal:8081",
				Facts:          map[string]string{"facts.os.family": "os.family"},
				ReloadInterval: 15 * time.Minute,
			},
			background: BackgroundStartConfig{Enabled: true, RetryInterval: 15 * time.Minute},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := loadBindplaneConfig(t, tt.name)
			resolved, err := cfg.resolve(cfg.sources)
			require.NoError(t, err)
			assert.Equal(t, tt.sourceType, resolved.Source.Type)
			assert.Equal(t, tt.want, decodeSource(t, resolved.Source))
			assert.Equal(t, tt.background, resolved.BackgroundStart)
		})
	}
}

func TestBindplaneConfigResolvesFileSources(t *testing.T) {
	tests := []struct {
		name       string
		want       SourceConfig
		background BackgroundStartConfig
		lookup     LookupConfig
	}{
		{
			name: "rendered_csv",
			want: SourceConfig{Type: "csv", Config: map[string]any{
				"path":               "/etc/otel/lookups.csv",
				"has_header":         true,
				"key_column":         "ip",
				"exclude_key_column": true,
				"reload_interval":    30 * time.Second,
			}},
			background: BackgroundStartConfig{Enabled: true, RetryInterval: 30 * time.Second},
			lookup: LookupConfig{
				Key: `log.attributes["ip"]`, Context: ContextRecord,
				stringKeyOnly: true,
			},
		},
		{
			name: "rendered_json",
			want: SourceConfig{Type: "json", Config: map[string]any{
				"path":            "/etc/otel/lookups.json",
				"string_values":   true,
				"object_entries":  true,
				"reload_interval": 2 * time.Minute,
			}},
			background: BackgroundStartConfig{Enabled: true, RetryInterval: 2 * time.Minute},
			lookup: LookupConfig{
				Key: `resource.attributes["host.name"]`, Context: ContextResource,
				stringKeyOnly: true, perResource: true,
			},
		},
		{
			// A file source without a reload_interval gets the Bindplane 60s.
			name: "valid_attributes_context_with_csv",
			want: SourceConfig{Type: "csv", Config: map[string]any{
				"path":               "csv",
				"has_header":         true,
				"key_column":         "field",
				"exclude_key_column": true,
				"reload_interval":    time.Minute,
			}},
			background: BackgroundStartConfig{Enabled: true, RetryInterval: time.Minute},
			lookup: LookupConfig{
				Key: `log.attributes["field"]`, Context: ContextRecord,
				stringKeyOnly: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := loadBindplaneConfig(t, tt.name)
			resolved, err := cfg.resolve(cfg.sources)
			require.NoError(t, err)
			assert.Equal(t, tt.want, resolved.Source)
			assert.Equal(t, tt.background, resolved.BackgroundStart)
			lookups, err := resolved.lookupsFor(signalLogs)
			require.NoError(t, err)
			assert.Equal(t, []LookupConfig{tt.lookup}, lookups)
		})
	}
}

func TestFlatLookupKeyPerSignal(t *testing.T) {
	tests := []struct {
		context string
		signal  string
		want    LookupConfig
		wantErr error
	}{
		{flatContextAttributes, signalLogs, LookupConfig{Key: `log.attributes["k"]`, Context: ContextRecord}, nil},
		{flatContextAttributes, signalTraces, LookupConfig{Key: `span.attributes["k"]`, Context: ContextRecord}, nil},
		{flatContextAttributes, signalMetrics, LookupConfig{Key: `datapoint.attributes["k"]`, Context: ContextRecord}, nil},
		{flatContextResource, signalLogs, LookupConfig{Key: `resource.attributes["k"]`, Context: ContextResource, perResource: true}, nil},
		{flatContextResource, signalTraces, LookupConfig{Key: `resource.attributes["k"]`, Context: ContextResource, perResource: true}, nil},
		{flatContextResource, signalMetrics, LookupConfig{Key: `resource.attributes["k"]`, Context: ContextResource, perResource: true}, nil},
		{flatContextBody, signalLogs, LookupConfig{Key: `log.body["k"]`, Context: ContextBody}, nil},
		{flatContextBody, signalTraces, LookupConfig{}, errInvalidContext},
		{flatContextBody, signalMetrics, LookupConfig{}, errInvalidContext},
	}
	for _, tt := range tests {
		t.Run(tt.context+"/"+tt.signal, func(t *testing.T) {
			cfg := unmarshalConfig(t, map[string]any{
				"context": tt.context, "field": "k",
				"source": map[string]any{"type": "yaml", "path": "x"},
			})
			resolved, err := cfg.resolve(cfg.sources)
			require.NoError(t, err)
			lookups, err := resolved.lookupsFor(tt.signal)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			tt.want.stringKeyOnly = true
			assert.Equal(t, []LookupConfig{tt.want}, lookups)
		})
	}

	// Quotes and backslashes in the field name are escaped in the key.
	cfg := unmarshalConfig(t, map[string]any{
		"context": flatContextAttributes, "field": `a"b\c`,
		"source": map[string]any{"type": "yaml", "path": "x"},
	})
	resolved, err := cfg.resolve(cfg.sources)
	require.NoError(t, err)
	lookups, err := resolved.lookupsFor(signalLogs)
	require.NoError(t, err)
	require.Len(t, lookups, 1)
	assert.Equal(t, `log.attributes["a\"b\\c"]`, lookups[0].Key)
}

func TestFlatConfigConflicts(t *testing.T) {
	csvSource := map[string]any{"type": "csv", "path": "p", "key_column": "ip"}
	tests := []struct {
		name    string
		raw     map[string]any
		wantErr error
		wantMsg string
	}{
		{
			name:    "source block and source",
			raw:     map[string]any{"context": "attributes", "field": "ip", "csv": "p", "source": csvSource},
			wantErr: errSourceDefinedTwice,
		},
		{
			name: "context and field with lookups",
			raw: map[string]any{
				"context": "attributes", "field": "ip", "source": csvSource,
				"lookups": []any{map[string]any{"key": `log.attributes["ip"]`}},
			},
			wantErr: errLookupDefinedTwice,
		},
		{
			name: "field alone with lookups",
			raw: map[string]any{
				"field": "ip", "source": csvSource,
				"lookups": []any{map[string]any{"key": `log.attributes["ip"]`}},
			},
			wantErr: errLookupDefinedTwice,
		},
		{
			name: "top-level cache and source block cache",
			raw: map[string]any{
				"context": "attributes", "field": "ip", "cache_ttl": "1m",
				"redis": map[string]any{"address": "localhost:6379", "cache": map[string]any{"ttl": "2m"}},
			},
			wantErr: errCacheDefinedTwice,
		},
		{
			name: "top-level storage and source cache",
			raw: map[string]any{
				"context": "attributes", "field": "ip", "storage": "file_storage",
				"source": map[string]any{"type": "redis", "endpoint": "localhost:6379", "cache": map[string]any{"enabled": true}},
			},
			wantErr: errCacheDefinedTwice,
		},
		{
			name: "top-level reload_interval and source reload_interval",
			raw: map[string]any{
				"context": "attributes", "field": "ip", "reload_interval": "2m",
				"source": map[string]any{"type": "csv", "path": "p", "key_column": "ip", "reload_interval": "1m"},
			},
			wantErr: errReloadDefinedTwice,
		},
		{
			name:    "source_type does not match source",
			raw:     map[string]any{"context": "attributes", "field": "ip", "source_type": "json", "source": csvSource},
			wantErr: errSourceTypeMismatch,
		},
		{
			name:    "source_type names no registered source",
			raw:     map[string]any{"context": "attributes", "field": "ip", "source_type": "bogus", "source": csvSource},
			wantErr: errInvalidSourceType,
		},
		{
			name:    "unknown top-level key",
			raw:     map[string]any{"context": "attributes", "field": "ip", "csv": "p", "bogus": "x"},
			wantMsg: `"bogus"`,
		},
		{
			name: "unknown top-level key with lookups",
			raw: map[string]any{
				"bogus":   map[string]any{"a": 1},
				"lookups": []any{map[string]any{"key": `log.attributes["ip"]`}},
			},
			wantMsg: `"bogus"`,
		},
		{
			name:    "source block that is neither a path nor a map",
			raw:     map[string]any{"context": "attributes", "field": "ip", "csv": []any{"a"}},
			wantMsg: `"csv"`,
		},
		{
			name:    "flat source block without a lookup",
			raw:     map[string]any{"csv": "p"},
			wantErr: errMissingContext,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := unmarshalConfig(t, tt.raw).Validate()
			require.Error(t, err)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}
			if tt.wantMsg != "" {
				require.ErrorContains(t, err, tt.wantMsg)
			}
		})
	}
}

func TestFlatConfigMelding(t *testing.T) {
	t.Run("source_type matches source", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{
			"context": "attributes", "field": "ip", "source_type": "csv",
			"source": map[string]any{"type": "csv", "path": "p", "key_column": "ip"},
		})
		require.NoError(t, cfg.Validate())
	})

	t.Run("source keeps upstream defaults", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{
			"context": "attributes", "field": "ip",
			"source": map[string]any{"type": "csv", "path": "p", "key_column": "ip"},
		})
		resolved, err := cfg.resolve(cfg.sources)
		require.NoError(t, err)
		// The flat lookup still leaves the matched column out of the result.
		assert.Equal(t, SourceConfig{Type: "csv", Config: map[string]any{
			"path": "p", "key_column": "ip", "exclude_key_column": true,
		}}, resolved.Source)
		assert.Equal(t, BackgroundStartConfig{RetryInterval: 30 * time.Second}, resolved.BackgroundStart)
	})

	t.Run("top-level settings apply to source", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{
			"reload_interval": "5m", "cache_ttl": "1m", "cache_enabled": false,
			"source":  map[string]any{"type": "redis", "endpoint": "localhost:6379"},
			"lookups": []any{map[string]any{"key": `log.attributes["ip"]`}},
		})
		resolved, err := cfg.resolve(cfg.sources)
		require.NoError(t, err)
		got := decodeSource(t, resolved.Source).(*redis.Config)
		assert.False(t, got.Cache.Enabled)
		assert.Equal(t, time.Minute, got.Cache.TTL)
		// redis has no reload_interval, so the setting does not apply.
		assert.NotContains(t, resolved.Source.Config, "reload_interval")
	})

	t.Run("source block with lookups", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{
			"csv":     map[string]any{"path": "p", "key_column": "ip"},
			"lookups": []any{map[string]any{"key": `log.attributes["ip"]`}},
		})
		resolved, err := cfg.resolve(cfg.sources)
		require.NoError(t, err)
		assert.Equal(t, SourceConfig{Type: "csv", Config: map[string]any{
			"path": "p", "has_header": true, "key_column": "ip", "reload_interval": time.Minute,
		}}, resolved.Source)
		assert.True(t, resolved.BackgroundStart.Enabled)
	})

	t.Run("source block as a map", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{
			"context": "attributes", "field": "ip",
			"yaml": map[string]any{"path": "p", "reload_interval": "10s"},
		})
		resolved, err := cfg.resolve(cfg.sources)
		require.NoError(t, err)
		assert.Equal(t, SourceConfig{Type: "yaml", Config: map[string]any{"path": "p", "reload_interval": "10s"}}, resolved.Source)
		assert.Equal(t, BackgroundStartConfig{Enabled: true, RetryInterval: 10 * time.Second}, resolved.BackgroundStart)
	})

	t.Run("explicit background_start wins", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{
			"context": "attributes", "field": "ip", "csv": "p",
			"background_start": map[string]any{"enabled": false},
		})
		resolved, err := cfg.resolve(cfg.sources)
		require.NoError(t, err)
		assert.False(t, resolved.BackgroundStart.Enabled)
	})

	t.Run("module source keeps its reload default", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{
			"context": "resource.attributes", "field": "host.name",
			"puppetdb": map[string]any{"endpoint": "https://puppetdb:8081"},
		})
		resolved, err := cfg.resolve(cfg.sources)
		require.NoError(t, err)
		assert.Equal(t, 30*time.Minute, decodeSource(t, resolved.Source).(*fakePuppetDBConfig).ReloadInterval)
		assert.Equal(t, BackgroundStartConfig{Enabled: true, RetryInterval: 30 * time.Minute}, resolved.BackgroundStart)
	})

	t.Run("flat dns routes like source dns", func(t *testing.T) {
		lookups := []any{map[string]any{"key": `log.attributes["ip"]`}}
		flat := unmarshalConfig(t, map[string]any{"dns": map[string]any{"record_type": "PTR"}, "lookups": lookups})
		src := unmarshalConfig(t, map[string]any{"source": map[string]any{"type": "dns", "record_type": "PTR"}, "lookups": lookups})
		flatResolved, err := flat.resolve(flat.sources)
		require.NoError(t, err)
		srcResolved, err := src.resolve(src.sources)
		require.NoError(t, err)
		assert.Equal(t, decodeSource(t, srcResolved.Source), decodeSource(t, flatResolved.Source))
	})
}

// TestFlatCSVKeyColumn covers how field and key_column share the key: field
// names the telemetry field the key is read from and, unless key_column or
// key_column_index is set, also the CSV column it is matched against.
func TestFlatCSVKeyColumn(t *testing.T) {
	lookups := []any{map[string]any{"key": `log.attributes["ip"]`}}
	tests := []struct {
		name       string
		raw        map[string]any
		wantSource map[string]any
		wantLookup LookupConfig
	}{
		{
			name:       "field names the column",
			raw:        map[string]any{"context": "attributes", "field": "ip", "csv": "p"},
			wantSource: map[string]any{"key_column": "ip", "exclude_key_column": true},
			wantLookup: LookupConfig{
				Key: `log.attributes["ip"]`, Context: ContextRecord,
				stringKeyOnly: true,
			},
		},
		{
			name:       "key_column overrides the column",
			raw:        map[string]any{"context": "attributes", "field": "host", "csv": map[string]any{"path": "p", "key_column": "ip"}},
			wantSource: map[string]any{"key_column": "ip", "exclude_key_column": true},
			wantLookup: LookupConfig{
				Key: `log.attributes["host"]`, Context: ContextRecord,
				stringKeyOnly: true,
			},
		},
		{
			name:       "key_column equal to field",
			raw:        map[string]any{"context": "attributes", "field": "ip", "csv": map[string]any{"path": "p", "key_column": "ip"}},
			wantSource: map[string]any{"key_column": "ip", "exclude_key_column": true},
			wantLookup: LookupConfig{
				Key: `log.attributes["ip"]`, Context: ContextRecord,
				stringKeyOnly: true,
			},
		},
		{
			// The column's name is only known once the file is read, so the
			// source leaves it out of each row.
			name:       "key_column_index overrides the column",
			raw:        map[string]any{"context": "attributes", "field": "host", "csv": map[string]any{"path": "p", "key_column_index": 1}},
			wantSource: map[string]any{"key_column_index": 1, "exclude_key_column": true},
			wantLookup: LookupConfig{Key: `log.attributes["host"]`, Context: ContextRecord, stringKeyOnly: true},
		},
		{
			name:       "key_column with lookups",
			raw:        map[string]any{"csv": map[string]any{"path": "p", "key_column": "ip"}, "lookups": lookups},
			wantSource: map[string]any{"key_column": "ip"},
			wantLookup: LookupConfig{Key: `log.attributes["ip"]`},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := unmarshalConfig(t, tt.raw)
			require.NoError(t, cfg.Validate())
			resolved, err := cfg.resolve(cfg.sources)
			require.NoError(t, err)
			want := map[string]any{"path": "p", "has_header": true, "reload_interval": time.Minute}
			maps.Copy(want, tt.wantSource)
			assert.Equal(t, SourceConfig{Type: "csv", Config: want}, resolved.Source)
			got, err := resolved.lookupsFor(signalLogs)
			require.NoError(t, err)
			assert.Equal(t, []LookupConfig{tt.wantLookup}, got)
		})
	}

	t.Run("source with field excludes the key column", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{
			"context": "attributes", "field": "host",
			"source": map[string]any{"type": "csv", "path": "p", "key_column": "ip"},
		})
		resolved, err := cfg.resolve(cfg.sources)
		require.NoError(t, err)
		assert.Equal(t, true, resolved.Source.Config["exclude_key_column"])
	})

	for name, block := range map[string]any{"path": "/etc/otel/hosts.csv", "map without key_column": map[string]any{"path": "/etc/otel/hosts.csv"}} {
		t.Run("lookups need a key column with a "+name, func(t *testing.T) {
			cfg := unmarshalConfig(t, map[string]any{"csv": block, "lookups": lookups})
			err := cfg.Validate()
			require.ErrorContains(t, err, "csv: {path: /etc/otel/hosts.csv, key_column: <column>}")
		})
	}
}

// newObservedSettings returns processor settings whose logger records warnings.
func newObservedSettings() (processor.Settings, *observer.ObservedLogs) {
	core, logs := observer.New(zapcore.WarnLevel)
	settings := processortest.NewNopSettings(metadata.Type)
	settings.Logger = zap.New(core)
	return settings, logs
}

// cachedModuleConfig stands in for a module source that exposes a cache.
type cachedModuleConfig struct {
	Cache lookupsource.CacheConfig `mapstructure:"cache"`
}

func (*cachedModuleConfig) Validate() error { return nil }

func TestFlatCacheSettingsRejectedForResidentSource(t *testing.T) {
	csvPath := writeTestFile(t, "lookup.csv", "ip,env\n0.0.0.0,prod\n")
	jsonPath := writeTestFile(t, "lookup.json", `{"0.0.0.0": {"env": "prod"}}`)
	yamlPath := writeTestFile(t, "lookup.yaml", "\"0.0.0.0\":\n  env: prod\n")
	sources := map[string]map[string]any{
		"csv":    {"csv": csvPath},
		"json":   {"json": jsonPath},
		"yaml":   {"yaml": yamlPath},
		"source": {"source": map[string]any{"type": "csv", "path": csvPath, "key_column": "ip"}},
	}
	keys := []struct {
		name string
		conf map[string]any
		want []string
	}{
		{"cache_enabled true", map[string]any{"cache_enabled": true}, []string{"cache_enabled"}},
		{"cache_enabled false", map[string]any{"cache_enabled": false}, []string{"cache_enabled"}},
		{"cache_ttl zero", map[string]any{"cache_ttl": "0s"}, []string{"cache_ttl"}},
		{
			"all three keys",
			map[string]any{"cache_enabled": true, "cache_ttl": "1m", "cache_max_entries": 10},
			[]string{"cache_enabled", "cache_ttl", "cache_max_entries"},
		},
		{"storage", map[string]any{"storage": "file_storage"}, []string{"storage"}},
	}
	for sourceName, source := range sources {
		for _, tt := range keys {
			t.Run(sourceName+"/"+tt.name, func(t *testing.T) {
				raw := map[string]any{"context": "attributes", "field": "ip"}
				maps.Copy(raw, source)
				maps.Copy(raw, tt.conf)
				err := unmarshalConfig(t, raw).Validate()
				require.ErrorIs(t, err, errCacheUnsupported)
				typ := sourceName
				if typ == "source" {
					typ = "csv"
				}
				require.ErrorContains(t, err, fmt.Sprintf("%s source", typ))
				require.ErrorContains(t, err, strings.Join(tt.want, ", "))
			})
		}
	}

	t.Run("defaults do not count as set", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{"context": "attributes", "field": "ip", "csv": csvPath})
		require.NoError(t, cfg.Validate())
		settings, logs := newObservedSettings()
		_, err := flatTestFactory().CreateLogs(t.Context(), settings, cfg, consumertest.NewNop())
		require.NoError(t, err)
		require.Empty(t, logs.All())
	})

	moduleFactory := lookupsource.NewSourceFactory(
		"cachedmodule",
		func() lookupsource.SourceConfig { return &cachedModuleConfig{} },
		func(context.Context, lookupsource.CreateSettings, lookupsource.SourceConfig) (lookupsource.Source, error) {
			return lookupsource.NewSource(nil, nil, nil, nil), nil
		},
	)
	cached := map[string]map[string]any{
		"redis":        {"redis": map[string]any{"address": "127.0.0.1:6379"}},
		"api":          {"api": map[string]any{"url": "http://localhost/${fieldValue}"}},
		"dns":          {"dns": map[string]any{"record_type": "PTR"}},
		"cachedmodule": {"cachedmodule": map[string]any{}},
	}
	for name, source := range cached {
		t.Run("cached source "+name+" maps the keys", func(t *testing.T) {
			raw := map[string]any{"context": "attributes", "field": "ip", "cache_enabled": true, "cache_ttl": "1m", "cache_max_entries": 10}
			maps.Copy(raw, source)
			cfg := NewFactoryWithOptions(WithAdditionalSources(moduleFactory)).CreateDefaultConfig().(*Config)
			require.NoError(t, confmap.NewFromStringMap(raw).Unmarshal(cfg))
			require.NoError(t, cfg.Validate())
			resolved, err := cfg.resolve(cfg.sources)
			require.NoError(t, err)
			assert.Equal(t, map[string]any{"enabled": true, "ttl": time.Minute, "size": 10}, resolved.Source.Config["cache"])

			settings, logs := newObservedSettings()
			_, err = NewFactoryWithOptions(WithAdditionalSources(moduleFactory)).CreateLogs(t.Context(), settings, cfg, consumertest.NewNop())
			require.NoError(t, err)
			for _, entry := range logs.All() {
				require.NotContains(t, entry.Message, "cache settings do not apply")
			}
		})
	}
}

// startLogs creates and starts a logs processor for cfg.
func startLogs(t *testing.T, cfg *Config) (processor.Logs, *consumertest.LogsSink) {
	t.Helper()
	sink := new(consumertest.LogsSink)
	proc, err := flatTestFactory().CreateLogs(t.Context(), processortest.NewNopSettings(metadata.Type), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, proc.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, proc.Shutdown(context.WithoutCancel(t.Context()))) })
	return proc, sink
}

// consumeLogsUntil sends fresh logs until ready reports the output enriched,
// since a source started in the background loads asynchronously.
func consumeLogsUntil(t *testing.T, cfg *Config, newLogs func() plog.Logs, ready func(plog.Logs) bool) plog.Logs {
	t.Helper()
	proc, sink := startLogs(t, cfg)
	return pollLogs(t, proc, sink, newLogs, ready)
}

func pollLogs(t *testing.T, proc processor.Logs, sink *consumertest.LogsSink, newLogs func() plog.Logs, ready func(plog.Logs) bool) plog.Logs {
	t.Helper()
	var out plog.Logs
	require.Eventually(t, func() bool {
		sink.Reset()
		if err := proc.ConsumeLogs(t.Context(), newLogs()); err != nil {
			return false
		}
		out = sink.AllLogs()[0]
		return ready(out)
	}, 5*time.Second, 10*time.Millisecond)
	return out
}

func consumeTracesUntil(t *testing.T, cfg *Config, newTraces func() ptrace.Traces, ready func(ptrace.Traces) bool) ptrace.Traces {
	t.Helper()
	sink := new(consumertest.TracesSink)
	proc, err := flatTestFactory().CreateTraces(t.Context(), processortest.NewNopSettings(metadata.Type), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, proc.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, proc.Shutdown(context.WithoutCancel(t.Context()))) })
	var out ptrace.Traces
	require.Eventually(t, func() bool {
		sink.Reset()
		if err := proc.ConsumeTraces(t.Context(), newTraces()); err != nil {
			return false
		}
		out = sink.AllTraces()[0]
		return ready(out)
	}, 5*time.Second, 10*time.Millisecond)
	return out
}

func consumeMetricsUntil(t *testing.T, cfg *Config, newMetrics func() pmetric.Metrics, ready func(pmetric.Metrics) bool) pmetric.Metrics {
	t.Helper()
	sink := new(consumertest.MetricsSink)
	proc, err := flatTestFactory().CreateMetrics(t.Context(), processortest.NewNopSettings(metadata.Type), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, proc.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, proc.Shutdown(context.WithoutCancel(t.Context()))) })
	var out pmetric.Metrics
	require.Eventually(t, func() bool {
		sink.Reset()
		if err := proc.ConsumeMetrics(t.Context(), newMetrics()); err != nil {
			return false
		}
		out = sink.AllMetrics()[0]
		return ready(out)
	}, 5*time.Second, 10*time.Millisecond)
	return out
}

const bindplaneTestCSV = "ip,env,region\n0.0.0.0,prod,us-west\n"

var bindplaneTestEnriched = map[string]any{"ip": "0.0.0.0", "env": "prod", "region": "us-west"}

func hasEnv(m map[string]any) bool { _, ok := m["env"]; return ok }

// The tests below port the Bindplane lookup processor's processor tests
// through the flat shape.

func TestFlatProcessLogs(t *testing.T) {
	path := writeTestFile(t, "lookup.csv", bindplaneTestCSV)

	t.Run("resource context", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{"context": "resource.attributes", "field": "ip", "csv": path})
		// A resource without log records is still enriched.
		out := consumeLogsUntil(t, cfg, func() plog.Logs {
			ld := plog.NewLogs()
			ld.ResourceLogs().AppendEmpty().Resource().Attributes().PutStr("ip", "0.0.0.0")
			return ld
		}, func(ld plog.Logs) bool { return hasEnv(ld.ResourceLogs().At(0).Resource().Attributes().AsRaw()) })
		assert.Equal(t, bindplaneTestEnriched, out.ResourceLogs().At(0).Resource().Attributes().AsRaw())
	})

	t.Run("attributes context", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{"context": "attributes", "field": "ip", "csv": path})
		out := consumeLogsUntil(t, cfg, func() plog.Logs {
			ld := plog.NewLogs()
			lr := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			lr.Attributes().PutStr("ip", "0.0.0.0")
			lr.Attributes().PutStr("host", "localhost")
			return ld
		}, func(ld plog.Logs) bool {
			return hasEnv(ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().AsRaw())
		})
		want := maps.Clone(bindplaneTestEnriched)
		want["host"] = "localhost"
		assert.Equal(t, want, out.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().AsRaw())
	})

	t.Run("body context", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{"context": "body", "field": "ip", "csv": path})
		out := consumeLogsUntil(t, cfg, func() plog.Logs {
			ld := plog.NewLogs()
			lr := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			lr.Body().SetEmptyMap().PutStr("ip", "0.0.0.0")
			return ld
		}, func(ld plog.Logs) bool {
			return hasEnv(ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Map().AsRaw())
		})
		assert.Equal(t, bindplaneTestEnriched, out.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Map().AsRaw())
	})

	t.Run("key_column overrides the matched column", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{
			"context": "attributes", "field": "host",
			"csv": map[string]any{"path": path, "key_column": "ip"},
		})
		out := consumeLogsUntil(t, cfg, func() plog.Logs {
			ld := plog.NewLogs()
			lr := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			lr.Attributes().PutStr("host", "0.0.0.0")
			return ld
		}, func(ld plog.Logs) bool {
			return hasEnv(ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().AsRaw())
		})
		// The matched ip column is not written back.
		assert.Equal(t, map[string]any{"host": "0.0.0.0", "env": "prod", "region": "us-west"},
			out.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().AsRaw())
	})

	t.Run("key_column_index overrides the matched column", func(t *testing.T) {
		path := writeTestFile(t, "lookup.csv", "env,ip,region\nprod,0.0.0.0,us-west\n")
		cfg := unmarshalConfig(t, map[string]any{
			"context": "attributes", "field": "host",
			"csv": map[string]any{"path": path, "key_column_index": 1},
		})
		out := consumeLogsUntil(t, cfg, func() plog.Logs {
			ld := plog.NewLogs()
			lr := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			lr.Attributes().PutStr("host", "0.0.0.0")
			return ld
		}, func(ld plog.Logs) bool {
			return hasEnv(ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().AsRaw())
		})
		// The ip column, found by index, is not written back.
		assert.Equal(t, map[string]any{"host": "0.0.0.0", "env": "prod", "region": "us-west"},
			out.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().AsRaw())
	})

	t.Run("non-string key is not looked up", func(t *testing.T) {
		path := writeTestFile(t, "lookup.csv", bindplaneTestCSV+"7,dev,eu-west\n")
		cfg := unmarshalConfig(t, map[string]any{"context": "attributes", "field": "ip", "csv": path})
		out := consumeLogsUntil(t, cfg, func() plog.Logs {
			ld := plog.NewLogs()
			records := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
			records.AppendEmpty().Attributes().PutInt("ip", 7)
			records.AppendEmpty().Attributes().PutStr("ip", "0.0.0.0")
			return ld
		}, func(ld plog.Logs) bool {
			return hasEnv(ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(1).Attributes().AsRaw())
		})
		assert.Equal(t, map[string]any{"ip": int64(7)}, out.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().AsRaw())
	})
}

func TestFlatProcessTraces(t *testing.T) {
	path := writeTestFile(t, "lookup.csv", bindplaneTestCSV)

	t.Run("resource context", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{"context": "resource.attributes", "field": "ip", "csv": path})
		out := consumeTracesUntil(t, cfg, func() ptrace.Traces {
			td := ptrace.NewTraces()
			td.ResourceSpans().AppendEmpty().Resource().Attributes().PutStr("ip", "0.0.0.0")
			return td
		}, func(td ptrace.Traces) bool { return hasEnv(td.ResourceSpans().At(0).Resource().Attributes().AsRaw()) })
		assert.Equal(t, bindplaneTestEnriched, out.ResourceSpans().At(0).Resource().Attributes().AsRaw())
	})

	t.Run("attributes context", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{"context": "attributes", "field": "ip", "csv": path})
		out := consumeTracesUntil(t, cfg, func() ptrace.Traces {
			td := ptrace.NewTraces()
			td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().Attributes().PutStr("ip", "0.0.0.0")
			return td
		}, func(td ptrace.Traces) bool {
			return hasEnv(td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().AsRaw())
		})
		assert.Equal(t, bindplaneTestEnriched, out.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().AsRaw())
	})

	t.Run("body context fails each batch", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{"context": "body", "field": "ip", "csv": path})
		proc, err := flatTestFactory().CreateTraces(t.Context(), processortest.NewNopSettings(metadata.Type), cfg, consumertest.NewNop())
		require.NoError(t, err)
		require.ErrorIs(t, proc.ConsumeTraces(t.Context(), ptrace.NewTraces()), errInvalidContext)
	})
}

func TestFlatProcessMetrics(t *testing.T) {
	path := writeTestFile(t, "lookup.csv", bindplaneTestCSV)

	t.Run("resource context", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{"context": "resource.attributes", "field": "ip", "csv": path})
		out := consumeMetricsUntil(t, cfg, func() pmetric.Metrics {
			md := pmetric.NewMetrics()
			md.ResourceMetrics().AppendEmpty().Resource().Attributes().PutStr("ip", "0.0.0.0")
			return md
		}, func(md pmetric.Metrics) bool {
			return hasEnv(md.ResourceMetrics().At(0).Resource().Attributes().AsRaw())
		})
		assert.Equal(t, bindplaneTestEnriched, out.ResourceMetrics().At(0).Resource().Attributes().AsRaw())
	})

	for name, setType := range map[string]func(pmetric.Metric) pmetric.NumberDataPointSlice{
		"sum":   func(m pmetric.Metric) pmetric.NumberDataPointSlice { return m.SetEmptySum().DataPoints() },
		"gauge": func(m pmetric.Metric) pmetric.NumberDataPointSlice { return m.SetEmptyGauge().DataPoints() },
	} {
		t.Run(name+" attributes context", func(t *testing.T) {
			cfg := unmarshalConfig(t, map[string]any{"context": "attributes", "field": "ip", "csv": path})
			dpAttrs := func(md pmetric.Metrics) map[string]any {
				m := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0)
				if m.Type() == pmetric.MetricTypeSum {
					return m.Sum().DataPoints().At(0).Attributes().AsRaw()
				}
				return m.Gauge().DataPoints().At(0).Attributes().AsRaw()
			}
			out := consumeMetricsUntil(t, cfg, func() pmetric.Metrics {
				md := pmetric.NewMetrics()
				m := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
				setType(m).AppendEmpty().Attributes().PutStr("ip", "0.0.0.0")
				return md
			}, func(md pmetric.Metrics) bool { return hasEnv(dpAttrs(md)) })
			assert.Equal(t, bindplaneTestEnriched, dpAttrs(out))
		})
	}

	t.Run("body context fails each batch", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{"context": "body", "field": "ip", "csv": path})
		proc, err := flatTestFactory().CreateMetrics(t.Context(), processortest.NewNopSettings(metadata.Type), cfg, consumertest.NewNop())
		require.NoError(t, err)
		require.ErrorIs(t, proc.ConsumeMetrics(t.Context(), pmetric.NewMetrics()), errInvalidContext)
	})
}

// recordAttrsLogs returns logs with one record per key, each with "key" set.
func recordAttrsLogs(field string, keys ...string) func() plog.Logs {
	return func() plog.Logs {
		ld := plog.NewLogs()
		records := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
		for _, key := range keys {
			records.AppendEmpty().Attributes().PutStr(field, key)
		}
		return ld
	}
}

func recordAttrs(ld plog.Logs, i int) map[string]any {
	return ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(i).Attributes().AsRaw()
}

func TestFlatJSONWritesStrings(t *testing.T) {
	path := writeTestFile(t, "lookup.json", `{
		"0.0.0.0": {"s": "x", "n": 42, "f": 3.14, "big": 10000000000000000001, "b": true,
			"o": {"a": "b"}, "arr": [1, 2, 3], "null": null}
	}`)
	cfg := unmarshalConfig(t, map[string]any{"context": "attributes", "field": "ip", "json": path})
	out := consumeLogsUntil(t, cfg, recordAttrsLogs("ip", "0.0.0.0"), func(ld plog.Logs) bool { return len(recordAttrs(ld, 0)) > 1 })
	assert.Equal(t, map[string]any{
		"ip": "0.0.0.0", "s": "x", "n": "42", "f": "3.14", "big": "10000000000000000001", "b": "true",
		"o": `{"a":"b"}`, "arr": "[1,2,3]",
	}, recordAttrs(out, 0))
}

func TestFlatJSONRequiresObjectEntries(t *testing.T) {
	path := writeTestFile(t, "lookup.json", `{"0.0.0.0": "scalar"}`)
	cfg := unmarshalConfig(t, map[string]any{
		"context": "attributes", "field": "ip", "json": path,
		"background_start": map[string]any{"enabled": false},
	})
	proc, err := flatTestFactory().CreateLogs(t.Context(), processortest.NewNopSettings(metadata.Type), cfg, consumertest.NewNop())
	require.NoError(t, err)
	require.ErrorContains(t, proc.Start(t.Context(), componenttest.NewNopHost()), "must be a JSON object")
}

func TestFlatRedis(t *testing.T) {
	srv := miniredis.RunT(t)
	srv.HSet("user:42", "name", "alice", "team", "sre")
	require.NoError(t, srv.Set("user:43", `{"name":"bob","team":"dev"}`))

	cfg := unmarshalConfig(t, map[string]any{
		"context": "attributes", "field": "user_id", "source_type": "redis",
		"redis": map[string]any{"address": srv.Addr(), "key_prefix": "user", "db": 0, "tls": false},
	})
	out := consumeLogsUntil(t, cfg, recordAttrsLogs("user_id", "42", "43", "44"), func(ld plog.Logs) bool { return len(recordAttrs(ld, 0)) > 1 })
	assert.Equal(t, map[string]any{"user_id": "42", "name": "alice", "team": "sre"}, recordAttrs(out, 0))
	assert.Equal(t, map[string]any{"user_id": "43", "name": "bob", "team": "dev"}, recordAttrs(out, 1))
	assert.Equal(t, map[string]any{"user_id": "44"}, recordAttrs(out, 2))
}

func TestFlatAPI(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer t" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = fmt.Fprintf(w, `{"host":"h-%s","region":"us-west","count":42,"data":{"owner":{"team":"sre"}}}`, r.URL.Path[len("/lookup/"):])
	}))
	t.Cleanup(server.Close)

	t.Run("flattens the response", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{
			"context": "attributes", "field": "ip", "source_type": "api",
			"api": map[string]any{
				"url":     server.URL + "/lookup/${fieldValue}",
				"method":  "GET",
				"headers": map[string]any{"Authorization": "Bearer t"},
				"timeout": "2s", "max_retries": 0, "retry_multiplier": 0,
			},
		})
		out := consumeLogsUntil(t, cfg, recordAttrsLogs("ip", "0.0.0.0"), func(ld plog.Logs) bool { return len(recordAttrs(ld, 0)) > 1 })
		assert.Equal(t, map[string]any{
			"ip": "0.0.0.0", "host": "h-0.0.0.0", "region": "us-west", "count": "42", "data": `{"owner":{"team":"sre"}}`,
		}, recordAttrs(out, 0))
	})

	t.Run("response mapping", func(t *testing.T) {
		cfg := unmarshalConfig(t, map[string]any{
			"context": "attributes", "field": "ip",
			"api": map[string]any{
				"url":              server.URL + "/lookup/${fieldValue}",
				"headers":          map[string]any{"Authorization": "Bearer t"},
				"response_mapping": map[string]any{"team": "data.owner.team", "host": "host"},
			},
		})
		out := consumeLogsUntil(t, cfg, recordAttrsLogs("ip", "1.1.1.1"), func(ld plog.Logs) bool { return len(recordAttrs(ld, 0)) > 1 })
		assert.Equal(t, map[string]any{"ip": "1.1.1.1", "host": "h-1.1.1.1", "team": "sre"}, recordAttrs(out, 0))
	})
}

func TestFlatPuppetDB(t *testing.T) {
	cfg := unmarshalConfig(t, map[string]any{
		"context": "resource.attributes", "field": "host.name",
		"puppetdb": map[string]any{"endpoint": "https://puppetdb:8081", "facts": map[string]any{"facts.os.family": "os.family"}},
	})
	out := consumeLogsUntil(t, cfg, func() plog.Logs {
		ld := plog.NewLogs()
		ld.ResourceLogs().AppendEmpty().Resource().Attributes().PutStr("host.name", "web01")
		return ld
	}, func(ld plog.Logs) bool { return ld.ResourceLogs().At(0).Resource().Attributes().Len() > 1 })
	assert.Equal(t, map[string]any{"host.name": "web01", "os.family": "facts.os.family-value"}, out.ResourceLogs().At(0).Resource().Attributes().AsRaw())
}

func TestFlatMissingFileStartsAndRetries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lookup.csv")
	cfg := unmarshalConfig(t, map[string]any{"context": "attributes", "field": "ip", "csv": path, "reload_interval": "50ms"})
	proc, sink := startLogs(t, cfg)

	// Before the file exists, records pass through un-enriched.
	require.NoError(t, proc.ConsumeLogs(t.Context(), recordAttrsLogs("ip", "0.0.0.0")()))
	assert.Equal(t, map[string]any{"ip": "0.0.0.0"}, recordAttrs(sink.AllLogs()[0], 0))

	require.NoError(t, os.WriteFile(path, []byte(bindplaneTestCSV), 0o600))
	out := pollLogs(t, proc, sink, recordAttrsLogs("ip", "0.0.0.0"), func(ld plog.Logs) bool { return hasEnv(recordAttrs(ld, 0)) })
	assert.Equal(t, bindplaneTestEnriched, recordAttrs(out, 0))
}

// parityCase is one source, set up the same way in each shape.
type parityCase struct {
	name string
	// flat is the flat source block (its key and value).
	flatKey   string
	flatValue any
	// flatLookupsValue replaces flatValue alongside lookups, for a block
	// whose shorthand cannot be used with lookups.
	flatLookupsValue any
	// source is the equivalent `source:` config.
	source map[string]any
	// field is the telemetry field holding the key. Default: "ip".
	field string
	// excludeFields is set on lookups to match what the flat lookup skips,
	// and must not appear in the output.
	excludeFields []string
}

// TestShapeParity runs the same lookup in all four shape combinations and
// expects identical output.
func TestShapeParity(t *testing.T) {
	csvPath := writeTestFile(t, "lookup.csv", bindplaneTestCSV)
	jsonPath := writeTestFile(t, "lookup.json", `{"0.0.0.0": {"env": "prod", "region": "us-west", "n": 7}}`)
	yamlPath := writeTestFile(t, "lookup.yaml", "\"0.0.0.0\":\n  env: prod\n  region: us-west\n")

	srv := miniredis.RunT(t)
	srv.HSet("0.0.0.0", "env", "prod", "region", "us-west")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"env":"prod","region":"us-west","n":7}`))
	}))
	t.Cleanup(server.Close)

	csvSource := map[string]any{"type": "csv", "path": csvPath, "key_column": "ip"}
	csvBlock := map[string]any{"path": csvPath, "key_column": "ip"}
	cases := []parityCase{
		{name: "csv", flatKey: "csv", flatValue: csvPath, flatLookupsValue: csvBlock, source: csvSource},
		{name: "csv key_column", flatKey: "csv", flatValue: csvBlock, source: csvSource},
		{
			name: "csv key_column overrides field", flatKey: "csv", flatValue: csvBlock, source: csvSource,
			field: "host", excludeFields: []string{"ip"},
		},
		{
			name: "csv key_column_index overrides field", flatKey: "csv",
			flatValue: map[string]any{"path": csvPath, "key_column_index": 0},
			source:    map[string]any{"type": "csv", "path": csvPath, "key_column_index": 0},
			field:     "host", excludeFields: []string{"ip"},
		},
		{name: "json", flatKey: "json", flatValue: jsonPath, source: map[string]any{"type": "json", "path": jsonPath, "string_values": true, "object_entries": true}},
		{name: "yaml", flatKey: "yaml", flatValue: yamlPath, source: map[string]any{"type": "yaml", "path": yamlPath}},
		{name: "redis", flatKey: "redis", flatValue: map[string]any{"address": srv.Addr()}, source: map[string]any{"type": "redis", "endpoint": srv.Addr()}},
		{name: "api", flatKey: "api", flatValue: map[string]any{"url": server.URL + "/${fieldValue}"}, source: map[string]any{"type": "api", "endpoint": server.URL + "/${key}"}},
	}

	contexts := []struct {
		flat   string
		key    string
		target ContextID
		get    func(plog.Logs) map[string]any
	}{
		{"attributes", `log.attributes[%q]`, ContextRecord, func(ld plog.Logs) map[string]any { return recordAttrs(ld, 0) }},
		{"resource.attributes", `resource.attributes[%q]`, ContextResource, func(ld plog.Logs) map[string]any {
			return ld.ResourceLogs().At(0).Resource().Attributes().AsRaw()
		}},
		{"body", `log.body[%q]`, ContextBody, func(ld plog.Logs) map[string]any {
			return ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Map().AsRaw()
		}},
	}

	newLogs := func(field string) func() plog.Logs {
		return func() plog.Logs {
			ld := plog.NewLogs()
			rl := ld.ResourceLogs().AppendEmpty()
			rl.Resource().Attributes().PutStr(field, "0.0.0.0")
			lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			lr.Attributes().PutStr(field, "0.0.0.0")
			lr.Body().SetEmptyMap().PutStr(field, "0.0.0.0")
			return ld
		}
	}

	for _, pc := range cases {
		field := cmp.Or(pc.field, "ip")
		for _, c := range contexts {
			t.Run(pc.name+"/"+c.flat, func(t *testing.T) {
				flatLookup := map[string]any{"context": c.flat, "field": field}
				lookup := map[string]any{"key": fmt.Sprintf(c.key, field), "context": string(c.target)}
				if len(pc.excludeFields) > 0 {
					lookup["exclude_fields"] = pc.excludeFields
				}
				lookups := map[string]any{"lookups": []any{lookup}}
				lookupsValue := pc.flatValue
				if pc.flatLookupsValue != nil {
					lookupsValue = pc.flatLookupsValue
				}
				shapes := map[string]map[string]any{
					"flat source, flat lookup": {pc.flatKey: pc.flatValue},
					"flat source, lookups":     {pc.flatKey: lookupsValue},
					"source, flat lookup":      {"source": pc.source},
					"source, lookups":          {"source": pc.source},
				}
				maps.Copy(shapes["flat source, flat lookup"], flatLookup)
				maps.Copy(shapes["source, flat lookup"], flatLookup)
				maps.Copy(shapes["flat source, lookups"], lookups)
				maps.Copy(shapes["source, lookups"], lookups)

				var want map[string]any
				for _, shape := range slices.Sorted(maps.Keys(shapes)) {
					cfg := unmarshalConfig(t, shapes[shape])
					require.NoError(t, cfg.Validate(), shape)
					out := consumeLogsUntil(t, cfg, newLogs(field), func(ld plog.Logs) bool { return hasEnv(c.get(ld)) })
					got := c.get(out)
					if want == nil {
						want = got
						continue
					}
					assert.Equal(t, want, got, shape)
				}
				assert.Equal(t, "prod", want["env"])
				assert.Equal(t, "0.0.0.0", want[field])
				for _, excluded := range pc.excludeFields {
					assert.NotContains(t, want, excluded)
				}
			})
		}
	}
}
