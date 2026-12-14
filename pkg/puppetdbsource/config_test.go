// Copyright  Dynatrace LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package puppetdbsource

import (
	"testing"
	"time"

	"github.com/go-viper/mapstructure/v2"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/confmap"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

// decodeLikeLookupProcessor decodes a raw source block the way the lookup
// processor's createSource does.
func decodeLikeLookupProcessor(t *testing.T, raw map[string]any) (*Config, error) {
	t.Helper()
	cfg := createDefaultConfig().(*Config)
	dec, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{
		TagName:          "mapstructure",
		Result:           cfg,
		WeaklyTypedInput: true,
		DecodeHook:       mapstructure.StringToTimeDurationHookFunc(),
	})
	require.NoError(t, err)
	return cfg, dec.Decode(raw)
}

func TestFactsShapes(t *testing.T) {
	testCases := []struct {
		name  string
		facts any
		want  Facts
		err   string
	}{
		{
			name:  "map of path to attribute name",
			facts: map[string]any{"facts.os.family": "puppet.os.family", "trusted.extensions.pp_role": "puppet.role"},
			want:  Facts{"facts.os.family": "puppet.os.family", "trusted.extensions.pp_role": "puppet.role"},
		},
		{
			name:  "list of paths names each attribute after its path",
			facts: []any{"facts.os.family", "trusted.extensions.pp_role"},
			want:  Facts{"facts.os.family": "facts.os.family", "trusted.extensions.pp_role": "trusted.extensions.pp_role"},
		},
		{name: "scalar", facts: "facts.os.family", err: "facts must be a map of fact path to attribute name or a list of fact paths"},
		{name: "list with a non-string", facts: []any{"facts.os.family", map[string]any{"a": "b"}}, err: "facts"},
		{name: "map with a non-string", facts: map[string]any{"facts.os.family": []any{"a"}}, err: "facts"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			raw := map[string]any{"endpoint": "http://puppetdb:8080", "facts": tc.facts}

			cfg, err := decodeLikeLookupProcessor(t, raw)
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.Facts)
			require.NoError(t, cfg.Validate())

			viaConfmap := createDefaultConfig().(*Config)
			require.NoError(t, confmap.NewFromStringMap(raw).Unmarshal(viaConfmap))
			require.Equal(t, tc.want, viaConfmap.Facts, "the collector's own config decoding agrees")
		})
	}
}

func TestDecodeEverySetting(t *testing.T) {
	cfg, err := decodeLikeLookupProcessor(t, map[string]any{
		"endpoint":             "https://puppetdb:8081",
		"tls":                  map[string]any{"ca_file": "/etc/ca.pem", "cert_file": "/etc/c.pem", "key_file": "/etc/c.key", "server_name_override": "puppetdb"},
		"timeout":              "10s",
		"query":                `["=", "environment", "production"]`,
		"facts":                map[string]any{"facts.os.family": "os"},
		"match_short_hostname": true,
		"page_size":            50,
		"max_nodes":            500,
		"reload_interval":      "5m",
		"mode":                 "on_demand",
		"lookup_timeout":       "2s",
		"cache":                map[string]any{"size": 50, "negative_ttl": "1m"},
	})
	require.NoError(t, err)
	require.Equal(t, "https://puppetdb:8081", cfg.Endpoint)
	require.Equal(t, "/etc/ca.pem", cfg.TLS.CAFile)
	require.Equal(t, "/etc/c.pem", cfg.TLS.CertFile)
	require.Equal(t, "/etc/c.key", cfg.TLS.KeyFile)
	require.Equal(t, "puppetdb", cfg.TLS.ServerName)
	require.Equal(t, "10s", cfg.Timeout.String())
	require.Equal(t, `["=", "environment", "production"]`, cfg.Query)
	require.True(t, cfg.MatchShortHostname)
	require.Equal(t, 50, cfg.PageSize)
	require.Equal(t, 500, cfg.MaxNodes)
	require.Equal(t, "5m0s", cfg.ReloadInterval.String())
	require.Equal(t, "on_demand", cfg.Mode)
	require.Equal(t, "2s", cfg.LookupTimeout.String())
	require.Equal(t, lookupsource.CacheConfig{Enabled: true, Size: 50, TTL: 30 * time.Minute, NegativeTTL: time.Minute}, cfg.Cache,
		"a partial cache block keeps the other defaults")
	require.NoError(t, cfg.Validate())
}

func TestDecodeBulkStorage(t *testing.T) {
	raw := map[string]any{
		"mode":     "bulk",
		"endpoint": "https://puppetdb:8081",
		"facts":    []any{"facts.os.family"},
		"storage":  "file_storage/puppetdb",
	}
	cfg, err := decodeLikeLookupProcessor(t, raw)
	require.NoError(t, err)
	require.Equal(t, "file_storage/puppetdb", cfg.Storage)
	require.NoError(t, cfg.Validate())

	viaConfmap := createDefaultConfig().(*Config)
	require.NoError(t, confmap.NewFromStringMap(raw).Unmarshal(viaConfmap))
	require.Equal(t, cfg, viaConfmap)
}
