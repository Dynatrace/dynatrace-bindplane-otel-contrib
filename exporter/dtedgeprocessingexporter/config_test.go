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
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/confmap"
)

func TestConfigValidate(t *testing.T) {
	tests := []struct {
		name         string
		tenantUUID   string
		token        string
		wantErr      bool
		errSubstring string
	}{
		{
			name:       "valid",
			tenantUUID: "syn00001",
		},
		{
			name:         "empty tenant",
			tenantUUID:   "",
			wantErr:      true,
			errSubstring: "tenant_uuid must not be empty",
		},
		{
			name:         "tenant too short",
			tenantUUID:   "abc123",
			wantErr:      true,
			errSubstring: "8 to 10 alphanumeric",
		},
		{
			name:         "tenant with non-alphanumeric",
			tenantUUID:   "syn-00001",
			wantErr:      true,
			errSubstring: "8 to 10 alphanumeric",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := createDefaultConfig().(*Config)
			cfg.DtTenantUUID = tt.tenantUUID

			err := cfg.Validate()
			if tt.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errSubstring)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestConfigUnmarshal_HistogramBuckets(t *testing.T) {
	tests := []struct {
		name string
		raw  map[string]any
		want bool
	}{
		{"default", map[string]any{"tenant_uuid": "syn00001"}, true},
		{"turned off", map[string]any{"tenant_uuid": "syn00001", "metrics": map[string]any{"histogram_buckets": false}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := createDefaultConfig().(*Config)
			require.NoError(t, confmap.NewFromStringMap(tt.raw).Unmarshal(cfg))
			require.Equal(t, tt.want, cfg.Metrics.HistogramBuckets)
		})
	}
}
