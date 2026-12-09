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

package dtedgeprocessingreceiver_test

import (
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/dtedgeprocessingreceiver"
	"github.com/stretchr/testify/require"
)

func TestConfig_Validate(t *testing.T) {
	tests := []struct {
		name    string
		modify  func(*dtedgeprocessingreceiver.Config)
		wantErr string
	}{
		{
			name:   "valid 8 characters",
			modify: func(c *dtedgeprocessingreceiver.Config) { c.TenantUUID = "abcd1234" },
		},
		{
			name:   "valid 10 characters",
			modify: func(c *dtedgeprocessingreceiver.Config) { c.TenantUUID = "abcd123456" },
		},
		{
			name:    "empty tenant_uuid",
			modify:  func(c *dtedgeprocessingreceiver.Config) { c.TenantUUID = "" },
			wantErr: "tenant_uuid must not be empty",
		},
		{
			name:    "too short (7 characters)",
			modify:  func(c *dtedgeprocessingreceiver.Config) { c.TenantUUID = "abcd123" },
			wantErr: "tenant_uuid must be 8 to 10 alphanumeric characters",
		},
		{
			name:    "too long (11 characters)",
			modify:  func(c *dtedgeprocessingreceiver.Config) { c.TenantUUID = "abcd1234567" },
			wantErr: "tenant_uuid must be 8 to 10 alphanumeric characters",
		},
		{
			name:    "contains hyphens",
			modify:  func(c *dtedgeprocessingreceiver.Config) { c.TenantUUID = "abc-1234" },
			wantErr: "tenant_uuid must be 8 to 10 alphanumeric characters",
		},
		{
			name:    "contains spaces",
			modify:  func(c *dtedgeprocessingreceiver.Config) { c.TenantUUID = "abc 1234" },
			wantErr: "tenant_uuid must be 8 to 10 alphanumeric characters",
		},
		{
			name:   "max_merge_bytes zero",
			modify: func(c *dtedgeprocessingreceiver.Config) { c.TenantUUID = "abcd1234"; c.MaxMergeBytes = 0 },
		},
		{
			name:    "negative max_merge_bytes",
			modify:  func(c *dtedgeprocessingreceiver.Config) { c.TenantUUID = "abcd1234"; c.MaxMergeBytes = -1 },
			wantErr: "max_merge_bytes must not be negative",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := dtedgeprocessingreceiver.NewFactory().CreateDefaultConfig().(*dtedgeprocessingreceiver.Config)
			tt.modify(cfg)
			err := cfg.Validate()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
