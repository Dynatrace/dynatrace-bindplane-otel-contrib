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
	"errors"
	"regexp"

	"go.opentelemetry.io/collector/config/confighttp"
)

// tenantUUIDPattern matches a valid tenant UUID: 8 to 10 alphanumeric characters.
var tenantUUIDPattern = regexp.MustCompile(`^[a-zA-Z0-9]{8,10}$`)

// Config defines the configuration for the dt_edge_processing receiver.
// All confighttp.ServerConfig fields (endpoint, tls, auth, cors, …) are
// available at the top level via the squash.
//
// ServerConfig is a named field (not anonymous) even though it uses the squash
// tag. Anonymous embedding would promote ServerConfig.Unmarshal (added in
// confighttp v0.160.0) onto Config, making Config appear to implement
// confmap.Unmarshaler. confmap would then call that promoted method, which
// only processes the HTTP-server fields and silently ignores TenantUUID.
type Config struct {
	ServerConfig confighttp.ServerConfig `mapstructure:",squash"`

	// TenantUUID identifies the Dynatrace tenant this receiver belongs to.
	// Required. Must contain only alphanumeric characters (letters and digits).
	TenantUUID string `mapstructure:"tenant_uuid"`

	// MaxMergeBytes caps the decoded size (pdata protobuf bytes) of the IRBs of
	// a request merged into one consumer call. Merging cuts the number of items
	// a sending queue has to enqueue (with a persistent queue, fsync'd writes).
	// The cap limits the size of the batch handed on, not the memory used while
	// decoding: the next IRB is decoded in full before the cap is checked, and an
	// IRB larger than the cap is delivered on its own. A failed delivery loses the
	// whole merged batch. 0 delivers every IRB separately.
	MaxMergeBytes int `mapstructure:"max_merge_bytes"`
}

// Validate checks that the configuration is valid.
func (c *Config) Validate() error {
	if c.TenantUUID == "" {
		return errors.New("tenant_uuid must not be empty")
	}
	if !tenantUUIDPattern.MatchString(c.TenantUUID) {
		return errors.New("tenant_uuid must be 8 to 10 alphanumeric characters")
	}
	if c.MaxMergeBytes < 0 {
		return errors.New("max_merge_bytes must not be negative")
	}
	return nil
}
