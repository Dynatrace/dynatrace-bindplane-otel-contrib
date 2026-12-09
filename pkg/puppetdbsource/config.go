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
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"strings"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
	"github.com/go-viper/mapstructure/v2"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configtls"
)

// Modes. on_demand asks PuppetDB for one host the first time telemetry from
// it is seen and caches the answer; bulk holds the whole inventory in memory.
const (
	modeOnDemand = "on_demand"
	modeBulk     = "bulk"
)

// Config is the configuration for the puppetdb lookup source. It also serves
// OpenVoxDB, which implements the same query API.
type Config struct {
	// Mode is on_demand (the default) or bulk.
	Mode string `mapstructure:"mode"`

	Endpoint           string                 `mapstructure:"endpoint"`
	TLS                configtls.ClientConfig `mapstructure:"tls"`
	Timeout            time.Duration          `mapstructure:"timeout"`
	Query              string                 `mapstructure:"query"`
	Facts              Facts                  `mapstructure:"facts"`
	MatchShortHostname bool                   `mapstructure:"match_short_hostname"`
	PageSize           int                    `mapstructure:"page_size"`
	MaxNodes           int                    `mapstructure:"max_nodes"`

	// ReloadInterval is how often the bulk inventory is fetched again. Zero
	// uses the 30m default. Bulk mode only, as are page_size and max_nodes.
	ReloadInterval time.Duration `mapstructure:"reload_interval"`

	// LookupTimeout bounds one on-demand lookup, so a slow PuppetDB delays a
	// record by at most this long. Zero uses the 5s default.
	LookupTimeout time.Duration `mapstructure:"lookup_timeout"`

	// Cache holds on-demand results, including misses for unknown hosts.
	// On-demand mode only.
	Cache lookupsource.CacheConfig `mapstructure:"cache"`

	// Storage names a storage extension that keeps the last good bulk
	// inventory, so a restarted collector enriches records before its first
	// reload completes. Bulk mode only. It is a string, parsed as a
	// component ID, because the lookup processor decodes source config
	// without a text-unmarshaling hook.
	Storage string `mapstructure:"storage"`
}

// Facts maps an inventory field path to the name its value is returned under.
// Paths start with "facts." or "trusted.", or are "environment", and use
// PuppetDB's dot notation; segments containing dots are double-quoted.
//
// In config it is either a map of path to name, or a list of paths, where
// each fact is returned under its own path.
type Facts map[string]string

// UnmarshalMapstructure accepts either shape of facts.
func (f *Facts) UnmarshalMapstructure(in any) error {
	errShape := errors.New("facts must be a map of fact path to attribute name or a list of fact paths")
	switch reflect.ValueOf(in).Kind() {
	case reflect.Slice:
		var paths []string
		if err := mapstructure.Decode(in, &paths); err != nil {
			return fmt.Errorf("%w: %w", errShape, err)
		}
		facts := make(Facts, len(paths))
		for _, path := range paths {
			facts[path] = path
		}
		*f = facts
		return nil
	case reflect.Map:
		var facts map[string]string
		if err := mapstructure.Decode(in, &facts); err != nil {
			return fmt.Errorf("%w: %w", errShape, err)
		}
		*f = facts
		return nil
	default:
		return errShape
	}
}

// Validate implements lookupsource.SourceConfig.
func (cfg *Config) Validate() error {
	if cfg.Endpoint == "" {
		return errMissingEndpoint
	}
	if u, err := url.Parse(cfg.Endpoint); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%w: %q", errInvalidEndpoint, cfg.Endpoint)
	}
	if cfg.Timeout < 0 || cfg.LookupTimeout < 0 || cfg.PageSize < 0 || cfg.MaxNodes < 0 || cfg.ReloadInterval < 0 {
		return errNegative
	}
	switch cfg.Mode {
	case "", modeOnDemand:
		if err := cfg.Cache.Validate(); err != nil {
			return fmt.Errorf("%w: %w", errInvalidCache, err)
		}
		if cfg.Storage != "" {
			return errStorageOnDemand
		}
	case modeBulk:
		// Any change from the default cache is a setting that would do nothing.
		if cfg.Cache != defaultCacheConfig() {
			return errCacheInBulk
		}
		if cfg.Storage != "" {
			var id component.ID
			if err := id.UnmarshalText([]byte(cfg.Storage)); err != nil {
				return fmt.Errorf("%w %q: %w", errInvalidStorage, cfg.Storage, err)
			}
		}
	default:
		return fmt.Errorf("%w, not %q", errInvalidMode, cfg.Mode)
	}
	if len(cfg.Facts) == 0 {
		return errMissingFacts
	}

	attrs := make(map[string]string, len(cfg.Facts))
	for path, attr := range cfg.Facts {
		if !validPath(path) {
			return fmt.Errorf("%w: %q must be \"environment\" or start with \"facts.\" or \"trusted.\", and cannot index arrays", errInvalidFact, path)
		}
		if attr == "" {
			return fmt.Errorf("%w: %q maps to an empty attribute name", errInvalidAttr, path)
		}
		if other, ok := attrs[attr]; ok {
			return fmt.Errorf("%w: %q is the target of both %q and %q", errInvalidAttr, attr, other, path)
		}
		attrs[attr] = path
	}

	if cfg.Query != "" {
		var q []any
		if err := json.Unmarshal([]byte(cfg.Query), &q); err != nil {
			return fmt.Errorf("%w: %w", errInvalidQuery, err)
		}
	}
	return nil
}

// validPath accepts the inventory fields extract can return. Array indexing
// ("[0]") is rejected because PuppetDB 8 and OpenVoxDB 9 both answer it
// inside extract with a 400.
func validPath(path string) bool {
	if path == "environment" {
		return true
	}
	if strings.Contains(path, "[") {
		return false
	}
	for _, prefix := range []string{"facts.", "trusted."} {
		if strings.HasPrefix(path, prefix) && len(path) > len(prefix) {
			return true
		}
	}
	return false
}
