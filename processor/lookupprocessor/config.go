// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package lookupprocessor // import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor"

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

// ContextID specifies where to apply the lookup.
type ContextID string

// Contexts a lookup result can be written to.
const (
	ContextRecord   ContextID = "record"
	ContextResource ContextID = "resource"
	// ContextBody writes into the log body when the body is a map. Logs only.
	ContextBody ContextID = "body"
)

// UnmarshalText implements encoding.TextUnmarshaler, accepting any letter case.
func (c *ContextID) UnmarshalText(text []byte) error {
	str := ContextID(strings.ToLower(string(text)))
	switch str {
	case ContextRecord, ContextResource, ContextBody:
		*c = str
		return nil
	default:
		return fmt.Errorf("invalid context %q, must be one of: record, resource, body", str)
	}
}

// Config is the configuration for the lookup processor.
type Config struct {
	Source SourceConfig `mapstructure:"source"`

	// Lookups defines the lookup rules.
	// Each rule specifies a key expression to extract the lookup value,
	// and one or more attribute mappings for where to write the results.
	Lookups []LookupConfig `mapstructure:"lookups"`

	// BackgroundStart lets the processor start before its source has
	// started. See BackgroundStartConfig.
	BackgroundStart BackgroundStartConfig `mapstructure:"background_start"`

	// The fields below are the flat configuration shape, accepted so configs
	// written for the Bindplane lookup processor work unchanged. Each half of
	// a config (source and lookup) may use either shape. See flatconfig.go.

	// Context is where Field is read and lookup results are written:
	// "attributes", "resource.attributes", or "body" (logs only). Used with
	// Field in place of Lookups.
	Context string `mapstructure:"context"`

	// Field is the name of the attribute (or body field) holding the lookup
	// key. For a csv source it also names the column the key is matched
	// against, unless key_column or key_column_index is set. Every field of
	// the result except the matched CSV column is written next to it.
	Field string `mapstructure:"field"`

	// SourceType optionally names the source, and must match it.
	SourceType string `mapstructure:"source_type"`

	// ReloadInterval sets the source's reload_interval.
	ReloadInterval time.Duration `mapstructure:"reload_interval"`

	// The cache settings below set the source's cache. They are ignored,
	// with a warning, for a source that has no cache.

	// CacheEnabled sets the source's cache.enabled.
	CacheEnabled bool `mapstructure:"cache_enabled"`

	// CacheTTL sets the source's cache.ttl. 0 keeps the source's default.
	CacheTTL time.Duration `mapstructure:"cache_ttl"`

	// CacheMaxEntries sets the source's cache.size. 0 keeps the source's default.
	CacheMaxEntries int `mapstructure:"cache_max_entries"`

	// Storage sets the source's cache.storage.
	Storage *component.ID `mapstructure:"storage"`

	// SourceBlocks captures the remaining top-level keys. A key naming a
	// registered source type (for example `csv: <path>` or `redis: {...}`)
	// defines the source; any other key is rejected by Validate.
	SourceBlocks map[string]any `mapstructure:",remain"`

	// sources is the factory's registered source types, stamped into the
	// default config so Validate can route SourceBlocks.
	sources map[string]lookupsource.SourceFactory

	// setKeys records which top-level keys the configuration contained, for
	// settings whose zero value is meaningful or whose default is non-zero.
	setKeys map[string]bool
}

// Unmarshal records which top-level keys were set before applying the config.
func (cfg *Config) Unmarshal(conf *confmap.Conf) error {
	if err := conf.Unmarshal(cfg); err != nil {
		return err
	}
	cfg.setKeys = make(map[string]bool)
	for _, key := range append([]string{"source", "background_start"}, flatCacheKeys...) {
		if conf.IsSet(key) {
			cfg.setKeys[key] = true
		}
	}
	return nil
}

// BackgroundStartConfig controls starting the source in the background.
//
// When enabled, the processor starts without waiting for the source's Start
// (for file sources, the first load). If the source fails to start, the
// processor keeps running and retries every RetryInterval until it succeeds
// or the processor shuts down. Until the source has started, every lookup is
// treated as not found.
type BackgroundStartConfig struct {
	// Enabled turns on background start. Default: false, so a source that
	// fails to start fails the collector startup.
	Enabled bool `mapstructure:"enabled"`

	// RetryInterval is how long to wait between attempts to start the source.
	// Default: 30s.
	RetryInterval time.Duration `mapstructure:"retry_interval"`
}

// SourceConfig captures the source type and its opaque settings.
//
// Source-specific fields are collected into Config via mapstructure's ",remain"
// tag and decoded later in the factory's createSource with confmap, so source
// settings get the same strict decoding as the rest of the collector config
// (unknown keys are rejected, and types implementing confmap.Unmarshaler, such
// as configopaque.MapList, decode through it). An alternative would be to implement confmap.Unmarshaler on Config
// (like geoipprocessor does) to resolve the source config at unmarshal time.
// We defer decoding to the factory because the set of available source
// factories is not known until the factory is constructed (custom sources can
// be injected via WithSources), so the config layer cannot look up the correct
// factory. Both paths run during collector startup, so validation timing is
// equivalent in practice.
type SourceConfig struct {
	// Type is the source type identifier (e.g., "noop", "yaml").
	Type string `mapstructure:"type"`

	// Config holds the source-specific configuration as raw map.
	// It is decoded into the source's typed config struct by the factory
	// at processor creation time.
	Config map[string]any `mapstructure:",remain"`
}

// LookupConfig defines a single lookup rule.
type LookupConfig struct {
	// Key is an OTTL value expression for extracting the lookup key.
	// Examples: attributes["user.id"], Trim(attributes["raw.id"]),
	//           resource.attributes["service.name"]
	// Required.
	Key string `mapstructure:"key"`

	// Context is the default context for destination attributes.
	// Valid values: "record", "resource", "body" (logs only; written only
	// when the log body is a map).
	// Default: "record"
	Context ContextID `mapstructure:"context"`

	// Attributes defines where to write lookup results.
	// Optional. When empty, every field of a map result is written to the
	// lookup's context under its own name.
	Attributes []AttributeMapping `mapstructure:"attributes"`

	// ExcludeFields lists map result fields to skip when Attributes is empty, such
	// as the key column of a CSV row.
	// Optional.
	ExcludeFields []string `mapstructure:"exclude_fields"`

	// stringKeyOnly skips keys that are not strings, and perResource
	// evaluates the lookup once per resource rather than once per record.
	// Both are set only by the flat shape, to keep its behavior.
	stringKeyOnly bool
	perResource   bool
}

// AttributeMapping defines where to write a lookup result.
type AttributeMapping struct {
	// Source is the field name in the lookup result for map results.
	// Leave empty for 1:1 scalar lookups.
	// Optional.
	Source string `mapstructure:"source"`

	// Destination is the attribute key to write the result to.
	// Required.
	Destination string `mapstructure:"destination"`

	// Default is the value to use when the lookup returns no result.
	// If not set and the lookup fails, no attribute is written.
	// Optional.
	Default string `mapstructure:"default"`

	// Context overrides the parent LookupConfig context for this mapping.
	// Valid values: "record", "resource", "body" (logs only).
	// Default: inherits from parent LookupConfig.
	Context ContextID `mapstructure:"context"`
}

var _ component.Config = (*Config)(nil)

// Validate checks the processor configuration.
func (cfg *Config) Validate() error {
	resolved, err := cfg.resolve(cfg.sources)
	if err != nil {
		return err
	}
	if resolved.flat == nil {
		if err := validateLookups(resolved.Lookups); err != nil {
			return err
		}
	}

	if resolved.BackgroundStart.Enabled && resolved.BackgroundStart.RetryInterval <= 0 {
		return errors.New("background_start.retry_interval must be positive")
	}

	return nil
}

func validateLookups(lookups []LookupConfig) error {
	if len(lookups) == 0 {
		return errors.New("at least one lookup must be configured")
	}

	for i, lookup := range lookups {
		if lookup.Key == "" {
			return fmt.Errorf("lookups[%d]: key is required", i)
		}
		if len(lookup.ExcludeFields) > 0 && len(lookup.Attributes) > 0 {
			return fmt.Errorf("lookups[%d]: exclude_fields applies only when attributes is empty", i)
		}
		for j, attr := range lookup.Attributes {
			if attr.Destination == "" {
				return fmt.Errorf("lookups[%d].attributes[%d]: destination is required", i, j)
			}
		}
	}

	return nil
}

// GetContext returns the context for this lookup, defaulting to ContextRecord.
func (l *LookupConfig) GetContext() ContextID {
	if l.Context == "" {
		return ContextRecord
	}
	return l.Context
}

// GetContext returns the context for this mapping, falling back to the parent context.
func (m *AttributeMapping) GetContext(parent ContextID) ContextID {
	if m.Context == "" {
		return parent
	}
	return m.Context
}
