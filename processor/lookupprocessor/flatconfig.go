// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package lookupprocessor // import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor"

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/confmap"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

// Flat lookup contexts.
const (
	flatContextAttributes = "attributes"
	flatContextResource   = "resource.attributes"
	flatContextBody       = "body"
)

// Pipeline signals, which select the OTTL key path of a flat lookup.
const (
	signalLogs    = "logs"
	signalTraces  = "traces"
	signalMetrics = "metrics"
)

// flatCacheKeys are the flat settings that configure the source's cache.
var flatCacheKeys = []string{"cache_enabled", "cache_ttl", "cache_max_entries", "storage"}

var (
	errMissingContext     = errors.New("missing required field 'context'")
	errMissingField       = errors.New("missing required field 'field'")
	errInvalidContext     = errors.New("invalid context, must be one of 'attributes', 'resource.attributes', 'body'")
	errMissingSource      = errors.New("missing source: configure a source block (for example 'csv') or 'source'")
	errMultipleSources    = errors.New("only one source block may be configured")
	errSourceDefinedTwice = errors.New("configure the source with either a source block or 'source', not both")
	errLookupDefinedTwice = errors.New("configure the lookup with either 'context' and 'field' or 'lookups', not both")
	errCacheDefinedTwice  = errors.New("configure the cache with either the top-level cache settings or the source's 'cache', not both")
	errReloadDefinedTwice = errors.New("configure reload_interval either at the top level or in the source, not both")
	errInvalidSourceType  = errors.New("invalid source_type, must name a registered source type")
	errSourceTypeMismatch = errors.New("source_type does not match the configured source")
	errMissingRedisAddr   = errors.New("redis address is required")
	errMissingAPIURL      = errors.New("api url is required")
	errNegativeCacheMax   = errors.New("cache_max_entries must not be negative")
	errNegativeInterval   = errors.New("reload_interval must not be negative")
	errCacheUnsupported   = errors.New("cache settings require a source with a cache")
)

// flatReloadInterval is the Bindplane reload default, used by a flat source
// block whose source does not reload by default.
const flatReloadInterval = time.Minute

// resolvedConfig is a Config translated into the upstream shape. Source,
// Lookups and BackgroundStart hold what the processor runs with.
type resolvedConfig struct {
	Config

	// flat is the flat lookup, translated per signal by lookupsFor.
	flat *flatLookup
}

type flatLookup struct {
	context string
	field   string
}

// resolve translates the flat shape of cfg into the upstream shape. sources
// are the registered source types that flat source blocks may name.
func (cfg *Config) resolve(sources map[string]lookupsource.SourceFactory) (*resolvedConfig, error) {
	r := &resolvedConfig{Config: Config{
		Source:          SourceConfig{Type: cfg.Source.Type, Config: maps.Clone(cfg.Source.Config)},
		Lookups:         cfg.Lookups,
		BackgroundStart: cfg.BackgroundStart,
	}}

	// Errors are checked in the order the Bindplane lookup processor checks
	// them, so a config with several problems reports the same one.
	hasFlatLookup := cfg.Context != "" || cfg.Field != ""
	if hasFlatLookup {
		if len(cfg.Lookups) > 0 {
			return nil, errLookupDefinedTwice
		}
		if cfg.Context == "" {
			return nil, errMissingContext
		}
		if cfg.Field == "" {
			return nil, errMissingField
		}
	}
	if cfg.ReloadInterval < 0 {
		return nil, errNegativeInterval
	}
	if hasFlatLookup {
		switch cfg.Context {
		case flatContextAttributes, flatContextResource, flatContextBody:
		default:
			return nil, errInvalidContext
		}
	}

	blockType, block, err := cfg.sourceBlock(sources)
	if err != nil {
		return nil, err
	}
	hasBlock := blockType != ""
	hasSource := cfg.setKeys["source"] || len(cfg.Source.Config) > 0 ||
		(cfg.Source.Type != "" && cfg.Source.Type != "noop")
	switch {
	case hasBlock && hasSource:
		return nil, errSourceDefinedTwice
	case hasBlock:
		r.Source = SourceConfig{Type: blockType, Config: block}
	case hasFlatLookup && !hasSource:
		return nil, errMissingSource
	}
	if r.Source.Config == nil {
		r.Source.Config = map[string]any{}
	}
	if hasBlock && !hasFlatLookup && len(cfg.Lookups) == 0 {
		return nil, errMissingContext
	}

	if cfg.SourceType != "" {
		if _, ok := sources[cfg.SourceType]; !ok {
			return nil, errInvalidSourceType
		}
		if cfg.SourceType != r.Source.Type {
			return nil, errSourceTypeMismatch
		}
	}
	if cfg.CacheMaxEntries < 0 {
		return nil, errNegativeCacheMax
	}

	if hasBlock {
		if err := translateBlock(blockType, block, cfg.Field); err != nil {
			return nil, err
		}
	}

	defaults := sourceDefaults(sources[r.Source.Type])
	_, hasReload := defaults["reload_interval"]
	_, hasCache := defaults["cache"]
	raw := r.Source.Config

	if cfg.ReloadInterval > 0 {
		if _, ok := raw["reload_interval"]; ok {
			return nil, errReloadDefinedTwice
		}
		if hasReload {
			raw["reload_interval"] = cfg.ReloadInterval
		}
	}
	if _, ok := raw["reload_interval"]; hasBlock && hasReload && !ok {
		if d, _ := toDuration(defaults["reload_interval"]); d <= 0 {
			raw["reload_interval"] = flatReloadInterval
		}
	}

	if keys := cfg.setCacheKeys(); len(keys) > 0 {
		if !hasCache {
			return nil, fmt.Errorf("%w: the %s source has none, so remove %s",
				errCacheUnsupported, r.Source.Type, strings.Join(keys, ", "))
		}
		if _, ok := raw["cache"]; ok {
			return nil, errCacheDefinedTwice
		}
		raw["cache"] = cfg.cacheBlock()
	}

	if hasBlock && !cfg.setKeys["background_start"] && !cfg.BackgroundStart.Enabled {
		// The Bindplane processor loads in the background and retries on
		// its reload interval.
		retry := flatReloadInterval
		reload, ok := raw["reload_interval"]
		if !ok {
			reload = defaults["reload_interval"]
		}
		if d, ok := toDuration(reload); ok && d > 0 {
			retry = d
		}
		r.BackgroundStart = BackgroundStartConfig{Enabled: true, RetryInterval: retry}
	}

	if hasFlatLookup {
		r.flat = &flatLookup{context: cfg.Context, field: cfg.Field}
		if r.Source.Type == "csv" {
			// Every field but the matched column is written. The source
			// drops it, since with key_column_index its name is only known
			// once the file is read.
			enableByDefault(raw, "exclude_key_column")
		}
	}
	return r, nil
}

// sourceBlock returns the source type and settings of the flat source block,
// if there is one. A block is a path (`csv: <path>`) or a map of settings.
func (cfg *Config) sourceBlock(sources map[string]lookupsource.SourceFactory) (string, map[string]any, error) {
	var blockType string
	var block map[string]any
	for _, key := range slices.Sorted(maps.Keys(cfg.SourceBlocks)) {
		if _, ok := sources[key]; !ok {
			return "", nil, fmt.Errorf("unknown setting %q: not a lookup processor setting or a registered source type", key)
		}
		if blockType != "" {
			return "", nil, errMultipleSources
		}
		blockType = key
		switch v := cfg.SourceBlocks[key].(type) {
		case string:
			block = map[string]any{"path": v}
		case map[string]any:
			block = maps.Clone(v)
		case nil:
			block = map[string]any{}
		default:
			return "", nil, fmt.Errorf("source block %q must be a path or a map of source settings", key)
		}
	}
	return blockType, block, nil
}

// translateBlock maps the settings of a flat source block onto the source's
// settings, in place.
func translateBlock(sourceType string, block map[string]any, field string) error {
	switch sourceType {
	case "csv":
		enableByDefault(block, "has_header")
		_, hasKey := block["key_column"]
		_, hasKeyIndex := block["key_column_index"]
		if !hasKey && !hasKeyIndex {
			// field names both the telemetry field and the column it is
			// matched against. lookups name only the telemetry side.
			if field == "" {
				return fmt.Errorf("the csv block names no key column for 'lookups'; use 'csv: {path: %v, key_column: <column>}'", block["path"])
			}
			block["key_column"] = field
		}
	case "json":
		enableByDefault(block, "string_values")
		enableByDefault(block, "object_entries")
	case "redis":
		if _, ok := block["endpoint"]; !ok && isZero(block["address"]) {
			return errMissingRedisAddr
		}
		rename(block, "address", "endpoint")
		if tls, ok := block["tls"].(bool); ok {
			block["tls"] = map[string]any{"insecure": !tls}
		}
		dropNonPositive(block, "dial_timeout", "lookup_timeout")
	case "api":
		if _, ok := block["endpoint"]; !ok && isZero(block["url"]) {
			return errMissingAPIURL
		}
		rename(block, "url", "endpoint")
		if isZero(block["method"]) {
			delete(block, "method")
		}
		dropNonPositive(block, "timeout", "lookup_timeout", "max_retries", "initial_delay", "retry_multiplier")
	}
	return nil
}

// setCacheKeys returns the flat cache settings the configuration set, in a
// stable order.
func (cfg *Config) setCacheKeys() []string {
	nonZero := map[string]bool{
		"cache_enabled":     cfg.CacheEnabled,
		"cache_ttl":         cfg.CacheTTL != 0,
		"cache_max_entries": cfg.CacheMaxEntries != 0,
		"storage":           cfg.Storage != nil,
	}
	var keys []string
	for _, key := range flatCacheKeys {
		if cfg.setKeys[key] || nonZero[key] {
			keys = append(keys, key)
		}
	}
	return keys
}

// cacheBlock returns the source cache settings for the flat cache settings.
// As in the Bindplane processor, a zero TTL or size means the default.
func (cfg *Config) cacheBlock() map[string]any {
	cache := map[string]any{}
	if cfg.setKeys["cache_enabled"] || cfg.CacheEnabled {
		cache["enabled"] = cfg.CacheEnabled
	}
	if cfg.CacheTTL > 0 {
		cache["ttl"] = cfg.CacheTTL
	}
	if cfg.CacheMaxEntries > 0 {
		cache["size"] = cfg.CacheMaxEntries
	}
	if cfg.Storage != nil {
		cache["storage"] = cfg.Storage.String()
	}
	return cache
}

// lookupsFor returns the lookups for a processor of the given signal. A flat
// body lookup returns errInvalidContext for traces and metrics.
func (r *resolvedConfig) lookupsFor(signal string) ([]LookupConfig, error) {
	if r.flat == nil {
		return r.Lookups, nil
	}
	field := strconv.Quote(r.flat.field)
	lookup := LookupConfig{stringKeyOnly: true}
	switch r.flat.context {
	case flatContextAttributes:
		prefix := map[string]string{signalLogs: "log", signalTraces: "span", signalMetrics: "datapoint"}[signal]
		lookup.Key, lookup.Context = prefix+".attributes["+field+"]", ContextRecord
	case flatContextResource:
		lookup.Key, lookup.Context, lookup.perResource = "resource.attributes["+field+"]", ContextResource, true
	case flatContextBody:
		if signal != signalLogs {
			return nil, errInvalidContext
		}
		lookup.Key, lookup.Context = "log.body["+field+"]", ContextBody
	}
	return []LookupConfig{lookup}, nil
}

// sourceDefaults returns the default settings of a source as a map, so the
// flat shape can tell which settings (reload_interval, cache) it has.
func sourceDefaults(factory lookupsource.SourceFactory) map[string]any {
	if factory == nil {
		return nil
	}
	conf := confmap.New()
	if err := conf.Marshal(factory.CreateDefaultConfig()); err != nil {
		return nil
	}
	return conf.ToStringMap()
}

// enableByDefault sets a boolean setting to true unless it is already set.
func enableByDefault(m map[string]any, key string) {
	if _, ok := m[key]; !ok {
		m[key] = true
	}
}

func rename(m map[string]any, from, to string) {
	if v, ok := m[from]; ok {
		delete(m, from)
		if _, exists := m[to]; !exists {
			m[to] = v
		}
	}
}

// dropNonPositive removes settings set to zero or less, which the Bindplane
// processor treats as "use the default".
func dropNonPositive(m map[string]any, keys ...string) {
	for _, key := range keys {
		if v, ok := m[key]; ok && isNonPositive(v) {
			delete(m, key)
		}
	}
}

func isZero(v any) bool {
	return v == nil || v == ""
}

func isNonPositive(v any) bool {
	switch val := v.(type) {
	case nil:
		return true
	case int:
		return val <= 0
	case int64:
		return val <= 0
	case uint64:
		return val == 0
	case float64:
		return val <= 0
	case string:
		if val == "" {
			return true
		}
		if n, err := strconv.ParseFloat(val, 64); err == nil {
			return n <= 0
		}
		d, err := time.ParseDuration(val)
		return err == nil && d <= 0
	case time.Duration:
		return val <= 0
	}
	return false
}

// toDuration reads a duration setting as decoded from YAML or set in code.
func toDuration(v any) (time.Duration, bool) {
	switch val := v.(type) {
	case time.Duration:
		return val, true
	case string:
		d, err := time.ParseDuration(val)
		return d, err == nil
	case int:
		return time.Duration(val), true
	case int64:
		return time.Duration(val), true
	}
	return 0, false
}
