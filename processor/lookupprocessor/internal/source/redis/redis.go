// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package redis provides a Redis-backed lookup source. Each lookup reads a hash
// with HGETALL, falling back to GET of a JSON object for string keys.
package redis // import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/source/redis"

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configtls"
	"go.uber.org/zap"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/availability"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

const (
	sourceType = "redis"

	// startPingTimeout bounds the Ping used at Start to surface connectivity
	// and credential problems early.
	startPingTimeout = 2 * time.Second
)

// Config is the configuration for the Redis lookup source.
type Config struct {
	// Endpoint is the Redis server address in host:port form. Required.
	Endpoint string `mapstructure:"endpoint"`

	// Username is the ACL username. Optional.
	Username string `mapstructure:"username"`

	// Password authenticates to the server. Optional.
	Password configopaque.String `mapstructure:"password"`

	// DB is the database number to select.
	// Default: 0
	DB int `mapstructure:"db"`

	// TLS configures the client connection. Plaintext unless set.
	TLS configtls.ClientConfig `mapstructure:"tls,omitempty"`

	// KeyPrefix is prepended to every lookup key as "<key_prefix>:<key>". Optional.
	KeyPrefix string `mapstructure:"key_prefix"`

	// DialTimeout bounds establishing a connection.
	// Default: 2s
	DialTimeout time.Duration `mapstructure:"dial_timeout"`

	// LookupTimeout bounds each lookup, including both commands.
	// Default: 5s
	LookupTimeout time.Duration `mapstructure:"lookup_timeout"`

	// Cache configures caching of successful lookups.
	// Enabled by default.
	Cache lookupsource.CacheConfig `mapstructure:"cache"`
}

// Validate implements lookupsource.SourceConfig.
func (c *Config) Validate() error {
	if c.Endpoint == "" {
		return errors.New("endpoint must be specified")
	}
	if c.DB < 0 {
		return errors.New("db cannot be negative")
	}
	if c.DialTimeout <= 0 {
		return errors.New("dial_timeout must be greater than 0")
	}
	if c.LookupTimeout <= 0 {
		return errors.New("lookup_timeout must be greater than 0")
	}
	return c.Cache.Validate()
}

// NewFactory creates a factory for the Redis source.
func NewFactory() lookupsource.SourceFactory {
	return lookupsource.NewSourceFactory(
		sourceType,
		createDefaultConfig,
		createSource,
	)
}

func createDefaultConfig() lookupsource.SourceConfig {
	return &Config{
		TLS:           configtls.ClientConfig{Insecure: true},
		DialTimeout:   2 * time.Second,
		LookupTimeout: 5 * time.Second,
		Cache: lookupsource.CacheConfig{
			Enabled: true,
			Size:    100_000,
			TTL:     5 * time.Minute,
		},
	}
}

func createSource(
	_ context.Context,
	settings lookupsource.CreateSettings,
	cfg lookupsource.SourceConfig,
) (lookupsource.Source, error) {
	redisCfg := cfg.(*Config)
	logger := settings.TelemetrySettings.Logger.With(zap.String("endpoint", redisCfg.Endpoint))

	s := &redisSource{
		cfg:    redisCfg,
		logger: logger,
		avail:  availability.New(logger, sourceType),
	}

	lookupFn := s.lookup
	cache := lookupsource.NewCache(redisCfg.Cache)
	if redisCfg.Cache.Enabled {
		lookupFn = lookupsource.WrapWithCache(cache, lookupFn)
	}

	return lookupsource.NewSource(
		lookupFn,
		func() string { return sourceType },
		func(ctx context.Context, host component.Host) error {
			if err := cache.Start(ctx, host, settings.ID); err != nil {
				return err
			}
			return s.start(ctx, host)
		},
		func(ctx context.Context) error {
			return errors.Join(s.shutdown(ctx), cache.Shutdown(ctx))
		},
	), nil
}

type redisSource struct {
	cfg    *Config
	logger *zap.Logger
	avail  *availability.Tracker
	client *redis.Client
}

// start creates the client and pings the server. An unreachable server is
// logged and the source starts anyway, so a Redis outage never keeps the
// collector from starting; records pass through un-enriched until it answers.
func (s *redisSource) start(ctx context.Context, _ component.Host) error {
	tlsCfg, err := s.cfg.TLS.LoadTLSConfig(ctx)
	if err != nil {
		return fmt.Errorf("failed to load TLS config: %w", err)
	}

	s.client = redis.NewClient(&redis.Options{
		Addr:        s.cfg.Endpoint,
		Username:    s.cfg.Username,
		Password:    string(s.cfg.Password),
		DB:          s.cfg.DB,
		DialTimeout: s.cfg.DialTimeout,
		TLSConfig:   tlsCfg,
	})

	pingCtx, cancel := context.WithTimeout(ctx, startPingTimeout)
	defer cancel()
	if err := s.client.Ping(pingCtx).Err(); err != nil {
		s.avail.StartDown()
		s.logger.Warn("redis unreachable at startup; collector continues and records pass through un-enriched until redis is reachable", zap.Error(err))
	}
	return nil
}

func (s *redisSource) shutdown(context.Context) error {
	if s.client == nil {
		return nil
	}
	return s.client.Close()
}

func (s *redisSource) lookup(ctx context.Context, key string) (any, bool, error) {
	if s.avail.Skip() {
		return nil, false, availability.ErrUnavailable
	}

	ctx, cancel := context.WithTimeout(ctx, s.cfg.LookupTimeout)
	defer cancel()

	redisKey := key
	if s.cfg.KeyPrefix != "" {
		redisKey = s.cfg.KeyPrefix + ":" + key
	}

	hash, err := s.client.HGetAll(ctx, redisKey).Result()
	if err != nil && !isWrongTypeErr(err) {
		s.avail.MarkDown(err)
		return nil, false, fmt.Errorf("failed to execute HGETALL: %w", err)
	}
	s.avail.MarkUp()

	if err == nil && len(hash) > 0 {
		return toAnyMap(hash), true, nil
	}

	// The key is missing (empty hash) or holds a string: try a JSON object.
	raw, err := s.client.Get(ctx, redisKey).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, false, nil
		}
		s.avail.MarkDown(err)
		return nil, false, fmt.Errorf("failed to execute GET: %w", err)
	}

	var data map[string]string
	if err := json.Unmarshal([]byte(raw), &data); err != nil {
		return nil, false, fmt.Errorf("failed to parse JSON from redis value: %w", err)
	}
	return toAnyMap(data), true, nil
}

// isWrongTypeErr reports whether err is a Redis WRONGTYPE error, returned when
// HGETALL is issued against a key holding a string value.
func isWrongTypeErr(err error) bool {
	return strings.HasPrefix(err.Error(), "WRONGTYPE")
}

func toAnyMap(m map[string]string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
