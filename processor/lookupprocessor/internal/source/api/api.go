// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package api provides an HTTP API lookup source. Each lookup substitutes the
// key into a URL template, retries transient failures with exponential
// backoff, and returns the JSON object response as a map of strings.
package api // import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/source/api"

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.uber.org/zap"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/availability"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

const (
	sourceType = "api"

	// maxResponseBytes caps how much of a response body is read, protecting
	// against endpoints returning huge payloads.
	maxResponseBytes = 1 << 20 // 1 MiB

	// maxErrorBody caps how much of a failing response body is embedded in an
	// error, so a burst of failing lookups cannot bloat memory and logs.
	maxErrorBody = 256
)

// Config is the configuration for the API lookup source.
type Config struct {
	// ClientConfig configures the HTTP client. Endpoint is the request URL
	// template (required): "${key}" or "$key" is replaced with the
	// URL-query-escaped lookup key. Timeout bounds a single request attempt
	// (default 10s). Headers are sent with every request.
	confighttp.ClientConfig `mapstructure:",squash"`

	// Method is the HTTP method.
	// Default: GET
	Method string `mapstructure:"method"`

	// LookupTimeout bounds a whole lookup, including retries and backoff.
	// Default: 5s
	LookupTimeout time.Duration `mapstructure:"lookup_timeout"`

	// MaxRetries is the total number of request attempts per lookup.
	// Default: 3
	MaxRetries int `mapstructure:"max_retries"`

	// InitialDelay is the backoff before the second attempt.
	// Default: 100ms
	InitialDelay time.Duration `mapstructure:"initial_delay"`

	// RetryMultiplier multiplies the backoff after each retry.
	// Default: 2
	RetryMultiplier int `mapstructure:"retry_multiplier"`

	// ResponseMapping maps result field names to dot-separated paths into the
	// JSON response. When empty, the response's top-level fields are returned.
	ResponseMapping map[string]string `mapstructure:"response_mapping"`

	// Cache configures caching of successful lookups.
	// Enabled by default.
	Cache lookupsource.CacheConfig `mapstructure:"cache"`
}

// Validate implements lookupsource.SourceConfig.
func (c *Config) Validate() error {
	if c.Endpoint == "" {
		return errors.New("endpoint must be specified")
	}
	if c.Method == "" {
		return errors.New("method must be specified")
	}
	if c.Timeout <= 0 {
		return errors.New("timeout must be greater than 0")
	}
	if c.LookupTimeout <= 0 {
		return errors.New("lookup_timeout must be greater than 0")
	}
	if c.MaxRetries <= 0 {
		return errors.New("max_retries must be greater than 0")
	}
	if c.InitialDelay <= 0 {
		return errors.New("initial_delay must be greater than 0")
	}
	if c.RetryMultiplier <= 0 {
		return errors.New("retry_multiplier must be greater than 0")
	}
	if err := c.ClientConfig.Validate(); err != nil {
		return err
	}
	return c.Cache.Validate()
}

// NewFactory creates a factory for the API source.
func NewFactory() lookupsource.SourceFactory {
	return lookupsource.NewSourceFactory(
		sourceType,
		createDefaultConfig,
		createSource,
	)
}

func createDefaultConfig() lookupsource.SourceConfig {
	clientCfg := confighttp.NewDefaultClientConfig()
	clientCfg.Timeout = 10 * time.Second
	return &Config{
		ClientConfig:    clientCfg,
		Method:          http.MethodGet,
		LookupTimeout:   5 * time.Second,
		MaxRetries:      3,
		InitialDelay:    100 * time.Millisecond,
		RetryMultiplier: 2,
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
	apiCfg := cfg.(*Config)
	logger := settings.TelemetrySettings.Logger

	s := &apiSource{
		cfg:       apiCfg,
		telemetry: settings.TelemetrySettings,
		logger:    logger,
		avail:     availability.New(logger, sourceType),
	}

	lookupFn := s.lookup
	cache := lookupsource.NewCache(apiCfg.Cache)
	if apiCfg.Cache.Enabled {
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
			s.shutdown()
			return cache.Shutdown(ctx)
		},
	), nil
}

// nonRetryableStatusError is an HTTP status that retrying will not change.
type nonRetryableStatusError struct {
	status int
	body   string
}

func (e *nonRetryableStatusError) Error() string {
	return fmt.Sprintf("API returned non-retryable status %d: %s", e.status, e.body)
}

type apiSource struct {
	cfg       *Config
	telemetry component.TelemetrySettings
	logger    *zap.Logger
	avail     *availability.Tracker
	client    *http.Client
}

func (s *apiSource) start(ctx context.Context, host component.Host) error {
	client, err := s.cfg.ToClient(ctx, host.GetExtensions(), s.telemetry)
	if err != nil {
		return fmt.Errorf("failed to create HTTP client: %w", err)
	}
	s.client = client
	return nil
}

func (s *apiSource) shutdown() {
	if s.client != nil {
		s.client.CloseIdleConnections()
	}
}

// lookup honors the caller's context and bounds the whole call, retries
// included, by lookup_timeout. Non-retryable statuses abort immediately, and
// cancellation aborts a pending backoff.
func (s *apiSource) lookup(ctx context.Context, key string) (any, bool, error) {
	if s.avail.Skip() {
		return nil, false, availability.ErrUnavailable
	}

	requestURL := substituteURL(s.cfg.Endpoint, key)
	if _, err := url.Parse(requestURL); err != nil {
		return nil, false, fmt.Errorf("invalid URL after substitution: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, s.cfg.LookupTimeout)
	defer cancel()

	var lastErr error
	delay := s.cfg.InitialDelay
	for attempt := range s.cfg.MaxRetries {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, false, ctx.Err()
			case <-time.After(delay):
			}
			delay *= time.Duration(s.cfg.RetryMultiplier)
		}

		data, found, err := s.request(ctx, requestURL)
		if err == nil {
			s.avail.MarkUp()
			return data, found, nil
		}

		// The endpoint answered, so this is a per-key result, not an outage.
		if _, ok := errors.AsType[*nonRetryableStatusError](err); ok {
			s.avail.MarkUp()
			return nil, false, err
		}

		lastErr = err
		s.logger.Debug("API request failed", zap.Error(err), zap.Int("attempt", attempt+1))
	}

	s.avail.MarkDown(lastErr)
	return nil, false, fmt.Errorf("API request failed after %d attempts: %w", s.cfg.MaxRetries, lastErr)
}

func (s *apiSource) request(ctx context.Context, requestURL string) (any, bool, error) {
	req, err := http.NewRequestWithContext(ctx, s.cfg.Method, requestURL, http.NoBody)
	if err != nil {
		return nil, false, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, false, fmt.Errorf("failed to execute request: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, false, fmt.Errorf("failed to read response body: %w", err)
	}

	switch {
	case resp.StatusCode == http.StatusOK:
	case resp.StatusCode == http.StatusNotFound:
		return nil, false, nil
	case isRetryableStatus(resp.StatusCode):
		return nil, false, fmt.Errorf("API returned status %d: %s", resp.StatusCode, truncateForError(body))
	default:
		return nil, false, &nonRetryableStatusError{status: resp.StatusCode, body: truncateForError(body)}
	}

	var data map[string]any
	if err := json.Unmarshal(body, &data); err != nil {
		return nil, false, fmt.Errorf("failed to parse JSON response: %w", err)
	}

	result := make(map[string]any)
	if len(s.cfg.ResponseMapping) == 0 {
		for k, v := range data {
			result[k] = valueToString(v)
		}
		return result, true, nil
	}
	for field, path := range s.cfg.ResponseMapping {
		v, ok := extractPath(data, path)
		if !ok {
			s.logger.Debug("response_mapping path not found", zap.String("path", path))
			continue
		}
		result[field] = valueToString(v)
	}
	return result, true, nil
}

// isRetryableStatus reports whether an HTTP status warrants a retry: 5xx,
// 408 (request timeout) and 429 (too many requests).
func isRetryableStatus(status int) bool {
	return status >= 500 || status == http.StatusRequestTimeout || status == http.StatusTooManyRequests
}

func substituteURL(tmpl, key string) string {
	encoded := url.QueryEscape(key)
	return strings.NewReplacer(
		"${fieldValue}", encoded,
		"$fieldValue", encoded,
		"${key}", encoded,
		"$key", encoded,
	).Replace(tmpl)
}

func truncateForError(body []byte) string {
	if len(body) <= maxErrorBody {
		return string(body)
	}
	return string(body[:maxErrorBody]) + "...(truncated)"
}

// extractPath walks a dot-separated path through nested JSON objects.
func extractPath(data map[string]any, path string) (any, bool) {
	var current any = data
	for part := range strings.SplitSeq(path, ".") {
		m, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		if current, ok = m[part]; !ok {
			return nil, false
		}
	}
	return current, true
}

// valueToString renders a decoded JSON value as a string: scalars as text,
// null as empty, arrays and objects as JSON.
func valueToString(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case float64:
		return fmt.Sprintf("%v", val)
	case bool:
		return fmt.Sprintf("%t", val)
	case nil:
		return ""
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return fmt.Sprintf("%v", val)
		}
		return string(b)
	}
}
