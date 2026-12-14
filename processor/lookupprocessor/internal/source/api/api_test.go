// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/availability"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

func TestNewFactory(t *testing.T) {
	factory := NewFactory()
	require.NotNil(t, factory)
	assert.Equal(t, "api", factory.Type())
}

func TestCreateDefaultConfig(t *testing.T) {
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	assert.Equal(t, http.MethodGet, cfg.Method)
	assert.Equal(t, 10*time.Second, cfg.Timeout)
	assert.Equal(t, 5*time.Second, cfg.LookupTimeout)
	assert.Equal(t, 3, cfg.MaxRetries)
	assert.Equal(t, 100*time.Millisecond, cfg.InitialDelay)
	assert.Equal(t, 2, cfg.RetryMultiplier)
	assert.Equal(t, lookupsource.CacheConfig{Enabled: true, Size: 100_000, TTL: 5 * time.Minute}, cfg.Cache)

	cfg.Endpoint = "http://localhost/${key}"
	require.NoError(t, cfg.Validate())
}

func TestConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{name: "valid", mutate: func(*Config) {}},
		{name: "missing endpoint", mutate: func(c *Config) { c.Endpoint = "" }, wantErr: "endpoint must be specified"},
		{name: "missing method", mutate: func(c *Config) { c.Method = "" }, wantErr: "method must be specified"},
		{name: "zero timeout", mutate: func(c *Config) { c.Timeout = 0 }, wantErr: "timeout must be greater than 0"},
		{name: "zero lookup_timeout", mutate: func(c *Config) { c.LookupTimeout = 0 }, wantErr: "lookup_timeout must be greater than 0"},
		{name: "zero max_retries", mutate: func(c *Config) { c.MaxRetries = 0 }, wantErr: "max_retries must be greater than 0"},
		{name: "zero initial_delay", mutate: func(c *Config) { c.InitialDelay = 0 }, wantErr: "initial_delay must be greater than 0"},
		{name: "zero retry_multiplier", mutate: func(c *Config) { c.RetryMultiplier = 0 }, wantErr: "retry_multiplier must be greater than 0"},
		{name: "bad cache", mutate: func(c *Config) { c.Cache.Size = 0 }, wantErr: "cache.size"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := createDefaultConfig().(*Config)
			cfg.Endpoint = "http://localhost/${key}"
			tt.mutate(cfg)
			err := cfg.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func testConfig(endpoint string) *Config {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = endpoint
	cfg.Timeout = 2 * time.Second
	cfg.InitialDelay = time.Millisecond
	cfg.Cache.Enabled = false
	return cfg
}

func startSource(t *testing.T, cfg *Config, logger *zap.Logger) lookupsource.Source {
	t.Helper()
	set := lookupsource.CreateSettings{TelemetrySettings: componenttest.NewNopTelemetrySettings()}
	set.TelemetrySettings.Logger = logger
	src, err := NewFactory().CreateSource(t.Context(), set, cfg)
	require.NoError(t, err)
	require.NoError(t, src.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, src.Shutdown(t.Context())) })
	return src
}

func TestFlattenJSON(t *testing.T) {
	var gotPath, gotMethod, gotAuth atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath.Store(r.URL.Path)
		gotMethod.Store(r.Method)
		gotAuth.Store(r.Header.Get("Authorization"))
		_, _ = fmt.Fprintln(w, `{"host":"h1","count":42,"ok":true,"none":null,"tags":["a","b"]}`)
	}))
	defer server.Close()

	cfg := testConfig(server.URL + "/lookup/${key}")
	cfg.Headers = configopaque.MapList{{Name: "Authorization", Value: "Bearer t"}}
	src := startSource(t, cfg, zap.NewNop())

	got, found, err := src.Lookup(t.Context(), "0.0.0.0")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, map[string]any{"host": "h1", "count": "42", "ok": "true", "none": "", "tags": `["a","b"]`}, got)
	assert.Equal(t, "/lookup/0.0.0.0", gotPath.Load())
	assert.Equal(t, http.MethodGet, gotMethod.Load())
	assert.Equal(t, "Bearer t", gotAuth.Load())
}

func TestMethod(t *testing.T) {
	var gotMethod atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod.Store(r.Method)
		_, _ = fmt.Fprintln(w, `{"k":"v"}`)
	}))
	defer server.Close()

	cfg := testConfig(server.URL)
	cfg.Method = http.MethodPost
	src := startSource(t, cfg, zap.NewNop())
	_, _, err := src.Lookup(t.Context(), "any")
	require.NoError(t, err)
	assert.Equal(t, http.MethodPost, gotMethod.Load())
}

func TestResponseMapping(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintln(w, `{"data":{"hostname":"h1","owner":{"team":"sre"}}}`)
	}))
	defer server.Close()

	cfg := testConfig(server.URL + "/h/${key}")
	cfg.ResponseMapping = map[string]string{
		"host":    "data.hostname",
		"team":    "data.owner.team",
		"missing": "data.nope",
		"through": "data.hostname.deeper",
	}
	src := startSource(t, cfg, zap.NewNop())

	got, found, err := src.Lookup(t.Context(), "any")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, map[string]any{"host": "h1", "team": "sre"}, got, "unresolvable paths are skipped")
}

func TestRetryThenSuccess(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) < 3 {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		_, _ = fmt.Fprintln(w, `{"k":"v"}`)
	}))
	defer server.Close()

	src := startSource(t, testConfig(server.URL), zap.NewNop())
	got, found, err := src.Lookup(t.Context(), "any")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, map[string]any{"k": "v"}, got)
	assert.EqualValues(t, 3, attempts.Load())
}

func TestAllRetriesFailMarksDown(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		http.Error(w, "boom", http.StatusBadGateway)
	}))
	defer server.Close()

	core, logs := observer.New(zapcore.DebugLevel)
	src := startSource(t, testConfig(server.URL), zap.New(core))

	_, _, err := src.Lookup(t.Context(), "any")
	require.ErrorContains(t, err, "API request failed after 3 attempts")
	assert.EqualValues(t, 3, attempts.Load())
	assert.Len(t, logs.FilterLevelExact(zapcore.WarnLevel).All(), 1)

	_, _, err = src.Lookup(t.Context(), "any")
	require.ErrorIs(t, err, availability.ErrUnavailable, "the next lookup inside the window is skipped")
	assert.EqualValues(t, 3, attempts.Load())
}

func TestNotFoundIsNotRetried(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		http.Error(w, "missing", http.StatusNotFound)
	}))
	defer server.Close()

	src := startSource(t, testConfig(server.URL), zap.NewNop())
	got, found, err := src.Lookup(t.Context(), "any")
	require.NoError(t, err)
	assert.False(t, found)
	assert.Nil(t, got)
	assert.EqualValues(t, 1, attempts.Load(), "404 must not be retried")
}

func TestNonRetryableStatusAbortsImmediately(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		http.Error(w, "nope", http.StatusForbidden)
	}))
	defer server.Close()

	src := startSource(t, testConfig(server.URL), zap.NewNop())
	_, _, err := src.Lookup(t.Context(), "any")
	require.ErrorContains(t, err, "non-retryable status 403")
	assert.EqualValues(t, 1, attempts.Load(), "403 must not be retried")

	_, _, err = src.Lookup(t.Context(), "any")
	require.NotErrorIs(t, err, availability.ErrUnavailable, "the endpoint answered, so it is not down")
}

func TestStatus429Retried(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		http.Error(w, "rate", http.StatusTooManyRequests)
	}))
	defer server.Close()

	src := startSource(t, testConfig(server.URL), zap.NewNop())
	_, _, err := src.Lookup(t.Context(), "any")
	require.Error(t, err)
	assert.EqualValues(t, 3, attempts.Load(), "429 must be retried up to max_retries attempts")
}

func TestContextCancelAbortsRetry(t *testing.T) {
	var attempts atomic.Int32
	firstAttempt := make(chan struct{})
	var once sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		once.Do(func() { close(firstAttempt) })
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer server.Close()

	cfg := testConfig(server.URL)
	cfg.InitialDelay = time.Minute
	src := startSource(t, cfg, zap.NewNop())

	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-firstAttempt
		cancel()
	}()

	_, _, err := src.Lookup(ctx, "any")
	require.ErrorIs(t, err, context.Canceled, "cancel must abort the pending one-minute backoff")
	assert.EqualValues(t, 1, attempts.Load())
}

func TestLookupTimeoutBoundsRetries(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer server.Close()

	cfg := testConfig(server.URL)
	cfg.InitialDelay = time.Minute
	cfg.LookupTimeout = 50 * time.Millisecond
	src := startSource(t, cfg, zap.NewNop())

	_, _, err := src.Lookup(t.Context(), "any")
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestBodyTruncatedAtLimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"padding":"`))
		_, _ = w.Write([]byte(strings.Repeat("a", maxResponseBytes+4096)))
		_, _ = w.Write([]byte(`"}`))
	}))
	defer server.Close()

	src := startSource(t, testConfig(server.URL), zap.NewNop())
	_, _, err := src.Lookup(t.Context(), "any")
	require.ErrorContains(t, err, "failed to parse JSON response", "a body over the cap is cut off mid-JSON")
}

func TestCacheAvoidsSecondRequest(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		_, _ = fmt.Fprintln(w, `{"k":"v"}`)
	}))
	defer server.Close()

	cfg := testConfig(server.URL)
	cfg.Cache.Enabled = true
	src := startSource(t, cfg, zap.NewNop())
	for range 3 {
		got, found, err := src.Lookup(t.Context(), "any")
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, map[string]any{"k": "v"}, got)
	}
	assert.EqualValues(t, 1, attempts.Load())
}

func TestUnreachableMarksDown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	src := startSource(t, testConfig("http://"+addr), zap.NewNop())
	_, _, err = src.Lookup(t.Context(), "any")
	require.ErrorContains(t, err, "failed to execute request")
	_, _, err = src.Lookup(t.Context(), "any")
	require.ErrorIs(t, err, availability.ErrUnavailable)
}

func TestTruncateForError(t *testing.T) {
	assert.Equal(t, "oops", truncateForError([]byte("oops")))

	got := truncateForError([]byte(strings.Repeat("x", maxErrorBody+128)))
	assert.Len(t, got, maxErrorBody+len("...(truncated)"))
	assert.True(t, strings.HasSuffix(got, "...(truncated)"))
}

func TestSubstituteURL(t *testing.T) {
	cases := map[string]struct {
		tmpl string
		want string
	}{
		"fieldValue":        {tmpl: "https://example.com/$fieldValue", want: "https://example.com/a%2Fb"},
		"braced fieldValue": {tmpl: "https://example.com/${fieldValue}", want: "https://example.com/a%2Fb"},
		"key":               {tmpl: "https://example.com?q=$key", want: "https://example.com?q=a%2Fb"},
		"braced key":        {tmpl: "https://example.com?q=${key}", want: "https://example.com?q=a%2Fb"},
		"no placeholder":    {tmpl: "https://example.com", want: "https://example.com"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, substituteURL(tc.tmpl, "a/b"))
		})
	}
}
