// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"bufio"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configtls"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/availability"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

func TestNewFactory(t *testing.T) {
	factory := NewFactory()
	require.NotNil(t, factory)
	assert.Equal(t, "redis", factory.Type())
}

func TestCreateDefaultConfig(t *testing.T) {
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	assert.Equal(t, 2*time.Second, cfg.DialTimeout)
	assert.Equal(t, 5*time.Second, cfg.LookupTimeout)
	assert.True(t, cfg.TLS.Insecure, "plaintext unless TLS is configured")
	assert.Equal(t, lookupsource.CacheConfig{Enabled: true, Size: 100_000, TTL: 5 * time.Minute}, cfg.Cache)

	cfg.Endpoint = "localhost:6379"
	require.NoError(t, cfg.Validate())
}

func TestConfigValidate(t *testing.T) {
	valid := func() *Config {
		cfg := createDefaultConfig().(*Config)
		cfg.Endpoint = "localhost:6379"
		return cfg
	}
	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{name: "valid", mutate: func(*Config) {}},
		{name: "missing endpoint", mutate: func(c *Config) { c.Endpoint = "" }, wantErr: "endpoint must be specified"},
		{name: "negative db", mutate: func(c *Config) { c.DB = -1 }, wantErr: "db cannot be negative"},
		{name: "zero dial_timeout", mutate: func(c *Config) { c.DialTimeout = 0 }, wantErr: "dial_timeout must be greater than 0"},
		{name: "zero lookup_timeout", mutate: func(c *Config) { c.LookupTimeout = 0 }, wantErr: "lookup_timeout must be greater than 0"},
		{name: "bad cache", mutate: func(c *Config) { c.Cache.Size = 0 }, wantErr: "cache.size"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid()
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

func testConfig(endpoint string) *Config {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = endpoint
	cfg.Cache.Enabled = false
	return cfg
}

func TestHashLookup(t *testing.T) {
	srv := miniredis.RunT(t)
	srv.HSet("10.0.0.1", "host", "web-1", "env", "prod")

	src := startSource(t, testConfig(srv.Addr()), zap.NewNop())
	got, found, err := src.Lookup(t.Context(), "10.0.0.1")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, map[string]any{"host": "web-1", "env": "prod"}, got)
}

func TestJSONStringFallback(t *testing.T) {
	srv := miniredis.RunT(t)
	require.NoError(t, srv.Set("user:42", `{"name":"alice","team":"sre"}`))

	src := startSource(t, testConfig(srv.Addr()), zap.NewNop())
	got, found, err := src.Lookup(t.Context(), "user:42")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, map[string]any{"name": "alice", "team": "sre"}, got)
}

func TestInvalidJSONString(t *testing.T) {
	srv := miniredis.RunT(t)
	require.NoError(t, srv.Set("k", `not json`))

	src := startSource(t, testConfig(srv.Addr()), zap.NewNop())
	_, _, err := src.Lookup(t.Context(), "k")
	require.ErrorContains(t, err, "failed to parse JSON from redis value")
}

func TestNotFound(t *testing.T) {
	srv := miniredis.RunT(t)

	src := startSource(t, testConfig(srv.Addr()), zap.NewNop())
	got, found, err := src.Lookup(t.Context(), "missing")
	require.NoError(t, err)
	assert.False(t, found)
	assert.Nil(t, got)
}

func TestKeyPrefix(t *testing.T) {
	srv := miniredis.RunT(t)
	srv.HSet("hosts:10.0.0.1", "host", "web-1")

	cfg := testConfig(srv.Addr())
	cfg.KeyPrefix = "hosts"
	src := startSource(t, cfg, zap.NewNop())
	got, found, err := src.Lookup(t.Context(), "10.0.0.1")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, map[string]any{"host": "web-1"}, got)
}

func TestAuthAndDB(t *testing.T) {
	srv := miniredis.RunT(t)
	srv.RequireUserAuth("svc", "s3cret")
	srv.Select(3)
	srv.HSet("k", "v", "1")

	cfg := testConfig(srv.Addr())
	cfg.Username = "svc"
	cfg.Password = "s3cret"
	cfg.DB = 3
	src := startSource(t, cfg, zap.NewNop())
	got, found, err := src.Lookup(t.Context(), "k")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, map[string]any{"v": "1"}, got)
}

func TestCacheAvoidsSecondRoundTrip(t *testing.T) {
	srv := miniredis.RunT(t)
	srv.HSet("k", "v", "1")

	cfg := testConfig(srv.Addr())
	cfg.Cache.Enabled = true
	src := startSource(t, cfg, zap.NewNop())

	_, found, err := src.Lookup(t.Context(), "k")
	require.NoError(t, err)
	require.True(t, found)
	srv.Del("k")

	got, found, err := src.Lookup(t.Context(), "k")
	require.NoError(t, err)
	require.True(t, found, "second lookup is served from the cache")
	assert.Equal(t, map[string]any{"v": "1"}, got)
}

func TestUnreachableAtStartWarnsAndSkips(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	src := startSource(t, testConfig(unreachableAddr(t)), zap.New(core))
	require.Len(t, logs.FilterMessageSnippet("redis unreachable at startup").All(), 1)

	// A skipped lookup returns without dialing; refused dials through go-redis
	// retries would take far longer than this.
	start := time.Now()
	for range 100 {
		_, _, err := src.Lookup(t.Context(), "k")
		require.ErrorIs(t, err, availability.ErrUnavailable)
	}
	require.Less(t, time.Since(start), 500*time.Millisecond, "100 skipped lookups must not dial")
}

func TestReachableAtStartNoWarn(t *testing.T) {
	srv := miniredis.RunT(t)
	core, logs := observer.New(zapcore.DebugLevel)
	startSource(t, testConfig(srv.Addr()), zap.New(core))
	assert.Empty(t, logs.FilterLevelExact(zapcore.WarnLevel).All())
}

func TestBadTLSConfigFailsStart(t *testing.T) {
	cfg := testConfig("localhost:6379")
	cfg.TLS = configtls.ClientConfig{Config: configtls.Config{CAFile: "/does/not/exist"}}
	set := lookupsource.CreateSettings{TelemetrySettings: componenttest.NewNopTelemetrySettings()}
	src, err := NewFactory().CreateSource(t.Context(), set, cfg)
	require.NoError(t, err)
	require.ErrorContains(t, src.Start(t.Context(), componenttest.NewNopHost()), "failed to load TLS config")
}

func TestGETFailureAfterHGETALLMarksDown(t *testing.T) {
	srv := startFlakyRedis(t)
	core, logs := observer.New(zapcore.DebugLevel)

	src := startSource(t, testConfig(srv.ln.Addr().String()), zap.New(core))
	require.Empty(t, logs.FilterLevelExact(zapcore.WarnLevel).All(), "PING succeeded, source starts up")

	_, _, err := src.Lookup(t.Context(), "k")
	require.ErrorContains(t, err, "failed to execute GET", "HGETALL answered WRONGTYPE, so the failure must come from GET")
	require.Positive(t, srv.gets.Load())
	require.Len(t, logs.FilterLevelExact(zapcore.WarnLevel).All(), 1, "a GET failure marks the source down")

	_, _, err = src.Lookup(t.Context(), "k")
	require.ErrorIs(t, err, availability.ErrUnavailable, "the next lookup inside the window is skipped")
}

func unreachableAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}

// flakyRedis is a minimal RESP server that answers HGETALL with WRONGTYPE and
// drops the connection on GET, so a lookup fails on the second command rather
// than the first. miniredis cannot fail one command and not another.
type flakyRedis struct {
	ln   net.Listener
	gets atomic.Int32
}

func startFlakyRedis(t *testing.T) *flakyRedis {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	f := &flakyRedis{ln: ln}
	go f.serve()
	t.Cleanup(func() { _ = ln.Close() })
	return f
}

func (f *flakyRedis) serve() {
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}
		go f.handle(conn)
	}
}

func (f *flakyRedis) handle(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	for {
		args, err := readRESPArray(r)
		if err != nil {
			return
		}
		switch strings.ToUpper(args[0]) {
		case "PING":
			_, _ = conn.Write([]byte("+PONG\r\n"))
		case "HGETALL":
			_, _ = conn.Write([]byte("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"))
		case "GET":
			f.gets.Add(1)
			return // drop the connection mid-lookup
		case "HELLO":
			_, _ = conn.Write([]byte("-ERR unknown command 'HELLO'\r\n")) // go-redis falls back to RESP2
		default:
			_, _ = conn.Write([]byte("+OK\r\n"))
		}
	}
}

// readRESPArray parses one client command: *N then N bulk strings.
func readRESPArray(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array, got %q", line)
	}
	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for range n {
		if _, err := r.ReadString('\n'); err != nil { // $len
			return nil, err
		}
		s, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		args = append(args, strings.TrimSuffix(s, "\r\n"))
	}
	return args, nil
}
