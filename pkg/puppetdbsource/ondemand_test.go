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
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

// onDemandConfig is the default config pointed at endpoint with the fixture
// facts, so on-demand tests run with the shipped cache defaults.
func onDemandConfig(endpoint string) *Config {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = endpoint
	cfg.Facts = fixtureFacts()
	return cfg
}

func TestOnDemandIsTheDefault(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	require.Equal(t, modeOnDemand, cfg.Mode)
	require.Equal(t, lookupsource.CacheConfig{
		Enabled:     true,
		Size:        defaultCacheSize,
		TTL:         30 * time.Minute,
		NegativeTTL: 5 * time.Minute,
	}, cfg.Cache)
}

func TestOnDemandLookup(t *testing.T) {
	s := newPuppetDBServer(t, "ovx9")
	src, _ := newTestSource(t, onDemandConfig(s.URL))
	require.NoError(t, src.Start(context.Background(), componenttest.NewNopHost()))
	require.Empty(t, s.recorded(), "on-demand mode loads nothing at start")

	got := mustLookup(t, src, "web01.example.com")
	require.Equal(t, map[string]any{
		"puppet.os.family": "Debian",
		"puppet.role":      "web",
		"puppet.cpus":      "20",
		"puppet.virtual":   "true",
	}, got)

	reqs := s.recorded()
	require.Len(t, reqs, 1)
	require.JSONEq(t, `["extract",["certname","facts.is_virtual","facts.no.such.fact","facts.os.family","facts.processors.count","trusted.extensions.pp_role"],["=","certname","web01.example.com"]]`,
		reqs[0].Get("query"))

	requireMiss(t, src, "nope.example.com")
	requireMiss(t, src, "web01", "short names only match when match_short_hostname is on")
	requireMiss(t, src, "", "an empty key is never queried")
	require.Len(t, s.recorded(), 3)
}

func TestOnDemandQueryFilterIsAnded(t *testing.T) {
	s := newPuppetDBServer(t, "ovx9")
	cfg := onDemandConfig(s.URL)
	cfg.Query = `["=", "environment", "production"]`
	src, _ := newTestSource(t, cfg)
	mustLookup(t, src, "web01.example.com")

	require.JSONEq(t, `["extract",["certname","facts.is_virtual","facts.no.such.fact","facts.os.family","facts.processors.count","trusted.extensions.pp_role"],["and",["=","certname","web01.example.com"],["=","environment","production"]]]`,
		s.recorded()[0].Get("query"))
}

func TestOnDemandCache(t *testing.T) {
	t.Run("hits and misses are cached", func(t *testing.T) {
		s := newPuppetDBServer(t, "ovx9")
		src, _ := newTestSource(t, onDemandConfig(s.URL))
		for range 3 {
			mustLookup(t, src, "web01.example.com")
			requireMiss(t, src, "nope.example.com")
		}
		require.Len(t, s.recorded(), 2, "one query per host, found or not")
	})
	t.Run("disabled cache queries every time", func(t *testing.T) {
		s := newPuppetDBServer(t, "ovx9")
		cfg := onDemandConfig(s.URL)
		cfg.Cache.Enabled = false
		src, _ := newTestSource(t, cfg)
		for range 3 {
			mustLookup(t, src, "web01.example.com")
		}
		require.Len(t, s.recorded(), 3)
	})
	t.Run("errors are not cached", func(t *testing.T) {
		s := newPuppetDBServer(t, "ovx9")
		src, _ := newTestSource(t, onDemandConfig(s.URL))
		s.fail(http.StatusInternalServerError, "boom")
		_, _, err := src.Lookup(context.Background(), "web01.example.com")
		require.ErrorContains(t, err, "500")

		s.recover()
		src.avail.markUp()
		mustLookup(t, src, "web01.example.com")
	})
}

// TestOnDemandMemoryIsBounded checks that the cache, not the estate size,
// bounds what an on-demand source holds.
func TestOnDemandMemoryIsBounded(t *testing.T) {
	s := newPuppetDBServer(t, "ovx9")
	cfg := onDemandConfig(s.URL)
	cfg.Cache.Size = 5
	src, _ := newTestSource(t, cfg)

	bulk, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: s.URL, Facts: fixtureFacts(), PageSize: 20})
	require.NoError(t, bulk.load(context.Background()))
	idx := bulk.data.Load()
	require.Len(t, idx.byCertname, 50)

	for certname := range idx.byCertname {
		mustLookup(t, src, certname)
		require.LessOrEqual(t, src.cache.Size(), 5)
	}
	require.Equal(t, 5, src.cache.Size())
}

func TestOnDemandShortHostname(t *testing.T) {
	s := newPuppetDBServer(t, "ovx9")
	cfg := onDemandConfig(s.URL)
	cfg.MatchShortHostname = true
	cfg.Cache.Enabled = false
	src, logs := newTestSource(t, cfg)

	got := mustLookup(t, src, "db01")
	require.Equal(t, "database", got["puppet.role"])
	q := s.recorded()[0]
	require.JSONEq(t, `["extract",["certname","facts.is_virtual","facts.no.such.fact","facts.os.family","facts.processors.count","trusted.extensions.pp_role"],["~","certname","^db01(\\.|$)"]]`, q.Get("query"))
	require.Equal(t, "2", q.Get("limit"), "two rows are enough to tell unique from ambiguous")
	require.JSONEq(t, `[{"field":"certname"}]`, q.Get("order_by"))

	for range 3 {
		requireMiss(t, src, "web01", "web01.example.com and web01.other.com share a short name, so neither wins")
	}
	ambiguous := logs.FilterMessageSnippet("short hostname").All()
	require.Len(t, ambiguous, 1, "an ambiguous name is logged once")
	require.Equal(t, "web01", ambiguous[0].ContextMap()["name"])

	got = mustLookup(t, src, "db01.example.com")
	require.Equal(t, "database", got["puppet.role"])
	require.Contains(t, s.recorded()[len(s.recorded())-1].Get("query"), `["=","certname","db01.example.com"]`,
		"a dotted key is a certname, never a short name")

	src2, _ := newTestSource(t, cfg)
	requireMiss(t, src2, "a+b")
	require.Contains(t, s.recorded()[len(s.recorded())-1].Get("query"), `^a\\+b(\\.|$)`, "the short name is regex-escaped")
}

// TestOnDemandMatchesBulk checks that both modes return the same facts for
// every certname, every short name, and keys that are not in the inventory.
func TestOnDemandMatchesBulk(t *testing.T) {
	for _, server := range []string{"pdb8", "ovx8", "ovx9", "ovx9tls"} {
		for _, short := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/match_short_hostname=%t", server, short), func(t *testing.T) {
				s := newPuppetDBServer(t, server)
				bulk, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: s.URL, Facts: fixtureFacts(), PageSize: 20, MatchShortHostname: short})
				require.NoError(t, bulk.load(context.Background()))
				cfg := onDemandConfig(s.URL)
				cfg.MatchShortHostname = short
				onDemand, _ := newTestSource(t, cfg)

				keys := []string{"nope.example.com", "nope", "web01", ""}
				for certname := range bulk.data.Load().byCertname {
					name, _, _ := strings.Cut(certname, ".")
					keys = append(keys, certname, name)
				}
				for _, key := range keys {
					wantVal, wantFound, err := bulk.Lookup(context.Background(), key)
					require.NoError(t, err)
					gotVal, gotFound, err := onDemand.Lookup(context.Background(), key)
					require.NoError(t, err)
					require.Equal(t, wantFound, gotFound, key)
					require.Equal(t, wantVal, gotVal, key)
				}
			})
		}
	}
}

func TestOnDemandAvailability(t *testing.T) {
	s := newPuppetDBServer(t, "ovx9")
	src, logs := newTestSource(t, onDemandConfig(s.URL))
	clock := clockwork.NewFakeClock()
	src.avail.clock = clock

	s.fail(http.StatusServiceUnavailable, "down")
	_, _, err := src.Lookup(context.Background(), "web01.example.com")
	require.ErrorContains(t, err, "503")
	require.Len(t, s.recorded(), 1)

	_, _, err = src.Lookup(context.Background(), "db01.example.com")
	require.ErrorIs(t, err, errSourceUnavailable, "inside the retry window nothing reaches PuppetDB")
	require.Len(t, s.recorded(), 1)
	require.Equal(t, 1, logs.FilterMessageSnippet("unavailable").FilterLevelExact(zapcore.WarnLevel).Len())

	s.recover()
	clock.Advance(sourceRetryInterval)
	mustLookup(t, src, "db01.example.com")
	mustLookup(t, src, "web01.example.com")
	require.Equal(t, 1, logs.FilterMessageSnippet("reachable again").Len())
}

func TestOnDemandLookupTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })

	cfg := onDemandConfig(srv.URL)
	cfg.LookupTimeout = 50 * time.Millisecond
	src, _ := newTestSource(t, cfg)

	_, _, err := src.Lookup(context.Background(), "web01.example.com")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.True(t, src.avail.down.Load(), "a timed-out PuppetDB is treated as down")
}

func TestOnDemandCallerCancel(t *testing.T) {
	inFlight := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inFlight <- struct{}{}
		select {
		case <-r.Context().Done():
			return
		case <-release:
		}
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)
	src, _ := newTestSource(t, onDemandConfig(srv.URL))

	t.Run("already canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err := src.Lookup(ctx, "web01.example.com")
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, inFlight, "a canceled caller sends no query")
	})
	t.Run("canceled while waiting", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, _, err := src.Lookup(ctx, "web01.example.com")
			done <- err
		}()
		require.Eventually(t, func() bool { return len(inFlight) == 1 }, 5*time.Second, 10*time.Millisecond)
		cancel()
		require.Eventually(t, func() bool { return len(done) == 1 }, 5*time.Second, 10*time.Millisecond)
		require.ErrorIs(t, <-done, context.Canceled)
		close(release)
		require.False(t, src.avail.down.Load(), "a caller giving up is not an outage")
	})
}

func TestOnDemandBadFilter(t *testing.T) {
	src, _ := newTestSource(t, onDemandConfig("http://puppetdb:8080"))
	src.filter = []byte("not json") // Validate and newPuppetDB reject this; guard the query builder anyway
	_, _, err := src.Lookup(context.Background(), "web01.example.com")
	require.ErrorContains(t, err, "build puppetdb query")
}

// TestOnDemandConcurrentLookupsShareOneQuery checks that records from one host
// arriving together, before its facts are cached, cost one query.
func TestOnDemandConcurrentLookupsShareOneQuery(t *testing.T) {
	inner := newPuppetDBServer(t, "ovx9")
	release := make(chan struct{})
	var mu sync.Mutex
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		mu.Unlock()
		<-release
		inner.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	src, _ := newTestSource(t, onDemandConfig(srv.URL))
	const callers = 20
	results := make(chan map[string]any, callers)
	for range callers {
		go func() {
			got, _, _ := src.Lookup(context.Background(), "web01.example.com")
			m, _ := got.(map[string]any)
			results <- m
		}()
	}
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return requests == 1
	}, 5*time.Second, 10*time.Millisecond)
	close(release)
	for range callers {
		require.Equal(t, "web", (<-results)["puppet.role"])
	}
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 1, requests)
}

func TestOnDemandShutdownCancelsInFlightLookup(t *testing.T) {
	inFlight := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		inFlight <- struct{}{}
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	cfg := onDemandConfig(srv.URL)
	cfg.LookupTimeout = time.Hour
	src, err := newPuppetDB(cfg, zap.NewNop())
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		_, _, err := src.Lookup(context.Background(), "web01.example.com")
		done <- err
	}()
	require.Eventually(t, func() bool { return len(inFlight) == 1 }, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, src.Shutdown(context.Background()))
	require.Eventually(t, func() bool { return len(done) == 1 }, 5*time.Second, 10*time.Millisecond)
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestOnDemandWarnsAboutBulkSettings(t *testing.T) {
	cfg := onDemandConfig("http://puppetdb:8080")
	_, logs := newTestSource(t, cfg)
	require.Zero(t, logs.FilterMessageSnippet("bulk mode").Len(), "defaults are not a warning")

	cfg.ReloadInterval = 5 * time.Minute
	cfg.PageSize = 50
	cfg.MaxNodes = 10
	_, logs = newTestSource(t, cfg)
	entries := logs.FilterMessageSnippet("bulk mode").All()
	require.Len(t, entries, 1)
	require.Equal(t, []any{"reload_interval", "page_size", "max_nodes"}, entries[0].ContextMap()["settings"])
}
