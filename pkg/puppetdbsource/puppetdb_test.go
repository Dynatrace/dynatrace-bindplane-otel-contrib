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
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configtls"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

// fixtureFacts is the fact selection the testdata/puppetdb fixtures were
// captured with, against live PuppetDB 8.8.1, OpenVoxDB 8.17.0, OpenVoxDB
// 9.1.0, and OpenVoxDB 9.1.0 configured with PuppetDB 9's mTLS-only defaults.
func fixtureFacts() Facts {
	return Facts{
		"facts.os.family":            "puppet.os.family",
		"trusted.extensions.pp_role": "puppet.role",
		"facts.processors.count":     "puppet.cpus",
		"facts.is_virtual":           "puppet.virtual",
		"facts.no.such.fact":         "puppet.missing",
	}
}

// fixtureExtract is the extract the fixtures answer: certname first, then the
// fact paths sorted so the query is stable regardless of map order.
const fixtureExtract = `["extract",["certname","facts.is_virtual","facts.no.such.fact","facts.os.family","facts.processors.count","trusted.extensions.pp_role"]]`

// puppetDBServer serves recorded inventory pages and records the requests it
// received.
type puppetDBServer struct {
	*httptest.Server
	mu       sync.Mutex
	requests []url.Values
	status   atomic.Int64 // non-zero forces this status with body
	body     atomic.Value // string
}

func (s *puppetDBServer) recorded() []url.Values {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]url.Values(nil), s.requests...)
}

func (s *puppetDBServer) fail(status int, body string) {
	s.body.Store(body)
	s.status.Store(int64(status))
}

func (s *puppetDBServer) recover() { s.status.Store(0) }

// puppetDBHandler answers /pdb/query/v4/inventory from the recorded pages of
// one server, which were captured with limit 20 and together hold the whole
// inventory in certname order. It applies the certname clauses of a query
// filter and then limit and offset, so bulk paging and on-demand host queries
// both read the same fixtures.
func puppetDBHandler(s *puppetDBServer, server string) http.Handler {
	var rows []map[string]any
	for _, offset := range []string{"0", "20", "40"} {
		data, err := os.ReadFile(filepath.Join("testdata", "puppetdb", server+"-offset"+offset+".json"))
		if err != nil {
			panic(err)
		}
		var page []map[string]any
		if err := json.Unmarshal(data, &page); err != nil {
			panic(err)
		}
		rows = append(rows, page...)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.requests = append(s.requests, r.URL.Query())
		s.mu.Unlock()

		if status := s.status.Load(); status != 0 {
			w.WriteHeader(int(status))
			_, _ = w.Write([]byte(s.body.Load().(string)))
			return
		}
		if r.URL.Path != "/pdb/query/v4/inventory" || r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		var q []any
		if err := json.Unmarshal([]byte(r.URL.Query().Get("query")), &q); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		out := []map[string]any{}
		for _, row := range rows {
			if len(q) < 3 || matchClause(q[2], row["certname"].(string)) {
				out = append(out, row)
			}
		}
		offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
		out = out[min(offset, len(out)):]
		if limit, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil {
			out = out[:min(limit, len(out))]
		}
		_ = json.NewEncoder(w).Encode(out)
	})
}

// matchClause evaluates the parts of a PuppetDB AST filter the source builds:
// and, plus = and ~ on certname. Clauses on other fields match every row.
func matchClause(clause any, certname string) bool {
	c := clause.([]any)
	switch {
	case c[0] == "and":
		for _, sub := range c[1:] {
			if !matchClause(sub, certname) {
				return false
			}
		}
		return true
	case c[1] != "certname":
		return true
	case c[0] == "=":
		return certname == c[2]
	case c[0] == "~":
		return regexp.MustCompile(c[2].(string)).MatchString(certname)
	}
	panic(fmt.Sprintf("unsupported clause %v", c))
}

func newPuppetDBServer(t *testing.T, server string) *puppetDBServer {
	t.Helper()
	s := &puppetDBServer{}
	s.Server = httptest.NewServer(puppetDBHandler(s, server))
	t.Cleanup(s.Close)
	return s
}

func newTestSource(t *testing.T, cfg *Config) (*puppetDB, *observer.ObservedLogs) {
	t.Helper()
	core, logs := observer.New(zapcore.DebugLevel)
	src, err := newPuppetDB(cfg, zap.New(core))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, src.Shutdown(context.Background())) })
	return src, logs
}

func TestPuppetDBConfigValidate(t *testing.T) {
	valid := func() *Config {
		cfg := createDefaultConfig().(*Config)
		cfg.Endpoint = "https://puppetdb:8081"
		cfg.Facts = Facts{"facts.os.family": "os"}
		return cfg
	}
	testCases := []struct {
		name   string
		mutate func(*Config)
		err    error
	}{
		{name: "valid", mutate: func(*Config) {}},
		{name: "environment and trusted paths", mutate: func(c *Config) {
			c.Facts = Facts{"environment": "env", "trusted.extensions.pp_role": "role", `facts.mountpoints."/".filesystem`: "fs"}
		}},
		{name: "valid query", mutate: func(c *Config) { c.Query = `["=", "environment", "production"]` }},
		{name: "missing endpoint", mutate: func(c *Config) { c.Endpoint = "" }, err: errMissingEndpoint},
		{name: "endpoint without scheme", mutate: func(c *Config) { c.Endpoint = "puppetdb:8081" }, err: errInvalidEndpoint},
		{name: "no facts", mutate: func(c *Config) { c.Facts = nil }, err: errMissingFacts},
		{name: "path without facts or trusted prefix", mutate: func(c *Config) { c.Facts = Facts{"os.family": "os"} }, err: errInvalidFact},
		{name: "bare facts prefix", mutate: func(c *Config) { c.Facts = Facts{"facts.": "os"} }, err: errInvalidFact},
		{name: "array index", mutate: func(c *Config) { c.Facts = Facts{"facts.processors.models[0]": "cpu"} }, err: errInvalidFact},
		{name: "certname is the key, not a fact", mutate: func(c *Config) { c.Facts = Facts{"certname": "name"} }, err: errInvalidFact},
		{name: "empty attribute", mutate: func(c *Config) { c.Facts = Facts{"facts.os.family": ""} }, err: errInvalidAttr},
		{name: "duplicate attribute", mutate: func(c *Config) {
			c.Facts = Facts{"facts.os.family": "os", "facts.os.name": "os"}
		}, err: errInvalidAttr},
		{name: "query not JSON", mutate: func(c *Config) { c.Query = `environment = "production"` }, err: errInvalidQuery},
		{name: "query JSON object", mutate: func(c *Config) { c.Query = `{"environment":"production"}` }, err: errInvalidQuery},
		{name: "negative timeout", mutate: func(c *Config) { c.Timeout = -time.Second }, err: errNegative},
		{name: "negative page_size", mutate: func(c *Config) { c.PageSize = -1 }, err: errNegative},
		{name: "negative max_nodes", mutate: func(c *Config) { c.MaxNodes = -1 }, err: errNegative},
		{name: "negative reload_interval", mutate: func(c *Config) { c.ReloadInterval = -time.Second }, err: errNegative},
		{name: "negative lookup_timeout", mutate: func(c *Config) { c.LookupTimeout = -time.Second }, err: errNegative},
		{name: "on_demand mode", mutate: func(c *Config) { c.Mode = modeOnDemand }},
		{name: "bulk mode", mutate: func(c *Config) { c.Mode = modeBulk }},
		{name: "unknown mode", mutate: func(c *Config) { c.Mode = "query" }, err: errInvalidMode},
		{name: "on_demand cache without a size", mutate: func(c *Config) {
			c.Cache = lookupsource.CacheConfig{Enabled: true}
		}, err: errInvalidCache},
		{name: "bulk with cache settings", mutate: func(c *Config) {
			c.Mode = modeBulk
			c.Cache.TTL = time.Minute
		}, err: errCacheInBulk},
		{name: "bulk with the cache disabled", mutate: func(c *Config) {
			c.Mode = modeBulk
			c.Cache.Enabled = false
		}, err: errCacheInBulk},
		{name: "bulk with storage", mutate: func(c *Config) {
			c.Mode = modeBulk
			c.Storage = "file_storage/puppetdb"
		}},
		{name: "bulk with a malformed storage ID", mutate: func(c *Config) {
			c.Mode = modeBulk
			c.Storage = "file storage"
		}, err: errInvalidStorage},
		{name: "on_demand with storage", mutate: func(c *Config) { c.Storage = "file_storage" }, err: errStorageOnDemand},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid()
			tc.mutate(cfg)
			err := cfg.Validate()
			if tc.err == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tc.err)
		})
	}
}

// TestPuppetDBLoadAcrossServers runs the same load against the pages each
// server returned. They were byte-identical when captured; this keeps that
// claim checked if a fixture is ever re-recorded.
func TestPuppetDBLoadAcrossServers(t *testing.T) {
	for _, server := range []string{"pdb8", "ovx8", "ovx9", "ovx9tls"} {
		t.Run(server, func(t *testing.T) {
			s := newPuppetDBServer(t, server)
			src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: s.URL, Facts: fixtureFacts(), PageSize: 20})

			require.NoError(t, src.load(context.Background()))

			got := mustLookup(t, src, "web01.example.com")
			require.Equal(t, map[string]any{
				"puppet.os.family": "Debian",
				"puppet.role":      "web",
				"puppet.cpus":      "20",
				"puppet.virtual":   "true",
			}, got, "null facts are omitted and numbers and bools are stringified")

			got = mustLookup(t, src, "node40.example.com")
			require.Equal(t, "RedHat", got["puppet.os.family"])

			reqs := s.recorded()
			require.Len(t, reqs, 3, "50 nodes in pages of 20 take three requests; the short last page ends paging")
			for i, q := range reqs {
				require.JSONEq(t, fixtureExtract, q.Get("query"))
				require.JSONEq(t, `[{"field":"certname"}]`, q.Get("order_by"))
				require.Equal(t, "20", q.Get("limit"))
				require.Equal(t, strconv.Itoa(i*20), q.Get("offset"))
			}
		})
	}
}

func TestPuppetDBQueryFilterIsAnded(t *testing.T) {
	s := newPuppetDBServer(t, "ovx9")
	src, _ := newTestSource(t, &Config{
		Mode: modeBulk, Endpoint: s.URL, Facts: fixtureFacts(), PageSize: 20,
		Query: `["=", "environment", "production"]`,
	})
	require.NoError(t, src.load(context.Background()))

	want := `["extract",["certname","facts.is_virtual","facts.no.such.fact","facts.os.family","facts.processors.count","trusted.extensions.pp_role"],["=","environment","production"]]`
	require.JSONEq(t, want, s.recorded()[0].Get("query"))
}

func TestPuppetDBDefaultsAndEndpointPath(t *testing.T) {
	var gotPath, gotLimit string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotLimit = r.URL.Path, r.URL.Query().Get("limit")
		_, _ = w.Write([]byte("[]"))
	}))
	t.Cleanup(srv.Close)

	src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: srv.URL + "/", Facts: fixtureFacts()})
	require.NoError(t, src.load(context.Background()))
	require.Equal(t, "/pdb/query/v4/inventory", gotPath, "a trailing slash on the endpoint must not double up")
	require.Equal(t, strconv.Itoa(defaultPageSize), gotLimit)
}

func TestPuppetDBLookupBeforeLoadAndMiss(t *testing.T) {
	s := newPuppetDBServer(t, "ovx9")
	src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: s.URL, Facts: fixtureFacts(), PageSize: 20})

	_, found, err := src.Lookup(context.Background(), "web01.example.com")
	require.ErrorIs(t, err, errNotLoaded)
	require.False(t, found)

	require.NoError(t, src.load(context.Background()))
	requireMiss(t, src, "nope.example.com")
	requireMiss(t, src, "web01", "short names only match when match_short_hostname is on")
}

func TestPuppetDBShortHostname(t *testing.T) {
	s := newPuppetDBServer(t, "ovx9")
	src, logs := newTestSource(t, &Config{Mode: modeBulk, Endpoint: s.URL, Facts: fixtureFacts(), PageSize: 20, MatchShortHostname: true})
	require.NoError(t, src.load(context.Background()))

	got := mustLookup(t, src, "db01")
	require.Equal(t, "database", got["puppet.role"])

	got = mustLookup(t, src, "db01.example.com")
	require.Equal(t, "database", got["puppet.role"])

	requireMiss(t, src, "web01", "web01.example.com and web01.other.com share a short name, so neither wins")

	entries := logs.FilterMessageSnippet("short hostname").All()
	require.Len(t, entries, 1)
	require.Equal(t, int64(1), entries[0].ContextMap()["ambiguous"])
}

func TestPuppetDBValueCoercion(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"certname":"a.example.com",
			"facts.big":12345678901234567890,
			"facts.ratio":1.50,
			"facts.os":{"family":"RedHat","release":{"major":"9"}},
			"facts.list":["x","y"],
			"facts.off":false,
			"facts.text":"plain"}]`))
	}))
	t.Cleanup(srv.Close)

	src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: srv.URL, Facts: Facts{
		"facts.big": "big", "facts.ratio": "ratio", "facts.os": "os", "facts.list": "list", "facts.off": "off", "facts.text": "text",
	}})
	require.NoError(t, src.load(context.Background()))

	got := mustLookup(t, src, "a.example.com")
	require.Equal(t, map[string]any{
		"big":   "12345678901234567890",
		"ratio": "1.50",
		"os":    `{"family":"RedHat","release":{"major":"9"}}`,
		"list":  `["x","y"]`,
		"off":   "false",
		"text":  "plain",
	}, got)
}

func TestPuppetDBFailedReloadKeepsLastGoodIndex(t *testing.T) {
	testCases := []struct {
		name    string
		status  int
		body    string
		errText string
	}{
		{name: "server error", status: http.StatusInternalServerError, body: "boom", errText: "500"},
		{name: "allowlist rejection", status: http.StatusForbidden, body: mustReadFile(t, "testdata/puppetdb/ovx9tls-403.txt"), errText: "certificate-allowlist"},
		{name: "long error body is truncated", status: http.StatusInternalServerError, body: strings.Repeat("x", 1000), errText: "...(truncated)"},
		{name: "malformed JSON", status: http.StatusOK, body: `[{"certname":`, errText: "decode"},
		{name: "row without certname", status: http.StatusOK, body: `[{"facts.os.family":"RedHat"}]`, errText: "certname"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			s := newPuppetDBServer(t, "ovx9")
			src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: s.URL, Facts: fixtureFacts(), PageSize: 20})
			require.NoError(t, src.load(context.Background()))

			s.fail(tc.status, tc.body)
			err := src.load(context.Background())
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errText)

			got := mustLookup(t, src, "web01.example.com")
			require.Equal(t, "web", got["puppet.role"])

			s.recover()
			require.NoError(t, src.load(context.Background()))
		})
	}
}

func TestPuppetDBMaxNodes(t *testing.T) {
	s := newPuppetDBServer(t, "ovx9")
	src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: s.URL, Facts: fixtureFacts(), PageSize: 20, MaxNodes: 30})

	err := src.load(context.Background())
	require.ErrorIs(t, err, errTooManyNodes)
	_, _, err = src.Lookup(context.Background(), "web01.example.com")
	require.ErrorIs(t, err, errNotLoaded, "an over-limit inventory is never published")
	require.Len(t, s.recorded(), 2, "paging stops as soon as the limit is passed")
}

func TestPuppetDBResponseSizeLimit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"certname":"a.example.com","facts.text":"` + strings.Repeat("x", 2048) + `"}]`))
	}))
	t.Cleanup(srv.Close)

	src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: srv.URL, Facts: Facts{"facts.text": "text"}})
	src.maxPageBytes = 1024
	err := src.load(context.Background())
	require.ErrorIs(t, err, errPageTooLarge)
}

func TestPuppetDBLoadHonorsContext(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })

	src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: srv.URL, Facts: fixtureFacts()})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- src.load(ctx) }()
	cancel()

	var err error
	require.Eventually(t, func() bool {
		select {
		case err = <-done:
			return true
		default:
			return false
		}
	}, 5*time.Second, 10*time.Millisecond)
	require.ErrorIs(t, err, context.Canceled)
}

func TestPuppetDBTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })

	src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: srv.URL, Facts: fixtureFacts(), Timeout: 50 * time.Millisecond})
	err := src.load(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "Client.Timeout")
}

func TestPuppetDBUnreachable(t *testing.T) {
	src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: "http://127.0.0.1:1", Facts: fixtureFacts()})
	require.Error(t, src.load(context.Background()))
}

func TestNewPuppetDBSourceBadTLS(t *testing.T) {
	_, err := newPuppetDB(&Config{
		Endpoint: "https://puppetdb:8081", Facts: fixtureFacts(),
		TLS: configtls.ClientConfig{Config: configtls.Config{CAFile: "/does/not/exist.pem"}},
	}, zap.NewNop())
	require.Error(t, err)
}

func TestNewPuppetDBSourceBadQuery(t *testing.T) {
	_, err := newPuppetDB(&Config{Mode: modeBulk, Endpoint: "http://puppetdb:8080", Facts: fixtureFacts(), Query: "not json"}, zap.NewNop())
	require.Error(t, err)
}

func TestPuppetDBMutualTLS(t *testing.T) {
	pki := newTestPKI(t)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Mirrors PuppetDB's allowlist: a verified cert whose name is not listed is a 403.
		if len(r.TLS.PeerCertificates) == 0 || r.TLS.PeerCertificates[0].Subject.CommonName != "collector" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("Permission denied: not in certificate-allowlist"))
			return
		}
		_, _ = w.Write([]byte(`[{"certname":"a.example.com","facts.os.family":"RedHat"}]`))
	}))
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{pki.serverCert},
		ClientCAs:    pki.pool,
		ClientAuth:   tls.VerifyClientCertIfGiven,
		MinVersion:   tls.VersionTLS12,
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	tlsFor := func(client string) configtls.ClientConfig {
		c := configtls.ClientConfig{Config: configtls.Config{CAFile: pki.caFile}}
		if client != "" {
			c.CertFile, c.KeyFile = pki.clientFiles(t, client)
		}
		return c
	}

	t.Run("allowlisted client cert", func(t *testing.T) {
		src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: srv.URL, TLS: tlsFor("collector"), Facts: Facts{"facts.os.family": "os"}})
		require.NoError(t, src.load(context.Background()))
		got := mustLookup(t, src, "a.example.com")
		require.Equal(t, "RedHat", got["os"])
	})
	t.Run("cert not on allowlist", func(t *testing.T) {
		src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: srv.URL, TLS: tlsFor("stranger"), Facts: Facts{"facts.os.family": "os"}})
		err := src.load(context.Background())
		require.Error(t, err)
		require.Contains(t, err.Error(), "certificate-allowlist")
	})
	t.Run("no client cert", func(t *testing.T) {
		src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: srv.URL, TLS: tlsFor(""), Facts: Facts{"facts.os.family": "os"}})
		require.Error(t, src.load(context.Background()))
	})
	t.Run("server_name_override for a certname-only server cert", func(t *testing.T) {
		c := tlsFor("collector")
		c.ServerName = "puppetdb"
		u, err := url.Parse(srv.URL)
		require.NoError(t, err)
		u.Host = "localhost:" + u.Port()
		src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: u.String(), TLS: c, Facts: Facts{"facts.os.family": "os"}})
		require.NoError(t, src.load(context.Background()))
	})
}

// mustLookup returns the facts for a key that must be found.
func mustLookup(t *testing.T, src *puppetDB, key string) map[string]any {
	t.Helper()
	got, found, err := src.Lookup(context.Background(), key)
	require.NoError(t, err)
	require.True(t, found, "no facts for %q", key)
	require.IsType(t, map[string]any{}, got)
	return got.(map[string]any)
}

// requireMiss checks that a key is not found, which is not an error.
func requireMiss(t *testing.T, src *puppetDB, key string, msgAndArgs ...any) {
	t.Helper()
	got, found, err := src.Lookup(context.Background(), key)
	require.NoError(t, err, msgAndArgs...)
	require.False(t, found, msgAndArgs...)
	require.Nil(t, got, msgAndArgs...)
}

func mustReadFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(data)
}

// testPKI is a throwaway CA with a server cert for the name "puppetdb" and
// 127.0.0.1, so connecting as "localhost" needs server_name_override, plus
// on-demand client certs.
type testPKI struct {
	caCert     *x509.Certificate
	caKey      *rsa.PrivateKey
	caFile     string
	pool       *x509.CertPool
	serverCert tls.Certificate
	dir        string
}

func newTestPKI(t *testing.T) *testPKI {
	t.Helper()
	dir := t.TempDir()
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test puppet ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)
	caFile := filepath.Join(dir, "ca.pem")
	require.NoError(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600))

	p := &testPKI{caCert: caCert, caKey: caKey, caFile: caFile, pool: x509.NewCertPool(), dir: dir}
	p.pool.AddCert(caCert)

	certPEM, keyPEM := p.issueCert(t, "puppetdb", []string{"puppetdb"}, x509.ExtKeyUsageServerAuth, true)
	p.serverCert, err = tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)
	return p
}

func (p *testPKI) issueCert(t *testing.T, cn string, dns []string, usage x509.ExtKeyUsage, withIP bool) ([]byte, []byte) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		DNSNames:     dns,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
	}
	if withIP {
		tmpl.IPAddresses = append(tmpl.IPAddresses, []byte{127, 0, 0, 1})
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &key.PublicKey, p.caKey)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
}

func (p *testPKI) clientFiles(t *testing.T, cn string) (string, string) {
	t.Helper()
	certPEM, keyPEM := p.issueCert(t, cn, nil, x509.ExtKeyUsageClientAuth, false)
	certFile := filepath.Join(p.dir, fmt.Sprintf("%s.pem", cn))
	keyFile := filepath.Join(p.dir, fmt.Sprintf("%s.key", cn))
	require.NoError(t, os.WriteFile(certFile, certPEM, 0o600))
	require.NoError(t, os.WriteFile(keyFile, keyPEM, 0o600))
	return certFile, keyFile
}

func TestPuppetDBBadEndpointURL(t *testing.T) {
	src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: "http://puppetdb:8080/\x7f", Facts: fixtureFacts()})
	require.ErrorContains(t, src.load(context.Background()), "build puppetdb request")
}

func TestPuppetDBTruncatedBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1000")
		_, _ = w.Write([]byte(`[{"certname":`))
	}))
	t.Cleanup(srv.Close)

	src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: srv.URL, Facts: fixtureFacts()})
	require.ErrorContains(t, src.load(context.Background()), "read puppetdb response")
}

// valueServer answers every inventory request with one node whose os.family is
// the current value, or with status when it is non-zero.
type valueServer struct {
	*httptest.Server
	value    atomic.Value // string
	status   atomic.Int64
	requests atomic.Int64
}

func newValueServer(t *testing.T, value string) *valueServer {
	t.Helper()
	s := &valueServer{}
	s.value.Store(value)
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		s.requests.Add(1)
		if status := s.status.Load(); status != 0 {
			w.WriteHeader(int(status))
			return
		}
		_, _ = fmt.Fprintf(w, `[{"certname":"a.example.com","facts.os.family":%q}]`, s.value.Load().(string))
	}))
	t.Cleanup(s.Close)
	return s
}

func osFamily(src *puppetDB) string {
	got, found, err := src.Lookup(context.Background(), "a.example.com")
	if err != nil || !found {
		return ""
	}
	return got.(map[string]any)["os"].(string)
}

func TestStartLoadsInBackground(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
			return
		case <-release:
		}
		_, _ = w.Write([]byte(`[{"certname":"a.example.com","facts.os.family":"RedHat"}]`))
	}))
	t.Cleanup(srv.Close)

	src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: srv.URL, Facts: Facts{"facts.os.family": "os"}})
	require.NoError(t, src.Start(context.Background(), componenttest.NewNopHost()), "Start must not wait for the inventory")

	_, _, err := src.Lookup(context.Background(), "a.example.com")
	require.ErrorIs(t, err, errNotLoaded)

	close(release)
	require.Eventually(t, func() bool { return osFamily(src) == "RedHat" }, 5*time.Second, 10*time.Millisecond)
}

func TestReloadInterval(t *testing.T) {
	testCases := []struct {
		name     string
		interval time.Duration
		advance  time.Duration
	}{
		{name: "unset uses the 30m default", interval: 0, advance: 30 * time.Minute},
		{name: "explicit interval", interval: 5 * time.Minute, advance: 5 * time.Minute},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			s := newValueServer(t, "Debian")
			src, _ := newTestSource(t, &Config{Mode: modeBulk, Endpoint: s.URL, Facts: Facts{"facts.os.family": "os"}, ReloadInterval: tc.interval})
			clock := clockwork.NewFakeClock()
			src.clock = clock
			require.NoError(t, src.Start(context.Background(), componenttest.NewNopHost()))
			require.Eventually(t, func() bool { return osFamily(src) == "Debian" }, 5*time.Second, 10*time.Millisecond)

			s.value.Store("RedHat")
			require.NoError(t, clock.BlockUntilContext(context.Background(), 1))
			clock.Advance(tc.advance - time.Nanosecond)
			require.Equal(t, int64(1), s.requests.Load(), "no reload before the interval elapses")
			clock.Advance(time.Nanosecond)
			require.Eventually(t, func() bool { return osFamily(src) == "RedHat" }, 5*time.Second, 10*time.Millisecond)
		})
	}
}

func TestFirstLoadFailureKeepsRunning(t *testing.T) {
	s := newValueServer(t, "Debian")
	s.status.Store(http.StatusServiceUnavailable)
	src, logs := newTestSource(t, &Config{Mode: modeBulk, Endpoint: s.URL, Facts: Facts{"facts.os.family": "os"}})
	clock := clockwork.NewFakeClock()
	src.clock = clock

	require.NoError(t, src.Start(context.Background(), componenttest.NewNopHost()), "an unreachable PuppetDB must not stop the collector")
	require.Eventually(t, func() bool {
		return logs.FilterMessage("failed to load puppetdb inventory").FilterLevelExact(zapcore.ErrorLevel).Len() == 1
	}, 5*time.Second, 10*time.Millisecond)
	_, _, err := src.Lookup(context.Background(), "a.example.com")
	require.ErrorIs(t, err, errNotLoaded)

	s.status.Store(0)
	require.NoError(t, clock.BlockUntilContext(context.Background(), 1))
	clock.Advance(30 * time.Minute)
	require.Eventually(t, func() bool { return osFamily(src) == "Debian" }, 5*time.Second, 10*time.Millisecond)
}

// TestShutdownCancelsInFlightLoad checks that a reload blocked on a slow
// PuppetDB does not hold up collector shutdown for the HTTP timeout.
func TestShutdownCancelsInFlightLoad(t *testing.T) {
	inFlight := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		inFlight <- struct{}{}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })

	src, err := newPuppetDB(&Config{Mode: modeBulk, Endpoint: srv.URL, Facts: fixtureFacts(), Timeout: time.Hour}, zap.NewNop())
	require.NoError(t, err)
	require.NoError(t, src.Start(context.Background(), componenttest.NewNopHost()))

	require.Eventually(t, func() bool { return len(inFlight) == 1 }, 5*time.Second, 10*time.Millisecond)

	done := make(chan error, 1)
	go func() { done <- src.Shutdown(context.Background()) }()
	require.Eventually(t, func() bool { return len(done) == 1 }, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, <-done)
}

func TestShutdownWithoutStart(t *testing.T) {
	src, err := newPuppetDB(&Config{Mode: modeBulk, Endpoint: "http://puppetdb:8080", Facts: fixtureFacts()}, zap.NewNop())
	require.NoError(t, err)
	require.NoError(t, src.Shutdown(context.Background()))
}
