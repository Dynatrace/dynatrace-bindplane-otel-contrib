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
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/storagetest"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// bulkStorageConfig is a bulk config with the fixture facts that keeps its
// inventory in the storage extension storagetest names "pdb".
func bulkStorageConfig(endpoint string) *Config {
	cfg := createDefaultConfig().(*Config)
	cfg.Mode = modeBulk
	cfg.Endpoint = endpoint
	cfg.Facts = fixtureFacts()
	cfg.PageSize = 20
	cfg.Storage = storagetest.NewStorageID("pdb").String()
	return cfg
}

// startBulk starts a bulk source on a fake clock, so the only load is the one
// Start triggers, and returns it with its logs.
func startBulk(t *testing.T, cfg *Config, host component.Host) (*puppetDB, *clockwork.FakeClock, *observer.ObservedLogs) {
	t.Helper()
	src, logs := newTestSource(t, cfg)
	clock := clockwork.NewFakeClock()
	src.clock = clock
	require.NoError(t, src.Start(context.Background(), host))
	return src, clock, logs
}

func TestSnapshotServesLookupsBeforeTheFirstReload(t *testing.T) {
	dir := t.TempDir()
	s := newPuppetDBServer(t, "ovx9")
	cfg := bulkStorageConfig(s.URL)
	cfg.MatchShortHostname = true

	first, _, _ := startBulk(t, cfg, storagetest.NewStorageHost().WithFileBackedStorageExtension("pdb", dir))
	require.Eventually(t, func() bool { return len(s.recorded()) == 3 && first.data.Load() != nil }, 5*time.Second, 10*time.Millisecond)
	want := mustLookup(t, first, "web01.example.com")
	require.NoError(t, first.Shutdown(context.Background()))

	// The restarted collector cannot reach PuppetDB, yet enriches at once.
	s.fail(http.StatusServiceUnavailable, "down")
	second, _, _ := startBulk(t, cfg, storagetest.NewStorageHost().WithFileBackedStorageExtension("pdb", dir))
	require.Equal(t, want, mustLookup(t, second, "web01.example.com"))
	require.Equal(t, "database", mustLookup(t, second, "db01")["puppet.role"], "the short index is rebuilt from the snapshot")
	requireMiss(t, second, "web01", "and stays free of ambiguous short names")
}

func TestSnapshotIsOverwrittenBySuccessfulReloads(t *testing.T) {
	s := newValueServer(t, "Debian")
	host := storagetest.NewStorageHost().WithInMemoryStorageExtension("pdb")
	cfg := bulkStorageConfig(s.URL)
	cfg.Facts = Facts{"facts.os.family": "os"}
	src, clock, _ := startBulk(t, cfg, host)
	require.Eventually(t, func() bool { return snapshotOS(t, src) == "Debian" }, 5*time.Second, 10*time.Millisecond)

	s.value.Store("RedHat")
	require.NoError(t, clock.BlockUntilContext(context.Background(), 1))
	clock.Advance(defaultReloadInterval)
	require.Eventually(t, func() bool { return snapshotOS(t, src) == "RedHat" }, 5*time.Second, 10*time.Millisecond)

	s.status.Store(http.StatusInternalServerError)
	require.NoError(t, clock.BlockUntilContext(context.Background(), 1))
	clock.Advance(defaultReloadInterval)
	require.Eventually(t, func() bool { return s.requests.Load() == 3 }, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, clock.BlockUntilContext(context.Background(), 1))
	require.Equal(t, "RedHat", snapshotOS(t, src), "a failed reload leaves the last good snapshot")
}

// snapshotOS decodes the stored snapshot and returns a.example.com's os.
func snapshotOS(t *testing.T, src *puppetDB) string {
	t.Helper()
	data, err := src.store.Get(context.Background(), src.snapshotKey)
	require.NoError(t, err)
	if data == nil {
		return ""
	}
	nodes, err := src.decodeSnapshot(data)
	require.NoError(t, err)
	os, _ := nodes["a.example.com"]["os"].(string)
	return os
}

func TestUnusableSnapshotIsIgnored(t *testing.T) {
	testCases := []struct {
		name   string
		data   string
		mutate func(*Config)
		log    string
		level  zapcore.Level
	}{
		{name: "not JSON", data: "garbage", log: "unreadable", level: zapcore.WarnLevel},
		{name: "unknown version", data: `{"version":99,"nodes":{}}`, log: "unreadable", level: zapcore.WarnLevel},
		{name: "non-string fact", data: `{"version":1,"nodes":{"a.example.com":{"os":7}}}`, log: "unreadable", level: zapcore.WarnLevel},
		{name: "written for other facts", data: "", mutate: func(c *Config) {
			c.Facts = Facts{"facts.os.name": "os"}
		}, log: "different query or facts", level: zapcore.InfoLevel},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			s := newValueServer(t, "Debian")
			s.status.Store(http.StatusServiceUnavailable)
			host := storagetest.NewStorageHost().WithInMemoryStorageExtension("pdb")
			cfg := bulkStorageConfig(s.URL)
			cfg.Facts = Facts{"facts.os.family": "os"}

			seed, _ := newTestSource(t, cfg)
			require.NoError(t, seed.openStore(context.Background(), host))
			data := []byte(tc.data)
			if tc.data == "" {
				var err error
				data, err = seed.encodeSnapshot(map[string]map[string]any{"a.example.com": {"os": "Debian"}})
				require.NoError(t, err)
			}
			require.NoError(t, seed.store.Set(context.Background(), seed.snapshotKey, data))

			if tc.mutate != nil {
				tc.mutate(cfg)
			}
			src, _, logs := startBulk(t, cfg, host)
			_, _, err := src.Lookup(context.Background(), "a.example.com")
			require.ErrorIs(t, err, errNotLoaded)
			require.Equal(t, 1, logs.FilterMessageSnippet(tc.log).FilterLevelExact(tc.level).Len())
		})
	}
}

func TestSnapshotStorageErrors(t *testing.T) {
	cfg := bulkStorageConfig("http://puppetdb:8080")

	t.Run("malformed ID skipped validation", func(t *testing.T) {
		bad := bulkStorageConfig("http://puppetdb:8080")
		bad.Storage = "file storage"
		src, _ := newTestSource(t, bad)
		require.ErrorIs(t, src.Start(context.Background(), componenttest.NewNopHost()), errInvalidStorage)
	})
	t.Run("missing extension", func(t *testing.T) {
		src, _ := newTestSource(t, cfg)
		err := src.Start(context.Background(), componenttest.NewNopHost())
		require.ErrorContains(t, err, "not found")
	})
	t.Run("not a storage extension", func(t *testing.T) {
		src, _ := newTestSource(t, cfg)
		host := storagetest.NewStorageHost().WithExtension(storagetest.NewStorageID("pdb"), storagetest.NewNonStorageExtension("pdb"))
		require.ErrorContains(t, src.Start(context.Background(), host), "not a storage extension")
	})
	t.Run("client error", func(t *testing.T) {
		src, _ := newTestSource(t, cfg)
		host := storagetest.NewStorageHost().WithExtension(storagetest.NewStorageID("pdb"), &faultyStorage{getClientErr: errors.New("disk full")})
		require.ErrorContains(t, src.Start(context.Background(), host), "disk full")
	})
	t.Run("read and write failures are logged, not fatal", func(t *testing.T) {
		s := newPuppetDBServer(t, "ovx9")
		cfg := bulkStorageConfig(s.URL)
		ext := &faultyStorage{clientErr: errors.New("io error")}
		src, _, logs := startBulk(t, cfg, storagetest.NewStorageHost().WithExtension(storagetest.NewStorageID("pdb"), ext))
		require.Eventually(t, func() bool { return src.data.Load() != nil }, 5*time.Second, 10*time.Millisecond)
		mustLookup(t, src, "web01.example.com")
		require.Eventually(t, func() bool {
			return logs.FilterMessageSnippet("snapshot").FilterLevelExact(zapcore.WarnLevel).Len() == 2
		}, 5*time.Second, 10*time.Millisecond)
	})
}

// TestSnapshotClientIsShared checks that sources using one storage extension,
// such as the per-signal instances of one lookup processor, share one client.
// Each storage client of file_storage holds a file lock, so a second client on
// the same file would wait and fail.
func TestSnapshotClientIsShared(t *testing.T) {
	s := newPuppetDBServer(t, "ovx9")
	ext := &faultyStorage{}
	host := storagetest.NewStorageHost().WithExtension(storagetest.NewStorageID("pdb"), ext)

	a, _, _ := startBulk(t, bulkStorageConfig(s.URL), host)
	b, _, _ := startBulk(t, bulkStorageConfig(s.URL), host)
	require.Equal(t, int64(1), ext.clients.Load())

	require.NoError(t, a.Shutdown(context.Background()))
	require.Zero(t, ext.closed.Load(), "the client stays open while b uses it")
	require.NoError(t, b.Shutdown(context.Background()))
	require.Equal(t, int64(1), ext.closed.Load())

	c, _, _ := startBulk(t, bulkStorageConfig(s.URL), host)
	require.Equal(t, int64(2), ext.clients.Load(), "a released client is reopened")
	require.NoError(t, c.Shutdown(context.Background()))
}

// faultyStorage is a storage extension whose client counts opens and closes
// and can fail every Get and Set.
type faultyStorage struct {
	component.StartFunc
	component.ShutdownFunc
	getClientErr error
	clientErr    error
	clients      atomic.Int64
	closed       atomic.Int64
}

func (f *faultyStorage) GetClient(context.Context, component.Kind, component.ID, string) (storage.Client, error) {
	if f.getClientErr != nil {
		return nil, f.getClientErr
	}
	f.clients.Add(1)
	return &faultyClient{Client: storage.NewNopClient(), ext: f}, nil
}

type faultyClient struct {
	storage.Client
	ext *faultyStorage
}

func (c *faultyClient) Get(ctx context.Context, key string) ([]byte, error) {
	if c.ext.clientErr != nil {
		return nil, c.ext.clientErr
	}
	return c.Client.Get(ctx, key)
}

func (c *faultyClient) Set(ctx context.Context, key string, value []byte) error {
	if c.ext.clientErr != nil {
		return c.ext.clientErr
	}
	return c.Client.Set(ctx, key, value)
}

func (c *faultyClient) Close(context.Context) error {
	c.ext.closed.Add(1)
	return nil
}
