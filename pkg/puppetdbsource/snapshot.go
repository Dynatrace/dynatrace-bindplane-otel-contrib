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
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.uber.org/zap"
)

// snapshotVersion is bumped whenever the stored form changes; any other
// version is ignored.
const snapshotVersion = 1

var (
	errSnapshotUnreadable = errors.New("puppetdb inventory snapshot is unreadable")
	errSnapshotStale      = errors.New("puppetdb inventory snapshot was written for a different query or facts")
)

// snapshot is the stored form of a bulk index. Query and Facts record what
// produced it, so a changed config never serves facts under old names. It is
// written with V = any (the index's values, all strings) and read back with
// V = string, which rejects anything else.
type snapshot[V any] struct {
	Version int                     `json:"version"`
	Query   string                  `json:"query"`
	Facts   Facts                   `json:"facts"`
	Nodes   map[string]map[string]V `json:"nodes"`
}

func (p *puppetDB) encodeSnapshot(nodes map[string]map[string]any) ([]byte, error) {
	return json.Marshal(snapshot[any]{Version: snapshotVersion, Query: p.query, Facts: p.facts, Nodes: nodes})
}

func (p *puppetDB) decodeSnapshot(data []byte) (map[string]map[string]any, error) {
	var snap snapshot[string]
	if err := json.Unmarshal(data, &snap); err != nil {
		return nil, fmt.Errorf("%w: %w", errSnapshotUnreadable, err)
	}
	if snap.Version != snapshotVersion {
		return nil, fmt.Errorf("%w: version %d", errSnapshotUnreadable, snap.Version)
	}
	if snap.Query != p.query || !maps.Equal(snap.Facts, p.facts) {
		return nil, errSnapshotStale
	}
	nodes := make(map[string]map[string]any, len(snap.Nodes))
	for certname, facts := range snap.Nodes {
		attrs := make(map[string]any, len(facts))
		for k, v := range facts {
			attrs[k] = v
		}
		nodes[certname] = attrs
	}
	return nodes, nil
}

// openStore gets the storage client named by the storage setting and keys the
// snapshot by endpoint, so sources reading different servers through one
// storage extension keep separate snapshots.
func (p *puppetDB) openStore(ctx context.Context, host component.Host) error {
	var id component.ID
	if err := id.UnmarshalText([]byte(p.cfg.Storage)); err != nil {
		return fmt.Errorf("%w %q: %w", errInvalidStorage, p.cfg.Storage, err)
	}
	ext, ok := host.GetExtensions()[id]
	if !ok {
		return fmt.Errorf("puppetdb storage extension %q not found", id)
	}
	storageExt, ok := ext.(storage.Extension)
	if !ok {
		return fmt.Errorf("puppetdb storage extension %q is not a storage extension", id)
	}
	store, err := acquireStore(ctx, storageExt)
	if err != nil {
		return fmt.Errorf("get puppetdb storage client: %w", err)
	}
	p.store = store
	p.snapshotKey = "inventory:" + p.endpoint
	return nil
}

// restoreSnapshot publishes the stored inventory, if there is a usable one.
func (p *puppetDB) restoreSnapshot(ctx context.Context) {
	data, err := p.store.Get(ctx, p.snapshotKey)
	if err != nil {
		p.logger.Warn("failed to read puppetdb inventory snapshot", zap.Error(err))
		return
	}
	if data == nil {
		return
	}
	nodes, err := p.decodeSnapshot(data)
	switch {
	case errors.Is(err, errSnapshotStale):
		p.logger.Info("ignoring puppetdb inventory snapshot written for a different query or facts; the first reload replaces it")
		return
	case err != nil:
		p.logger.Warn("puppetdb inventory snapshot is unreadable; ignoring it until the first reload replaces it", zap.Error(err))
		return
	}
	p.publish(nodes)
	p.logger.Info("puppetdb inventory restored from snapshot", zap.Int("nodes", len(nodes)))
}

// saveSnapshot stores a freshly loaded inventory. A failure costs only the
// head start on the next restart, so it is logged, not returned.
func (p *puppetDB) saveSnapshot(ctx context.Context, nodes map[string]map[string]any) {
	data, err := p.encodeSnapshot(nodes)
	if err == nil {
		err = p.store.Set(ctx, p.snapshotKey, data)
	}
	if err != nil {
		p.logger.Warn("failed to write puppetdb inventory snapshot", zap.Error(err))
	}
}

// stores shares one client per storage extension among the sources in this
// process. A file_storage client locks its file, so the per-signal instances
// of one lookup processor would otherwise wait on each other and fail.
var stores = struct {
	sync.Mutex
	m map[storage.Extension]*sharedStore
}{m: map[storage.Extension]*sharedStore{}}

// storeOwner is the component the shared client is opened for. Sources are
// not told their processor's ID, and the client is shared across processors
// anyway.
var storeOwner = component.MustNewID("lookup")

type sharedStore struct {
	storage.Client
	ext  storage.Extension
	refs int
}

func acquireStore(ctx context.Context, ext storage.Extension) (*sharedStore, error) {
	stores.Lock()
	defer stores.Unlock()
	if s, ok := stores.m[ext]; ok {
		s.refs++
		return s, nil
	}
	client, err := ext.GetClient(ctx, component.KindProcessor, storeOwner, sourceType)
	if err != nil {
		return nil, err
	}
	s := &sharedStore{Client: client, ext: ext, refs: 1}
	stores.m[ext] = s
	return s, nil
}

// release closes the client when its last source lets go of it.
func (s *sharedStore) release(ctx context.Context) error {
	stores.Lock()
	defer stores.Unlock()
	s.refs--
	if s.refs > 0 {
		return nil
	}
	delete(stores.m, s.ext)
	return s.Client.Close(ctx)
}
