// Copyright Dynatrace LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package sharedcomponent lets a receiver.Factory's CreateLogs and
// CreateMetrics share one underlying component instance per Config, instead
// of each call constructing its own. Without this, a component ID that
// appears in both a logs pipeline and a metrics pipeline would get two
// BirbReceiver instances trying to bind the same HTTP port, failing at
// startup with "address already in use".
//
// # Why this exists as a copy
//
// Ported (trimmed) from the collector-core `internal` package:
//
//	go.opentelemetry.io/collector/internal/sharedcomponent
//	  https://github.com/open-telemetry/opentelemetry-collector/blob/v0.159.0/internal/sharedcomponent/sharedcomponent.go
//
// The contrib project maintains an identical mirror at
// `github.com/open-telemetry/opentelemetry-collector-contrib/internal/sharedcomponent`.
// Both live under Go `internal/` directories, so third-party components
// outside those module trees (this one included) cannot import either
// directly — the compiler rejects it. Every out-of-tree receiver that
// needs signal-sharing does exactly what we do: copy the file into its
// own `internal/sharedcomponent`.
//
// The componentstatus fan-out present in the core collector's version is
// intentionally left out here — this receiver doesn't use componentstatus
// reporting today. If we ever add it, port that piece from the same
// upstream file.
//
// TODO(drift): keep in sync with the upstream file above when we bump
// go.opentelemetry.io/collector. If the upstream ever grows a bug fix or
// behavioral change we care about (Start-failure cleanup, Shutdown
// semantics, componentstatus support), mirror it here.
//
// TODO(remove): drop this package the moment collector-core exposes a
// public sharedcomponent API. Tracking upstream discussion:
//
//	https://github.com/open-telemetry/opentelemetry-collector/issues/8125
package sharedcomponent

import (
	"context"
	"sync"

	"go.opentelemetry.io/collector/component"
)

// Map keeps one Component[V] per key (typically a *Config), so repeated
// LoadOrStore calls for the same key return the same wrapped instance.
type Map[K comparable, V component.Component] struct {
	mu         sync.Mutex
	components map[K]*Component[V]
}

// NewMap returns an empty Map.
func NewMap[K comparable, V component.Component]() *Map[K, V] {
	return &Map[K, V]{components: make(map[K]*Component[V])}
}

// LoadOrStore returns the existing Component for key if one was already
// created, otherwise it calls create, wraps the result, and stores it.
func (m *Map[K, V]) LoadOrStore(key K, create func() (V, error)) (*Component[V], error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if c, ok := m.components[key]; ok {
		return c, nil
	}

	v, err := create()
	if err != nil {
		return nil, err
	}

	c := &Component[V]{
		component: v,
		removeFunc: func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			delete(m.components, key)
		},
	}
	m.components[key] = c
	return c, nil
}

// Component wraps V so that Start and Shutdown each run at most once, no
// matter how many factory calls (one per signal registered against the same
// component ID) share this instance.
type Component[V component.Component] struct {
	component V

	startOnce sync.Once
	startErr  error
	stopOnce  sync.Once
	stopErr   error

	removeFunc func()
}

// Unwrap returns the wrapped component so callers can reach its
// signal-specific registration methods (e.g. registerMetricsConsumer).
func (c *Component[V]) Unwrap() V {
	return c.component
}

// Start starts the wrapped component the first time it's called; later
// calls (from other signals sharing this instance) are no-ops that replay
// the first call's result.
//
// On failure, the component is removed from the owning Map so a
// subsequent factory call constructs a fresh instance rather than
// returning the same failed one. Mirrors the core collector's
// sharedcomponent behavior.
func (c *Component[V]) Start(ctx context.Context, host component.Host) error {
	c.startOnce.Do(func() {
		c.startErr = c.component.Start(ctx, host)
		if c.startErr != nil {
			c.removeFunc()
		}
	})
	return c.startErr
}

// Shutdown shuts down the wrapped component the first time it's called
// and removes it from the owning Map; later calls (from other signals
// sharing this instance) are no-ops that replay the first call's result
// without shutting down again.
//
// Semantically this is first-shutdown-wins: whichever signal's teardown
// runs first tears down the underlying component for everyone. The
// collector currently shuts pipelines down in a deterministic order, so
// the wrapped component sees exactly one real Shutdown call. If a
// future refactor ever needs "stay up until the last signal shuts
// down", switch this to a reference-counted variant.
func (c *Component[V]) Shutdown(ctx context.Context) error {
	c.stopOnce.Do(func() {
		c.stopErr = c.component.Shutdown(ctx)
		c.removeFunc()
	})
	return c.stopErr
}
