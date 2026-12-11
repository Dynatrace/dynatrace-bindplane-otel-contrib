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

package sharedcomponent

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
)

// fakeComponent is a minimal component.Component that counts how many times
// Start and Shutdown actually run, so tests can prove the wrapping Component
// only forwards the first call of each.
type fakeComponent struct {
	mu sync.Mutex

	startCalls int
	startErr   error

	shutdownCalls int
	shutdownErr   error
}

func (f *fakeComponent) Start(_ context.Context, _ component.Host) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.startCalls++
	return f.startErr
}

func (f *fakeComponent) Shutdown(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.shutdownCalls++
	return f.shutdownErr
}

func (f *fakeComponent) callCounts() (start, shutdown int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.startCalls, f.shutdownCalls
}

func TestLoadOrStore_SameKeyReturnsSameInstance(t *testing.T) {
	m := NewMap[string, *fakeComponent]()

	createCalls := 0
	create := func() (*fakeComponent, error) {
		createCalls++
		return &fakeComponent{}, nil
	}

	c1, err := m.LoadOrStore("key", create)
	require.NoError(t, err)
	require.NotNil(t, c1)

	c2, err := m.LoadOrStore("key", create)
	require.NoError(t, err)

	require.Same(t, c1, c2)
	require.Equal(t, 1, createCalls, "create must not be called again for an already-stored key")
}

func TestLoadOrStore_DifferentKeysCreateDistinctInstances(t *testing.T) {
	m := NewMap[string, *fakeComponent]()

	createCalls := 0
	create := func() (*fakeComponent, error) {
		createCalls++
		return &fakeComponent{}, nil
	}

	c1, err := m.LoadOrStore("key1", create)
	require.NoError(t, err)

	c2, err := m.LoadOrStore("key2", create)
	require.NoError(t, err)

	require.NotSame(t, c1, c2)
	require.Equal(t, 2, createCalls)
}

func TestComponent_StartCalledOnce(t *testing.T) {
	m := NewMap[string, *fakeComponent]()
	fake := &fakeComponent{}

	c, err := m.LoadOrStore("key", func() (*fakeComponent, error) { return fake, nil })
	require.NoError(t, err)

	ctx := context.Background()
	host := componenttest.NewNopHost()

	err1 := c.Start(ctx, host)
	err2 := c.Start(ctx, host)
	err3 := c.Start(ctx, host)

	require.NoError(t, err1)
	require.NoError(t, err2)
	require.NoError(t, err3)

	startCalls, _ := fake.callCounts()
	require.Equal(t, 1, startCalls, "wrapped Start must run exactly once")
}

func TestComponent_StartReplaysFirstResult(t *testing.T) {
	m := NewMap[string, *fakeComponent]()
	wantErr := errors.New("boom")
	fake := &fakeComponent{startErr: wantErr}

	c, err := m.LoadOrStore("key", func() (*fakeComponent, error) { return fake, nil })
	require.NoError(t, err)

	ctx := context.Background()
	host := componenttest.NewNopHost()

	err1 := c.Start(ctx, host)
	err2 := c.Start(ctx, host)

	require.ErrorIs(t, err1, wantErr)
	require.ErrorIs(t, err2, wantErr)

	startCalls, _ := fake.callCounts()
	require.Equal(t, 1, startCalls)
}

func TestComponent_ShutdownCalledOnce(t *testing.T) {
	m := NewMap[string, *fakeComponent]()
	fake := &fakeComponent{}

	c, err := m.LoadOrStore("key", func() (*fakeComponent, error) { return fake, nil })
	require.NoError(t, err)

	ctx := context.Background()

	err1 := c.Shutdown(ctx)
	err2 := c.Shutdown(ctx)
	err3 := c.Shutdown(ctx)

	require.NoError(t, err1)
	require.NoError(t, err2)
	require.NoError(t, err3)

	_, shutdownCalls := fake.callCounts()
	require.Equal(t, 1, shutdownCalls, "wrapped Shutdown must run exactly once")
}

func TestComponent_ShutdownReplaysFirstResult(t *testing.T) {
	m := NewMap[string, *fakeComponent]()
	wantErr := errors.New("shutdown boom")
	fake := &fakeComponent{shutdownErr: wantErr}

	c, err := m.LoadOrStore("key", func() (*fakeComponent, error) { return fake, nil })
	require.NoError(t, err)

	ctx := context.Background()

	err1 := c.Shutdown(ctx)
	err2 := c.Shutdown(ctx)

	require.ErrorIs(t, err1, wantErr)
	require.ErrorIs(t, err2, wantErr)

	_, shutdownCalls := fake.callCounts()
	require.Equal(t, 1, shutdownCalls)
}

func TestShutdown_RemovesEntryFromMap(t *testing.T) {
	m := NewMap[string, *fakeComponent]()

	createCalls := 0
	create := func() (*fakeComponent, error) {
		createCalls++
		return &fakeComponent{}, nil
	}

	c1, err := m.LoadOrStore("key", create)
	require.NoError(t, err)
	require.Equal(t, 1, createCalls)

	require.NoError(t, c1.Shutdown(context.Background()))

	c2, err := m.LoadOrStore("key", create)
	require.NoError(t, err)
	require.Equal(t, 2, createCalls, "create must run again after the entry was removed by Shutdown")
	require.NotSame(t, c1, c2)
}

func TestComponent_Unwrap(t *testing.T) {
	m := NewMap[string, *fakeComponent]()
	fake := &fakeComponent{}

	c, err := m.LoadOrStore("key", func() (*fakeComponent, error) { return fake, nil })
	require.NoError(t, err)

	require.Same(t, fake, c.Unwrap())
}

func TestLoadOrStore_CreateErrorNotCached(t *testing.T) {
	m := NewMap[string, *fakeComponent]()
	wantErr := errors.New("create failed")

	createCalls := 0
	failingCreate := func() (*fakeComponent, error) {
		createCalls++
		return nil, wantErr
	}

	c, err := m.LoadOrStore("key", failingCreate)
	require.Nil(t, c)
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, 1, createCalls)

	// A subsequent call with the same key must try to create again rather
	// than returning a cached broken entry.
	fake := &fakeComponent{}
	succeedingCreate := func() (*fakeComponent, error) {
		createCalls++
		return fake, nil
	}

	c2, err2 := m.LoadOrStore("key", succeedingCreate)
	require.NoError(t, err2)
	require.NotNil(t, c2)
	require.Equal(t, 2, createCalls)
	require.Same(t, fake, c2.Unwrap())
}
