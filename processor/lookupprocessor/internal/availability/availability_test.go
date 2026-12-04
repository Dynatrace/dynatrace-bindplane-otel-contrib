// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package availability

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newTracker(t *testing.T) (*Tracker, *fakeClock, *observer.ObservedLogs) {
	t.Helper()
	core, logs := observer.New(zapcore.DebugLevel)
	clock := &fakeClock{now: time.Unix(1000, 0)}
	a := New(zap.New(core), "test")
	a.now = clock.Now
	return a, clock, logs
}

func TestUpNeverSkips(t *testing.T) {
	a, _, logs := newTracker(t)
	for range 3 {
		require.False(t, a.Skip())
	}
	a.MarkUp()
	require.Empty(t, logs.All(), "no transition, no log")
}

func TestDownSkipsUntilWindowThenOneProbe(t *testing.T) {
	a, clock, logs := newTracker(t)
	boom := errors.New("boom")

	a.MarkDown(boom)
	a.MarkDown(boom)
	require.Len(t, logs.FilterLevelExact(zapcore.WarnLevel).All(), 1, "one Warn per outage")

	require.True(t, a.Skip(), "inside the window every caller skips")
	clock.Advance(RetryInterval - time.Millisecond)
	require.True(t, a.Skip())

	clock.Advance(time.Millisecond)
	require.False(t, a.Skip(), "first caller after the window probes")
	require.True(t, a.Skip(), "second caller in the same window skips")

	a.MarkDown(boom)
	require.True(t, a.Skip(), "a failed probe opens a fresh window")
	require.Len(t, logs.FilterLevelExact(zapcore.WarnLevel).All(), 1, "still one Warn")

	clock.Advance(RetryInterval)
	require.False(t, a.Skip())
	a.MarkUp()
	require.False(t, a.Skip(), "recovered source never skips")
	require.Len(t, logs.FilterMessageSnippet("reachable again").All(), 1)
}

func TestOneProbeAcrossConcurrentCallers(t *testing.T) {
	a, clock, _ := newTracker(t)
	a.MarkDown(errors.New("boom"))
	clock.Advance(RetryInterval)

	var probes int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			if !a.Skip() {
				mu.Lock()
				probes++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	require.Equal(t, 1, probes, "exactly one goroutine wins the probe")
}

func TestStartDownIsQuiet(t *testing.T) {
	a, _, logs := newTracker(t)
	a.StartDown()
	require.True(t, a.Skip())
	require.Empty(t, logs.All(), "startup wording is the caller's; StartDown itself logs nothing")
}
