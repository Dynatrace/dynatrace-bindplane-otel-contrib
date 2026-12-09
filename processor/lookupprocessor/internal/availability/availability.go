// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package availability tracks the outage state of a network lookup source so
// an unreachable backend costs one failed call per retry interval instead of
// one per record.
package availability // import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/availability"

import (
	"errors"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

// ErrUnavailable is returned without contacting the backend while a source is
// known to be down and its retry window has not elapsed.
var ErrUnavailable = errors.New("lookup source unavailable")

// RetryInterval is how long a source stays marked down after a failure before
// one lookup is let through to probe it.
const RetryInterval = 5 * time.Second

// Tracker logs one warning when a source stops answering and one info message
// when it answers again. While down, it lets a single probe through per
// RetryInterval. It is lock-free because Skip runs on every lookup.
type Tracker struct {
	logger  *zap.Logger
	name    string
	now     func() time.Time
	down    atomic.Bool
	retryAt atomic.Int64 // unix nanos; meaningful only while down
}

// New returns a Tracker for the source called name, initially up.
func New(logger *zap.Logger, name string) *Tracker {
	return &Tracker{logger: logger, name: name, now: time.Now}
}

// Skip reports whether a lookup should fail immediately without a network
// call. Once the retry window has elapsed exactly one caller wins the swap and
// probes the backend; concurrent callers keep skipping until it reports back.
func (a *Tracker) Skip() bool {
	if !a.down.Load() {
		return false
	}
	now := a.now().UnixNano()
	retryAt := a.retryAt.Load()
	if now < retryAt {
		return true
	}
	return !a.retryAt.CompareAndSwap(retryAt, now+int64(RetryInterval))
}

// MarkDown records a failed call. retryAt is written before down so a
// concurrent Skip that observes down also observes a fresh window.
func (a *Tracker) MarkDown(err error) {
	a.retryAt.Store(a.now().Add(RetryInterval).UnixNano())
	if !a.down.Swap(true) {
		a.logger.Warn(a.name+" lookup source unavailable; records pass through un-enriched until it recovers", zap.Error(err))
	}
}

// StartDown records an outage seen at startup without logging, since the
// caller reports it with startup-specific wording.
func (a *Tracker) StartDown() {
	a.retryAt.Store(a.now().Add(RetryInterval).UnixNano())
	a.down.Store(true)
}

// MarkUp records a successful call.
func (a *Tracker) MarkUp() {
	if a.down.Swap(false) {
		a.logger.Info(a.name + " lookup source reachable again; enrichment resumed")
	}
}
