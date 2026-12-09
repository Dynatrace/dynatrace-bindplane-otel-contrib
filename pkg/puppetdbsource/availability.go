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
	"errors"
	"sync/atomic"
	"time"

	"github.com/jonboulle/clockwork"
	"go.uber.org/zap"
)

// errSourceUnavailable is returned without contacting PuppetDB while it is
// known to be down, so records pass through un-enriched instead of each
// waiting out lookup_timeout.
var errSourceUnavailable = errors.New("puppetdb lookup source unavailable")

// sourceRetryInterval is how long a down PuppetDB is skipped before one
// lookup probes it again.
const sourceRetryInterval = 5 * time.Second

// availability is the Bindplane lookup processor's outage circuit for its
// redis and api sources: after a failure, lookups skip the network until the
// retry window passes, then exactly one caller probes.
type availability struct {
	logger  *zap.Logger
	clock   clockwork.Clock
	down    atomic.Bool
	retryAt atomic.Int64 // unix nanos; meaningful only while down
}

func newAvailability(logger *zap.Logger) *availability {
	return &availability{logger: logger, clock: clockwork.NewRealClock()}
}

// skip reports whether a lookup should return errSourceUnavailable. While
// down, the first caller after the window wins the CAS and probes; the rest
// keep skipping.
func (a *availability) skip() bool {
	if !a.down.Load() {
		return false
	}
	now := a.clock.Now().UnixNano()
	retryAt := a.retryAt.Load()
	if now < retryAt {
		return true
	}
	return !a.retryAt.CompareAndSwap(retryAt, now+int64(sourceRetryInterval))
}

// markDown opens a retry window, logging once per outage.
func (a *availability) markDown(err error) {
	a.retryAt.Store(a.clock.Now().Add(sourceRetryInterval).UnixNano())
	if !a.down.Swap(true) {
		a.logger.Warn("puppetdb lookup source unavailable; records pass through un-enriched until it recovers", zap.Error(err))
	}
}

// markUp closes the outage, logging the recovery once.
func (a *availability) markUp() {
	if a.down.Swap(false) {
		a.logger.Info("puppetdb lookup source reachable again; enrichment resumed")
	}
}
