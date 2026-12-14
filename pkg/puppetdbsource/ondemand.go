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
	"net/url"
	"regexp"
	"strings"

	"go.uber.org/zap"
)

// lookupHost answers a cache miss in on_demand mode. Concurrent lookups of one
// key share a single query, which runs under the source's own context and
// lookup_timeout, so a caller that gives up does not cancel it for the others.
func (p *puppetDB) lookupHost(ctx context.Context, key string) (any, bool, error) {
	if key == "" {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	ch := p.group.DoChan(key, func() (any, error) { return p.queryHost(key) })
	select {
	case res := <-ch:
		attrs, _ := res.Val.(map[string]any)
		if res.Err != nil || attrs == nil {
			return nil, false, res.Err
		}
		return attrs, true, nil
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
}

// queryHost asks PuppetDB for one host. The key is matched as a certname, or,
// with match_short_hostname and no dot in the key, as the first label of
// exactly one certname. Both match what a bulk index would return for the key.
func (p *puppetDB) queryHost(key string) (map[string]any, error) {
	if p.avail.skip() {
		return nil, errSourceUnavailable
	}
	ctx, cancel := context.WithTimeout(p.ctx, p.lookupTimeout)
	defer cancel()

	short := p.cfg.MatchShortHostname && !strings.Contains(key, ".")
	clause := []any{"=", "certname", key}
	if short {
		// The certname itself sorts before any longer certname it prefixes,
		// so with order_by certname two rows are enough to tell an exact
		// match, a unique short name, and an ambiguous one apart.
		clause = []any{"~", "certname", "^" + regexp.QuoteMeta(key) + `(\.|$)`}
	}
	rows, err := p.fetchHost(ctx, clause, short)
	if err != nil {
		if p.ctx.Err() == nil {
			p.avail.markDown(err)
		}
		return nil, err
	}
	p.avail.markUp()

	var match map[string]any
	switch {
	case len(rows) == 0:
		return nil, nil
	case len(rows) == 1 || rows[0]["certname"] == key:
		match = rows[0]
	default:
		if _, logged := p.ambiguous.LoadOrStore(key, struct{}{}); !logged {
			p.logger.Warn("short hostname shared by more than one certname is not matched; use the full certname for this host",
				zap.String("name", key))
		}
		return nil, nil
	}
	_, attrs, err := p.convertRow(match)
	return attrs, err
}

func (p *puppetDB) fetchHost(ctx context.Context, clause []any, short bool) ([]map[string]any, error) {
	clauses := []any{clause}
	if p.filter != nil {
		clauses = append(clauses, p.filter)
	}
	query, err := buildQuery(p.paths, clauses...)
	if err != nil {
		return nil, err
	}
	params := url.Values{}
	params.Set("query", query)
	if short {
		params.Set("order_by", `[{"field":"certname"}]`)
		params.Set("limit", "2")
	}
	return p.fetch(ctx, params)
}

// warnBulkSettings logs, once at creation, the bulk-only settings an
// on_demand config changed from their defaults. They are ignored rather than
// rejected so a config written for bulk mode keeps starting; cache.ttl is
// what bounds staleness on demand.
func (p *puppetDB) warnBulkSettings() {
	var set []string
	if p.cfg.ReloadInterval != 0 && p.cfg.ReloadInterval != defaultReloadInterval {
		set = append(set, "reload_interval")
	}
	if p.cfg.PageSize != 0 {
		set = append(set, "page_size")
	}
	if p.cfg.MaxNodes != 0 {
		set = append(set, "max_nodes")
	}
	if len(set) > 0 {
		p.logger.Warn("puppetdb settings that apply only in bulk mode are ignored in on_demand mode; set mode: bulk to use them, or cache.ttl to control how long facts are kept",
			zap.Strings("settings", set))
	}
}
