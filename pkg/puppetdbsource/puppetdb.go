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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
	"github.com/jonboulle/clockwork"
	"go.opentelemetry.io/collector/component"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
)

var (
	errMissingEndpoint = errors.New("puppetdb endpoint is required")
	errInvalidEndpoint = errors.New("puppetdb endpoint must be an http or https URL")
	errMissingFacts    = errors.New("puppetdb facts must list at least one fact path")
	errInvalidFact     = errors.New("invalid puppetdb fact path")
	errInvalidAttr     = errors.New("invalid puppetdb attribute name")
	errInvalidQuery    = errors.New("puppetdb query must be a JSON array")
	errNegative        = errors.New("puppetdb timeout, lookup_timeout, page_size, max_nodes, and reload_interval must not be negative")
	errInvalidMode     = errors.New(`puppetdb mode must be "on_demand" or "bulk"`)
	errInvalidCache    = errors.New("invalid puppetdb cache")
	errCacheInBulk     = errors.New("puppetdb cache applies only to on_demand mode; bulk mode holds the whole inventory")
	errStorageOnDemand = errors.New("puppetdb storage applies only to bulk mode; on_demand mode keeps no inventory")
	errInvalidStorage  = errors.New("invalid puppetdb storage extension ID")
	errNotLoaded       = errors.New("puppetdb inventory not loaded")
	errTooManyNodes    = errors.New("puppetdb inventory exceeds max_nodes")
	errPageTooLarge    = errors.New("puppetdb response page exceeds the size limit")
)

const (
	defaultTimeout  = 30 * time.Second
	defaultPageSize = 1000
	defaultMaxNodes = 100_000

	// defaultReloadInterval matches the Puppet agent's default run interval.
	// A reload fetches the whole inventory, so a file source's cadence is too
	// often.
	defaultReloadInterval = 30 * time.Minute

	// maxPageBytes caps one page of the response. Fact selection keeps rows to
	// hundreds of bytes (about 120 bytes per node for four facts when measured
	// against live servers), so a full default page is well under a megabyte
	// and this only stops a runaway response.
	maxPageBytes = 64 << 20

	inventoryPath = "/pdb/query/v4/inventory"

	defaultLookupTimeout = 5 * time.Second
	defaultCacheSize     = 10_000
)

// index is one published inventory snapshot.
type index struct {
	byCertname map[string]map[string]any
	byShort    map[string]map[string]any
}

// puppetDB is a lookup source over a PuppetDB or OpenVoxDB inventory.
//
// In on_demand mode (ondemand.go) a lookup queries PuppetDB for that one host
// and caches the answer. In bulk mode each load pages through
// /pdb/query/v4/inventory with the selected facts and publishes a complete
// index through an atomic pointer, so lookups never touch the network and
// never see a partial reload. A failed load leaves the previous index in
// place.
type puppetDB struct {
	cfg      *Config
	facts    Facts
	logger   *zap.Logger
	client   *http.Client
	endpoint string
	paths    []string // sorted fact paths, the extract column order
	query    string
	filter   json.RawMessage // the user's query, when set
	interval time.Duration
	data     atomic.Pointer[index]

	// On-demand state. lookup is the cached host query; group shares one
	// query among concurrent lookups of the same key; ambiguous records the
	// short names already logged.
	onDemand      bool
	lookup        lookupsource.LookupFunc
	lookupTimeout time.Duration
	cache         *lookupsource.Cache
	avail         *availability
	group         singleflight.Group
	ambiguous     sync.Map

	// Bulk snapshot state, set by Start when storage is configured.
	store       *sharedStore
	snapshotKey string

	// ctx is canceled by Shutdown, which stops the reload loop and any query
	// in flight.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// clock and maxPageBytes are fields so a test can replace them.
	clock        clockwork.Clock
	maxPageBytes int64
}

// newPuppetDB creates the source. It does not contact the server; Start does,
// in the background.
func newPuppetDB(cfg *Config, logger *zap.Logger) (*puppetDB, error) {
	tlsCfg, err := cfg.TLS.LoadTLSConfig(context.Background())
	if err != nil {
		return nil, fmt.Errorf("load puppetdb tls config: %w", err)
	}

	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = defaultTimeout
	}
	interval := cfg.ReloadInterval
	if interval == 0 {
		interval = defaultReloadInterval
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsCfg

	// Cloned so a caller changing its config after creation cannot race lookups.
	facts := maps.Clone(cfg.Facts)
	paths := slices.Sorted(maps.Keys(facts))

	var filter json.RawMessage
	var clauses []any
	if cfg.Query != "" {
		filter = json.RawMessage(cfg.Query)
		clauses = append(clauses, filter)
	}
	query, err := buildQuery(paths, clauses...)
	if err != nil {
		return nil, err
	}

	lookupTimeout := cfg.LookupTimeout
	if lookupTimeout == 0 {
		lookupTimeout = defaultLookupTimeout
	}

	logger = logger.With(zap.String("endpoint", cfg.Endpoint))
	ctx, cancel := context.WithCancel(context.Background())
	p := &puppetDB{
		cfg:          cfg,
		facts:        facts,
		logger:       logger,
		client:       &http.Client{Timeout: timeout, Transport: transport},
		endpoint:     strings.TrimRight(cfg.Endpoint, "/") + inventoryPath,
		paths:        paths,
		query:        query,
		filter:       filter,
		interval:     interval,
		clock:        clockwork.NewRealClock(),
		maxPageBytes: maxPageBytes,

		onDemand:      cfg.Mode != modeBulk,
		lookupTimeout: lookupTimeout,
		avail:         newAvailability(logger),
		ctx:           ctx,
		cancel:        cancel,
	}
	if p.onDemand {
		p.cache = lookupsource.NewCache(cfg.Cache)
		p.lookup = lookupsource.WrapWithCache(p.cache, p.lookupHost)
		p.warnBulkSettings()
	}
	return p, nil
}

// Start, in bulk mode, loads the inventory in the background and reloads it
// on the interval. It returns without waiting for the first load, so an
// unreachable server does not stop the collector; records pass through
// un-enriched until a load works. With storage set, the last good inventory
// is restored first, so lookups are served from the start. On-demand mode has
// nothing to start.
func (p *puppetDB) Start(ctx context.Context, host component.Host) error {
	if p.onDemand {
		return nil
	}
	if p.cfg.Storage != "" {
		if err := p.openStore(ctx, host); err != nil {
			return err
		}
		p.restoreSnapshot(ctx)
	}
	p.wg.Add(1)
	go p.reloadLoop(p.ctx)
	return nil
}

func (p *puppetDB) reloadLoop(ctx context.Context) {
	defer p.wg.Done()
	ticker := p.clock.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		if err := p.load(ctx); err != nil {
			p.logger.Error("failed to load puppetdb inventory", zap.Error(err))
		}
		select {
		case <-ticker.Chan():
		case <-ctx.Done():
			return
		}
	}
}

// Shutdown cancels a load or query in flight, waits for the reload loop, and
// releases idle connections.
func (p *puppetDB) Shutdown(ctx context.Context) error {
	p.cancel()
	p.wg.Wait()
	p.client.CloseIdleConnections()
	if p.store == nil {
		return nil
	}
	store := p.store
	p.store = nil
	return store.release(ctx)
}

// Lookup returns the selected facts for a certname, or for a short hostname
// when match_short_hostname is set and the short name is unambiguous. Values
// are strings: numbers keep their JSON text and structured facts are JSON.
// The returned map is shared and must not be modified.
func (p *puppetDB) Lookup(ctx context.Context, key string) (any, bool, error) {
	if p.onDemand {
		return p.lookup(ctx, key)
	}
	idx := p.data.Load()
	if idx == nil {
		return nil, false, errNotLoaded
	}
	if attrs, ok := idx.byCertname[key]; ok {
		return attrs, true, nil
	}
	if attrs, ok := idx.byShort[key]; ok {
		return attrs, true, nil
	}
	return nil, false, nil
}

// load fetches the whole inventory and publishes a new index.
func (p *puppetDB) load(ctx context.Context) error {
	pageSize := p.cfg.PageSize
	if pageSize == 0 {
		pageSize = defaultPageSize
	}
	maxNodes := p.cfg.MaxNodes
	if maxNodes == 0 {
		maxNodes = defaultMaxNodes
	}

	// Offset paging is not a snapshot, so a node added or removed
	// mid-load can shift a row across a page boundary and be missed until the
	// next reload. Acceptable for enrichment; PuppetDB offers no cursor.
	byCertname := make(map[string]map[string]any)
	for offset := 0; ; offset += pageSize {
		rows, err := p.fetchPage(ctx, pageSize, offset)
		if err != nil {
			return err
		}
		for _, row := range rows {
			certname, attrs, err := p.convertRow(row)
			if err != nil {
				return err
			}
			byCertname[certname] = attrs
		}
		if len(byCertname) > maxNodes {
			return fmt.Errorf("%w (%d)", errTooManyNodes, maxNodes)
		}
		if len(rows) < pageSize {
			break
		}
	}

	p.publish(byCertname)
	p.logger.Debug("puppetdb inventory loaded", zap.Int("nodes", len(byCertname)))
	if p.store != nil {
		p.saveSnapshot(ctx, byCertname)
	}
	return nil
}

// publish makes an inventory the one lookups read.
func (p *puppetDB) publish(byCertname map[string]map[string]any) {
	idx := &index{byCertname: byCertname}
	if p.cfg.MatchShortHostname {
		idx.byShort = p.shortIndex(byCertname)
	}
	p.data.Store(idx)
}

// buildQuery builds the extract request: certname plus each selected path,
// restricted by the clauses given, ANDed when there is more than one.
func buildQuery(paths []string, clauses ...any) (string, error) {
	columns := append([]string{"certname"}, paths...)
	q := []any{"extract", columns}
	switch len(clauses) {
	case 0:
	case 1:
		q = append(q, clauses[0])
	default:
		q = append(q, append([]any{"and"}, clauses...))
	}
	out, err := json.Marshal(q)
	if err != nil {
		return "", fmt.Errorf("build puppetdb query: %w", err)
	}
	return string(out), nil
}

func (p *puppetDB) fetchPage(ctx context.Context, limit, offset int) ([]map[string]any, error) {
	params := url.Values{}
	params.Set("query", p.query)
	params.Set("order_by", `[{"field":"certname"}]`)
	params.Set("limit", strconv.Itoa(limit))
	params.Set("offset", strconv.Itoa(offset))
	return p.fetch(ctx, params)
}

// fetch runs one inventory query and decodes its rows.
func (p *puppetDB) fetch(ctx context.Context, params url.Values) ([]map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.endpoint+"?"+params.Encode(), nil)
	if err != nil {
		return nil, fmt.Errorf("build puppetdb request: %w", err)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("query puppetdb inventory: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, p.maxPageBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read puppetdb response: %w", err)
	}
	if int64(len(body)) > p.maxPageBytes {
		return nil, fmt.Errorf("%w (%d bytes)", errPageTooLarge, p.maxPageBytes)
	}

	switch {
	case resp.StatusCode == http.StatusForbidden:
		return nil, fmt.Errorf("puppetdb returned 403; the collector's client certificate name must be listed in the server's certificate-allowlist: %s", truncateForError(body))
	case resp.StatusCode != http.StatusOK:
		return nil, fmt.Errorf("puppetdb returned status %d: %s", resp.StatusCode, truncateForError(body))
	}

	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var rows []map[string]any
	if err := dec.Decode(&rows); err != nil {
		return nil, fmt.Errorf("decode puppetdb response: %w", err)
	}
	return rows, nil
}

// convertRow maps one extract row to its certname and attributes. A null
// value means the node lacks that fact, so the attribute is left out.
func (p *puppetDB) convertRow(row map[string]any) (string, map[string]any, error) {
	certname, ok := row["certname"].(string)
	if !ok || certname == "" {
		return "", nil, errors.New("puppetdb inventory row has no certname")
	}
	attrs := make(map[string]any, len(p.paths))
	for _, path := range p.paths {
		value, ok := row[path]
		if !ok || value == nil {
			continue
		}
		attrs[p.facts[path]] = valueString(value)
	}
	return certname, attrs, nil
}

// valueString renders a fact value as an attribute string. Numbers
// keep their exact JSON text and structured facts become compact JSON.
func valueString(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case json.Number:
		return v.String()
	case bool:
		return strconv.FormatBool(v)
	default:
		out, _ := json.Marshal(v) // maps and slices from the decoder always marshal
		return string(out)
	}
}

// shortIndex maps each first DNS label to its node. A short name shared by
// more than one certname is left out, since picking one would enrich records
// with another host's facts.
func (p *puppetDB) shortIndex(byCertname map[string]map[string]any) map[string]map[string]any {
	short := make(map[string]map[string]any, len(byCertname))
	ambiguous := make(map[string]bool)
	for certname, attrs := range byCertname {
		name, _, _ := strings.Cut(certname, ".")
		if _, dup := short[name]; dup || ambiguous[name] {
			delete(short, name)
			ambiguous[name] = true
			continue
		}
		short[name] = attrs
	}
	if len(ambiguous) > 0 {
		p.logger.Warn("short hostnames shared by more than one certname are not matched; use the full certname for these hosts",
			zap.Int("ambiguous", len(ambiguous)))
	}
	return short
}

// errorBodyMax caps how much of a response body is quoted in an error.
const errorBodyMax = 256

// truncateForError returns a length-capped snippet of a response body for an
// error string.
func truncateForError(body []byte) string {
	if len(body) <= errorBodyMax {
		return string(body)
	}
	return string(body[:errorBodyMax]) + "...(truncated)"
}
