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

// Package puppetdbsource provides a PuppetDB and OpenVoxDB lookup source for
// the OpenTelemetry lookup processor. Register it with
// lookupprocessor.NewFactoryWithOptions(lookupprocessor.WithSources(puppetdbsource.NewFactory())).
package puppetdbsource

import (
	"context"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

const sourceType = "puppetdb"

// NewFactory creates a factory for the puppetdb source.
func NewFactory() lookupsource.SourceFactory {
	return lookupsource.NewSourceFactory(sourceType, createDefaultConfig, createSource)
}

// createDefaultConfig picks on_demand mode, so a collector holds only the
// hosts it sees. The cache keeps a host's facts for the Puppet agent's 30m
// run interval, the same staleness a bulk reload has, and remembers an
// unknown host for 5m, so a host that is not in PuppetDB costs one query per
// 5m and a newly provisioned one is enriched within 5m of its first agent
// run. 10k entries is about 5MB at the measured 500 bytes per node.
func createDefaultConfig() lookupsource.SourceConfig {
	return &Config{
		Mode:           modeOnDemand,
		ReloadInterval: defaultReloadInterval,
		Cache:          defaultCacheConfig(),
	}
}

func defaultCacheConfig() lookupsource.CacheConfig {
	return lookupsource.CacheConfig{
		Enabled:     true,
		Size:        defaultCacheSize,
		TTL:         defaultReloadInterval,
		NegativeTTL: 5 * time.Minute,
	}
}

func createSource(_ context.Context, settings lookupsource.CreateSettings, cfg lookupsource.SourceConfig) (lookupsource.Source, error) {
	src, err := newPuppetDB(cfg.(*Config), settings.TelemetrySettings.Logger)
	if err != nil {
		return nil, err
	}
	return lookupsource.NewSource(src.Lookup, func() string { return sourceType }, src.Start, src.Shutdown), nil
}
