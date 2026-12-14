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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configtls"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

func TestFactory(t *testing.T) {
	f := NewFactory()
	require.Equal(t, "puppetdb", f.Type())
	require.Equal(t, &Config{
		Mode:           modeOnDemand,
		ReloadInterval: 30 * time.Minute,
		Cache:          lookupsource.CacheConfig{Enabled: true, Size: defaultCacheSize, TTL: 30 * time.Minute, NegativeTTL: 5 * time.Minute},
	}, f.CreateDefaultConfig(),
		"a bulk reload fetches the whole inventory, so it defaults to the Puppet agent's 30m run interval")

	src, err := f.CreateSource(context.Background(), settings(), &Config{Endpoint: "http://puppetdb:8080", Facts: fixtureFacts()})
	require.NoError(t, err)
	require.Equal(t, "puppetdb", src.Type())
}

func TestCreateSourceBadTLS(t *testing.T) {
	_, err := NewFactory().CreateSource(context.Background(), settings(), &Config{
		Endpoint: "https://puppetdb:8081", Facts: fixtureFacts(),
		TLS: configtls.ClientConfig{Config: configtls.Config{CAFile: "/does/not/exist.pem"}},
	})
	require.ErrorContains(t, err, "load puppetdb tls config")
}

func settings() lookupsource.CreateSettings {
	return lookupsource.CreateSettings{TelemetrySettings: componenttest.NewNopTelemetrySettings()}
}
