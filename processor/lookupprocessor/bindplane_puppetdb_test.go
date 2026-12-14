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

package lookupprocessor

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/processor/processortest"
)

// TestNewFactoryRegistersPuppetDB covers the one Bindplane addition to this
// copy of the upstream processor: NewFactory registers the PuppetDB source, so
// existing Bindplane configs with a flat puppetdb block keep working.
func TestNewFactoryRegistersPuppetDB(t *testing.T) {
	factory := NewFactory()
	cfg := factory.CreateDefaultConfig()
	require.NoError(t, confmap.NewFromStringMap(map[string]any{
		"context": "resource.attributes",
		"field":   "host.name",
		"puppetdb": map[string]any{
			"endpoint": "http://puppetdb.example.com:8080",
			"facts":    map[string]any{"facts.os.family": "puppet.os.family"},
		},
	}).Unmarshal(cfg))
	require.NoError(t, cfg.(*Config).Validate())

	_, err := factory.CreateLogs(t.Context(), processortest.NewNopSettings(factory.Type()), cfg, consumertest.NewNop())
	require.NoError(t, err)
}
