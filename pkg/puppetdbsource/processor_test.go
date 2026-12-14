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

package puppetdbsource_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/processor/processortest"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/puppetdbsource"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor"
)

// Stories that the skipped shape combinations wait on. Delete a case's
// needs once a lookupprocessor release carries the story.
const (
	needsBindplaneShape = "needs the Bindplane config shape in a released upstream lookupprocessor (BP-1638)"
	needsAddAllFields   = "needs add-all-fields lookups in a released upstream lookupprocessor (BP-1635)"
)

// TestLookupProcessorShapes runs the upstream lookup processor with this
// source registered through WithSources, in every config shape, and checks
// that each one writes the same resource attributes, in both modes.
func TestLookupProcessorShapes(t *testing.T) {
	for _, mode := range []string{puppetdbsource.ModeOnDemand, puppetdbsource.ModeBulk} {
		t.Run(mode, func(t *testing.T) { testLookupProcessorShapes(t, mode) })
	}
}

func testLookupProcessorShapes(t *testing.T, mode string) {
	s := puppetdbsource.NewPuppetDBServer(t, "ovx9")
	pdb := func() map[string]any {
		return map[string]any{
			"mode":      mode,
			"endpoint":  s.URL,
			"page_size": 20,
			"facts": map[string]any{
				"facts.os.family":            "puppet.os.family",
				"trusted.extensions.pp_role": "puppet.role",
				"facts.processors.count":     "puppet.cpus",
				"facts.is_virtual":           "puppet.virtual",
				"facts.no.such.fact":         "puppet.missing",
			},
		}
	}
	typed := func(block map[string]any) map[string]any {
		block["type"] = "puppetdb"
		return block
	}
	explicit := []any{map[string]any{
		"key":     `resource.attributes["host.name"]`,
		"context": "resource",
		"attributes": []any{
			map[string]any{"source": "puppet.os.family", "destination": "puppet.os.family"},
			map[string]any{"source": "puppet.role", "destination": "puppet.role"},
			map[string]any{"source": "puppet.cpus", "destination": "puppet.cpus"},
			map[string]any{"source": "puppet.virtual", "destination": "puppet.virtual"},
			map[string]any{"source": "puppet.missing", "destination": "puppet.missing"},
		},
	}}
	addAll := []any{map[string]any{"key": `resource.attributes["host.name"]`, "context": "resource"}}

	testCases := []struct {
		name  string
		needs string
		cfg   map[string]any
	}{
		{
			name: "source with explicit lookups",
			cfg:  map[string]any{"source": typed(pdb()), "lookups": explicit},
		},
		{
			name: "source with a list of facts named by path",
			cfg: map[string]any{
				"source": typed(map[string]any{
					"mode":      mode,
					"endpoint":  s.URL,
					"page_size": 20,
					"facts":     []any{"facts.os.family", "trusted.extensions.pp_role", "facts.processors.count", "facts.is_virtual"},
				}),
				"lookups": []any{map[string]any{
					"key":     `resource.attributes["host.name"]`,
					"context": "resource",
					"attributes": []any{
						map[string]any{"source": "facts.os.family", "destination": "puppet.os.family"},
						map[string]any{"source": "trusted.extensions.pp_role", "destination": "puppet.role"},
						map[string]any{"source": "facts.processors.count", "destination": "puppet.cpus"},
						map[string]any{"source": "facts.is_virtual", "destination": "puppet.virtual"},
					},
				}},
			},
		},
		{
			name:  "source with add-all lookups",
			needs: needsAddAllFields,
			cfg:   map[string]any{"source": typed(pdb()), "lookups": addAll},
		},
		{
			name:  "source with context and field",
			needs: needsBindplaneShape,
			cfg:   map[string]any{"source": typed(pdb()), "context": "resource.attributes", "field": "host.name"},
		},
		{
			name:  "flat puppetdb with context and field",
			needs: needsBindplaneShape,
			cfg:   map[string]any{"puppetdb": pdb(), "context": "resource.attributes", "field": "host.name"},
		},
		{
			name:  "flat puppetdb with explicit lookups",
			needs: needsBindplaneShape,
			cfg:   map[string]any{"puppetdb": pdb(), "lookups": explicit},
		},
		{
			name:  "flat puppetdb with add-all lookups",
			needs: needsBindplaneShape + "; " + needsAddAllFields,
			cfg:   map[string]any{"puppetdb": pdb(), "lookups": addAll},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := runLookupProcessor(t, tc.cfg, "web01.example.com")
			require.Equal(t, map[string]any{
				"host.name":        "web01.example.com",
				"puppet.os.family": "Debian",
				"puppet.role":      "web",
				"puppet.cpus":      "20",
				"puppet.virtual":   "true",
			}, got, "facts arrive as strings exactly as the Bindplane processor wrote them, and null facts are left out")
			for _, q := range puppetdbsource.Recorded(s) {
				require.Equal(t, mode == puppetdbsource.ModeBulk, q.Has("offset"), "only bulk mode pages through the inventory")
			}
		})
	}
}

// runLookupProcessor starts the upstream lookup processor with raw config and
// returns the resource attributes of a log from hostName once the inventory
// has loaded.
func runLookupProcessor(t *testing.T, raw map[string]any, hostName string) map[string]any {
	t.Helper()
	factory := lookupprocessor.NewFactoryWithOptions(lookupprocessor.WithSources(puppetdbsource.NewFactory()))
	cfg := factory.CreateDefaultConfig()
	require.NoError(t, confmap.NewFromStringMap(raw).Unmarshal(cfg))
	require.NoError(t, cfg.(interface{ Validate() error }).Validate())

	sink := &consumertest.LogsSink{}
	proc, err := factory.CreateLogs(context.Background(), processortest.NewNopSettings(factory.Type()), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, proc.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, proc.Shutdown(context.Background())) })

	// A bulk inventory loads in the background, so send logs until one comes
	// back enriched.
	var got map[string]any
	require.Eventually(t, func() bool {
		logs := plog.NewLogs()
		rl := logs.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("host.name", hostName)
		rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hello")
		require.NoError(t, proc.ConsumeLogs(context.Background(), logs))
		out := sink.AllLogs()
		got = out[len(out)-1].ResourceLogs().At(0).Resource().Attributes().AsRaw()
		return len(got) > 1
	}, 5*time.Second, 10*time.Millisecond)
	return got
}
