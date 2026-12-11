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

package dtedgeprocessingexporter

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/exporter/exportertest"
)

func TestNewFactory_Type(t *testing.T) {
	require.Equal(t, typ, NewFactory().Type())
}

func TestNewFactory_AllSignalsRegistered(t *testing.T) {
	factory := NewFactory()
	require.NotEqual(t, component.StabilityLevelUndefined, factory.LogsStability())
	require.NotEqual(t, component.StabilityLevelUndefined, factory.MetricsStability())
	require.NotEqual(t, component.StabilityLevelUndefined, factory.TracesStability())
}

func TestCreateDefaultConfig(t *testing.T) {
	cfg, ok := NewFactory().CreateDefaultConfig().(*Config)
	require.True(t, ok)
	require.True(t, cfg.QueueBatchConfig.HasValue())
	require.Empty(t, cfg.DtTenantUUID)
}

func TestCreateExporters(t *testing.T) {
	factory := NewFactory()
	cfg := factory.CreateDefaultConfig()
	set := exportertest.NewNopSettings(typ)

	tests := []struct {
		name   string
		create func() (component.Component, error)
	}{
		{"logs", func() (component.Component, error) {
			return factory.CreateLogs(context.Background(), set, cfg)
		}},
		{"metrics", func() (component.Component, error) {
			return factory.CreateMetrics(context.Background(), set, cfg)
		}},
		{"traces", func() (component.Component, error) {
			return factory.CreateTraces(context.Background(), set, cfg)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := tt.create()
			require.NoError(t, err)
			require.NotNil(t, c)
		})
	}
}

// badConfig is any component.Config that is not *Config.
type badConfig struct{}

func TestNewExporter_WrongConfigType(t *testing.T) {
	_, err := newExporter(badConfig{}, exportertest.NewNopSettings(typ))
	require.Error(t, err)
	require.Contains(t, err.Error(), "expected *dtedgeprocessingexporter.Config")
}
