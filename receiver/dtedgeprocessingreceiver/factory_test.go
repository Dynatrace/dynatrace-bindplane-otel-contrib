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

package dtedgeprocessingreceiver_test

import (
	"context"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/dtedgeprocessingreceiver"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

func TestNewFactory_Type(t *testing.T) {
	factory := dtedgeprocessingreceiver.NewFactory()
	require.Equal(t, "dt_edge_processing", factory.Type().String())
}

func TestNewFactory_DefaultConfig(t *testing.T) {
	factory := dtedgeprocessingreceiver.NewFactory()
	cfg, ok := factory.CreateDefaultConfig().(*dtedgeprocessingreceiver.Config)
	require.True(t, ok)
	require.Equal(t, "0.0.0.0:4328", cfg.ServerConfig.NetAddr.Endpoint)
}

func TestNewFactory_CreateLogs(t *testing.T) {
	factory := dtedgeprocessingreceiver.NewFactory()
	r, err := factory.CreateLogs(
		context.Background(),
		receivertest.NewNopSettings(factory.Type()),
		factory.CreateDefaultConfig(),
		consumertest.NewNop(),
	)
	require.NoError(t, err)
	require.NotNil(t, r)
}

func TestNewFactory_StabilityLevels(t *testing.T) {
	// When
	factory := dtedgeprocessingreceiver.NewFactory()

	// Then
	require.Equal(t, component.StabilityLevelAlpha, factory.LogsStability())
	require.Equal(t, component.StabilityLevelAlpha, factory.MetricsStability())
	require.Equal(t, component.StabilityLevelDevelopment, factory.TracesStability())
}

func TestNewFactory_TracesNotYetImplemented(t *testing.T) {
	// Given
	factory := dtedgeprocessingreceiver.NewFactory()
	settings := receivertest.NewNopSettings(factory.Type())
	cfg, ok := factory.CreateDefaultConfig().(*dtedgeprocessingreceiver.Config)
	require.True(t, ok)

	// When
	traces, err := factory.CreateTraces(context.Background(), settings, cfg, nil)

	// Then
	require.Nil(t, traces)
	require.Error(t, err)
	require.Contains(t, err.Error(), "traces receiver not yet supported")
}
