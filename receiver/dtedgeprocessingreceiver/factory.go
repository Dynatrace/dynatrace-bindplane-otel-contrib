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

package dtedgeprocessingreceiver

import (
	"context"
	"errors"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receiverhelper"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/dtedgeprocessingreceiver/internal/metadata"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/dtedgeprocessingreceiver/internal/sharedcomponent"
)

// typeStr is the component type string for the dt_edge_processing receiver.
var typeStr = component.MustNewType("dt_edge_processing")

// receivers shares one BirbReceiver per Config across signals: a component ID
// referenced from both a logs pipeline and a metrics pipeline must not bind
// the receiver's HTTP port twice.
var receivers = sharedcomponent.NewMap[*Config, *BirbReceiver]()

// NewFactory creates a new dt_edge_processing receiver factory. It registers
// logs and metrics pipelines against one shared BirbReceiver instance per
// Config; traces are not yet supported. (This is separate from the
// receiver's own internal telemetry, which is always reported.)
func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		typeStr,
		createDefaultConfig,
		receiver.WithLogs(createLogs, metadata.LogsStability),
		receiver.WithMetrics(createMetrics, metadata.MetricsStability),
		receiver.WithTraces(createTraces, component.StabilityLevelDevelopment),
	)
}

// createDefaultConfig returns the receiver's default configuration: an HTTP
// server bound to 0.0.0.0:4328 with the confighttp defaults.
func createDefaultConfig() component.Config {
	serverCfg := confighttp.NewDefaultServerConfig()
	serverCfg.NetAddr.Endpoint = "0.0.0.0:4328"
	return &Config{
		ServerConfig:  serverCfg,
		MaxMergeBytes: 8 << 20,
	}
}

// newBirbReceiver builds the shared receiver instance: its telemetry builder
// and ObsReport are constructed once, regardless of how many signals
// (logs, metrics) end up registering a consumer against it.
func newBirbReceiver(settings receiver.Settings, cfg *Config) (*BirbReceiver, error) {
	tb, err := metadata.NewTelemetryBuilder(settings.TelemetrySettings)
	if err != nil {
		return nil, err
	}

	obsReport, err := receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
		ReceiverID:             settings.ID,
		Transport:              "http",
		ReceiverCreateSettings: settings,
	})
	if err != nil {
		return nil, err
	}

	return &BirbReceiver{
		cfg:              cfg,
		settings:         settings.TelemetrySettings,
		telemetryBuilder: tb,
		obsReport:        obsReport,
	}, nil
}

// createLogs builds (or reuses) the shared BirbReceiver for cfg and
// registers next as its logs consumer.
func createLogs(_ context.Context, settings receiver.Settings, cfg component.Config, next consumer.Logs) (receiver.Logs, error) {
	oCfg := cfg.(*Config)
	r, err := receivers.LoadOrStore(oCfg, func() (*BirbReceiver, error) {
		return newBirbReceiver(settings, oCfg)
	})
	if err != nil {
		return nil, err
	}
	r.Unwrap().registerLogsConsumer(next)
	return r, nil
}

// createMetrics builds (or reuses) the shared BirbReceiver for cfg and
// registers next as its metrics consumer.
func createMetrics(_ context.Context, settings receiver.Settings, cfg component.Config, next consumer.Metrics) (receiver.Metrics, error) {
	oCfg := cfg.(*Config)
	r, err := receivers.LoadOrStore(oCfg, func() (*BirbReceiver, error) {
		return newBirbReceiver(settings, oCfg)
	})
	if err != nil {
		return nil, err
	}
	r.Unwrap().registerMetricsConsumer(next)
	return r, nil
}

func createTraces(_ context.Context, settings receiver.Settings, _ component.Config, _ consumer.Traces) (receiver.Traces, error) {
	settings.Logger.Info("Creating new dt-edge-processing receiver for traces")
	return nil, errors.New("traces receiver not yet supported")
}
