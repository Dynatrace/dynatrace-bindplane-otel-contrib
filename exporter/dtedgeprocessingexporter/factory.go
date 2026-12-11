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
	"errors"
	"fmt"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/exporter/dtedgeprocessingexporter/internal/metadata"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exporterhelper/xexporterhelper"
)

// NewFactory creates a new Dynatrace exporter factory registering logs,
// metrics and traces at the stability levels declared in metadata.yaml.
func NewFactory() exporter.Factory {
	return exporter.NewFactory(
		metadata.Type,
		createDefaultConfig,
		exporter.WithMetrics(createMetricsExporter, metadata.MetricsStability),
		exporter.WithLogs(createLogsExporter, metadata.LogsStability),
		exporter.WithTraces(createTracesExporter, metadata.TracesStability),
	)
}

// newExporter type-asserts the component config and builds a DtExporter.
func newExporter(config component.Config, params exporter.Settings) (*DtExporter, error) {
	cfg, ok := config.(*Config)
	if !ok {
		return nil, errors.New("invalid configuration: expected *dtedgeprocessingexporter.Config, but got a different type")
	}
	telemetryBuilder, err := metadata.NewTelemetryBuilder(params.TelemetrySettings)
	if err != nil {
		return nil, fmt.Errorf("failed to create telemetry builder: %w", err)
	}
	return newDtExporter(cfg, params, telemetryBuilder), nil
}

// queueBatchSettings makes the sending queue persist BIRBs (see birbEncoding)
// instead of pdata protobuf.
func queueBatchSettings() xexporterhelper.QueueBatchSettings {
	return xexporterhelper.QueueBatchSettings{Encoding: birbEncoding{}}
}

// createLogsExporter builds the logs exporter, wiring the exporterhelper
// timeout, retry and queue behaviour around the convert and send callbacks.
func createLogsExporter(ctx context.Context, params exporter.Settings, config component.Config) (exporter.Logs, error) {
	params.Logger.Info("Creating new dt-edge-processing exporter for logs")

	dtExporter, err := newExporter(config, params)
	if err != nil {
		return nil, err
	}

	return xexporterhelper.NewLogsRequest(
		ctx,
		params,
		dtExporter.convertLogs,
		dtExporter.sendRequest,
		exporterhelper.WithCapabilities(dtExporter.Config.Capabilities()),
		exporterhelper.WithTimeout(dtExporter.Config.TimeoutConfig),
		exporterhelper.WithRetry(dtExporter.Config.BackOffConfig),
		xexporterhelper.WithQueueBatch(dtExporter.Config.QueueBatchConfig, queueBatchSettings()),
		exporterhelper.WithStart(dtExporter.start),
		exporterhelper.WithShutdown(dtExporter.shutdown),
	)
}

// createMetricsExporter builds the metrics exporter
func createMetricsExporter(ctx context.Context, params exporter.Settings, config component.Config) (exporter.Metrics, error) {
	params.Logger.Info("Creating new dt-edge-processing exporter for metrics")

	dtExporter, err := newExporter(config, params)
	if err != nil {
		return nil, err
	}

	return xexporterhelper.NewMetricsRequest(
		ctx,
		params,
		dtExporter.convertMetrics,
		dtExporter.sendRequest,
		exporterhelper.WithCapabilities(dtExporter.Config.Capabilities()),
		exporterhelper.WithTimeout(dtExporter.Config.TimeoutConfig),
		exporterhelper.WithRetry(dtExporter.Config.BackOffConfig),
		xexporterhelper.WithQueueBatch(dtExporter.Config.QueueBatchConfig, queueBatchSettings()),
		exporterhelper.WithStart(dtExporter.start),
		exporterhelper.WithShutdown(dtExporter.shutdown),
	)
}

// createTracesExporter builds the traces exporter
func createTracesExporter(ctx context.Context, params exporter.Settings, config component.Config) (exporter.Traces, error) {
	params.Logger.Info("Creating new dt-edge-processing exporter for traces")

	dtExporter, err := newExporter(config, params)
	if err != nil {
		return nil, err
	}

	return exporterhelper.NewTraces(
		ctx,
		params,
		config,
		dtExporter.pushTraces,
		exporterhelper.WithCapabilities(dtExporter.Config.Capabilities()),
		exporterhelper.WithTimeout(dtExporter.Config.TimeoutConfig),
		exporterhelper.WithRetry(dtExporter.Config.BackOffConfig),
		exporterhelper.WithQueue(dtExporter.Config.QueueBatchConfig),
		exporterhelper.WithStart(dtExporter.start),
		exporterhelper.WithShutdown(dtExporter.shutdown),
	)
}
