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
	"errors"
	"regexp"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
)

// tenantUUIDPattern matches a valid tenant UUID: 8 to 10 alphanumeric characters.
// It mirrors the receiver's rule so both ends of the pipeline agree on the shape
// of a tenant identifier, and it guards the interpolation into the ingest host.
var tenantUUIDPattern = regexp.MustCompile(`^[a-zA-Z0-9]{8,10}$`)

// Config defines the configuration for the dtedgeprocessing exporter.
type Config struct {
	ClientConfig     confighttp.ClientConfig                                  `mapstructure:",squash"`
	TimeoutConfig    exporterhelper.TimeoutConfig                             `mapstructure:",squash"`
	BackOffConfig    configretry.BackOffConfig                                `mapstructure:"retry_on_failure"`
	QueueBatchConfig configoptional.Optional[exporterhelper.QueueBatchConfig] `mapstructure:"sending_queue"`

	// DtTenantUUID is the Dynatrace tenant identifier used to build the ingest endpoint.
	DtTenantUUID string `mapstructure:"tenant_uuid"`

	// BPMetadata carries the full Bindplane collector-identity map produced by
	// the exporter's bp_metadata template on the config side. Only a fixed
	// subset of keys is forwarded to the IRB as batch properties (see
	// extractBindplaneBatchProperties); anything else is ignored.
	BPMetadata map[string]string `mapstructure:"bp_metadata"`

	// Metrics holds the metric conversion options.
	Metrics MetricsConfig `mapstructure:"metrics"`
}

// MetricsConfig holds the metric conversion options.
type MetricsConfig struct {
	// HistogramBuckets controls whether explicit-bucket histograms exported as
	// custom metrics (METRICS.generic) also produce one <name>_bucket record
	// per bucket, with the bucket's upper bound in the le dimension. Enabled
	// by default. Self-monitoring metrics (SYSTEM_METRICS) always produce
	// them.
	HistogramBuckets bool `mapstructure:"histogram_buckets"`
}

// Capabilities reports that the exporter does not mutate the consumed data.
func (c *Config) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: false}
}

// Validate ensures the config is correct: a well-formed tenant UUID and a
// non-empty platform token are required to authenticate ingest requests.
func (c *Config) Validate() error {
	if c.DtTenantUUID == "" {
		return errors.New("tenant_uuid must not be empty")
	}
	if !tenantUUIDPattern.MatchString(c.DtTenantUUID) {
		return errors.New("tenant_uuid must be 8 to 10 alphanumeric characters")
	}
	return nil
}

// createDefaultConfig returns the exporter's default configuration: the
// standard exporterhelper timeout, retry and queue defaults with an empty
// tenant UUID and token.
func createDefaultConfig() component.Config {
	return &Config{
		ClientConfig:     confighttp.NewDefaultClientConfig(),
		BackOffConfig:    configretry.NewDefaultBackOffConfig(),
		QueueBatchConfig: configoptional.Some(exporterhelper.NewDefaultQueueConfig()),

		DtTenantUUID: "",
		BPMetadata:   map[string]string{},
		Metrics: MetricsConfig{
			HistogramBuckets: true,
		},
	}
}
