# dynatrace-bindplane-otel-contrib

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

Contrib components (receivers, processors, exporters, extensions) for the [Dynatrace Bindplane Distribution of OpenTelemetry Collector (DBDOT Collector)](https://github.com/Dynatrace/dynatrace-bindplane-otel-collector).

## Directory Structure

```
receiver/           Custom receivers
processor/          Custom processors
exporter/           Custom exporters
extension/          Custom extensions
internal/           Shared internal packages
  aws/              AWS utilities (S3/SQS client, backoff, event types)
  azureblob/        Azure Blob Storage client interfaces
  blobconsume/      Checkpoint mechanism for blob-consuming receivers
  dtedgeprocessinge2e/ End-to-end tests and BIRB generator for the dt_edge_processing components
  exporterutils/    Utility functions for exporters
  measurements/     Throughput measurement management
  storageclient/    Data storage interfaces and implementations
  testutils/        Test utilities and helpers
  tools/            Build tools and development dependencies
pkg/                Public utility packages
  counter/          Telemetry counting grouped by resource and attributes
  dt-protocols/     Dynatrace ingest wire formats: BIRB transport, NobeX encoding, environment IDs
  expr/             Expression evaluation against OTEL data structures
  osinfo/           OS information retrieval
  snapshot/         Snapshot collection and filtering
  version/          Collector version data set at compile time
```

## Components

### Receivers

| Component | Description |
|---|---|
| [awss3eventreceiver](receiver/awss3eventreceiver) | Consumes S3 event notifications for object creation events and emits the S3 object as the body of a log record |
| [awss3rehydrationreceiver](receiver/awss3rehydrationreceiver) | Rehydrates OTLP data from AWS S3 that was stored using the AWS S3 exporter |
| [azureblobpollingreceiver](receiver/azureblobpollingreceiver) | Continuously polls Azure Blob Storage at configurable intervals for new data |
| [azureblobrehydrationreceiver](receiver/azureblobrehydrationreceiver) | Rehydrates OTLP data from Azure Blob Storage that was stored using the Azure Blob exporter |
| [bindplaneauditlogs](receiver/bindplaneauditlogs) | Collects audit logs from a Bindplane instance via API |
| [dtedgeprocessingreceiver](receiver/dtedgeprocessingreceiver) | Receives BIRB bulks from Dynatrace edge processing and converts them to logs and metrics *(alpha)* |
| [gcspubsubeventreceiver](receiver/gcspubsubeventreceiver) | Consumes GCS event notifications via Google Cloud Pub/Sub and emits object contents as log records |
| [googlecloudstoragerehydrationreceiver](receiver/googlecloudstoragerehydrationreceiver) | Rehydrates OTLP data from Google Cloud Storage that was stored using the GCS exporter |
| [httpreceiver](receiver/httpreceiver) | Collects logs from services via HTTP |
| [m365receiver](receiver/m365receiver) | Receives metrics and logs from Microsoft 365 via the Microsoft Graph and Management APIs |
| [networkcheckreceiver](receiver/networkcheckreceiver) | Runs the upstream HTTP, ICMP, DNS and TCP check receivers under one configuration and adds traceroute, scheduled or triggered by failing pings |
| [oktareceiver](receiver/oktareceiver) | Collects logs from an Okta domain |
| [pcapreceiver](receiver/pcapreceiver) | Captures network packets and emits them as OpenTelemetry logs |
| [pluginreceiver](receiver/pluginreceiver) | Runs templated OpenTelemetry pipelines stored within a plugin |
| [restapireceiver](receiver/restapireceiver) | Pulls data from any REST API endpoint, supporting logs and metrics with configurable auth and pagination |
| [routereceiver](receiver/routereceiver) | Receives telemetry routed from other pipelines (logs, metrics, traces) |
| [sapnetweaverreceiver](receiver/sapnetweaverreceiver) | Collects metrics from SAP NetWeaver via the SAPControl Web Service Interface |
| [splunksearchapireceiver](receiver/splunksearchapireceiver) | Collects Splunk events using the Splunk Search API for historical data migration |
| [telemetrygeneratorreceiver](receiver/telemetrygeneratorreceiver) | Generates synthetic telemetry for testing and configuration purposes |
| [windowseventtracereceiver](receiver/windowseventtracereceiver) | Collects Event Tracing for Windows (ETW) events *(experimental)* |

### Processors

| Component | Description |
|---|---|
| [datapointcountprocessor](processor/datapointcountprocessor) | Converts the number of datapoints received during an interval into a metric |
| [logcountprocessor](processor/logcountprocessor) | Converts the number of logs received during an interval into a metric |
| [lookupprocessor](processor/lookupprocessor) | Looks up values from a CSV file, Redis, or HTTP API and adds matching record values to telemetry context, with optional TTL caching |
| [maskprocessor](processor/maskprocessor) | Detects and masks sensitive data using configurable regex rules |
| [metricextractprocessor](processor/metricextractprocessor) | Extracts metrics from logs |
| [metricstatsprocessor](processor/metricstatsprocessor) | Calculates statistics from metrics over a configurable interval for sampling or volume reduction |
| [ocsfstandardizationprocessor](processor/ocsfstandardizationprocessor) | Creates JSON OCSF-compliant log bodies from OTEL logs *(alpha)* |
| [randomfailureprocessor](processor/randomfailureprocessor) | Tests error resiliency by randomly returning errors with configurable probability |
| [removeemptyvaluesprocessor](processor/removeemptyvaluesprocessor) | Removes empty values from telemetry attributes, resource attributes, and log record bodies |
| [resourceattributetransposerprocessor](processor/resourceattributetransposerprocessor) | Copies resource-level attributes to all individual logs or metric data points |
| [samplingprocessor](processor/samplingprocessor) | Samples incoming OTLP objects and drops those based on a configured drop ratio |
| [snapshotprocessor](processor/snapshotprocessor) | Stores telemetry temporarily in an internal buffer for snapshot functionality |
| [spancountprocessor](processor/spancountprocessor) | Converts the number of spans received during an interval into a metric |
| [throughputmeasurementprocessor](processor/throughputmeasurementprocessor) | Samples OTLP payloads and measures protobuf size and OTLP object counts |
| [topologyprocessor](processor/topologyprocessor) | Utilizes request headers to provide extended topology functionality in Bindplane |

### Exporters

| Component | Description |
|---|---|
| [awssecuritylakeexporter](exporter/awssecuritylakeexporter) | Exports OCSF-formatted logs as Parquet files to AWS Security Lake via S3 *(alpha)* |
| [azureblobexporter](exporter/azureblobexporter) | Exports metrics, traces, and logs to Azure Blob Storage in OTLP JSON format |
| [azureloganalyticsexporter](exporter/azureloganalyticsexporter) | Exports logs to Azure Log Analytics via the Log Analytics Ingestion API |
| [chronicleexporter](exporter/chronicleexporter) | Sends logs to Chronicle using the v2 ingestion API |
| [chronicleforwarderexporter](exporter/chronicleforwarderexporter) | Forwards logs to a Chronicle Forwarder endpoint using Syslog or file-based methods |
| [dtedgeprocessingexporter](exporter/dtedgeprocessingexporter) | Exports logs and metrics to Dynatrace as BIRB bulks for edge processing *(alpha)* |
| [exabeamexporter](exporter/exabeamexporter) | Exports logs to an Exabeam Cloud Collector's GCS bucket in the file format Exabeam ingests *(alpha)* |
| [googlecloudexporter](exporter/googlecloudexporter) | Sends metrics, traces, and logs to Google Cloud Monitoring |
| [googlecloudstorageexporter](exporter/googlecloudstorageexporter) | Exports logs, metrics, and traces to Google Cloud Storage in OTLP JSON format |
| [googlemanagedprometheusexporter](exporter/googlemanagedprometheusexporter) | Sends metrics to Google Cloud Managed Service for Prometheus |
| [qradar](exporter/qradar) | Forwards logs to a QRadar instance using its Syslog endpoint |
| [snowflakeexporter](exporter/snowflakeexporter) | Sends logs, metrics, and traces to Snowflake cloud data warehouse |
| [webhookexporter](exporter/webhookexporter) | Sends telemetry data to a webhook endpoint |

### Extensions

| Component | Description |
|---|---|
| [awss3eventextension](extension/awss3eventextension) | Downloads newly created S3 objects to a specified directory by reading from an SQS queue |
| [badgerextension](extension/badgerextension) | Provides persistent storage using BadgerDB |
| [bindplaneextension](extension/bindplaneextension) | Deprecated. Stores Bindplane-specific information for custom collector distributions |
| [opampgateway](extension/opampgateway) | Relays OpAMP messages between downstream agents and an upstream OpAMP server *(alpha)* |
| [pebbleextension](extension/pebbleextension) | Provides persistent storage using Pebble |

## Development

### Prerequisites

- Go (version specified in `internal/tools/go.mod`)

### Setup

```bash
# Install development tools
make install-tools

# Generate a go.work file for IDE support
./scripts/generate-gowork.sh
```

### Common Commands

```bash
# Run all tests
make test

# Run all CI checks (format, license, lint, gosec, test)
make ci-checks

# Build a collector with every contrib component (what CI builds)
make build-collector

# Build a DBDOT replica with your local contrib changes
# (see "Building the Collector Locally" below)
make build-dbdot

# Lint
make lint

# Format code
make fmt

# Tidy all modules
make tidy
```

### Building the Collector Locally

Both builds are [ocb](https://opentelemetry.io/docs/collector/custom-collector/)-driven and build every contrib module from your working tree; no collector checkout is needed.

- **Basic collector** (`make build-collector`, plus `build-linux`, `build-darwin`, `build-windows` and per-arch targets): every contrib component and nothing else. `scripts/gen-basic-manifest.sh` generates its manifest from each component's `metadata.yaml`, so new components are included automatically. This is what the CI build check builds. Binaries land in `build/collector_<os>_<arch>`.
- **DBDOT replica** (`make build-dbdot`): [`internal/dbdot/manifest.yaml`](internal/dbdot/manifest.yaml) is a copy of the collector repo's manifest, built with DBDOT's entry point and linker flags, so you can test component changes in a real DBDOT build against Bindplane. It isn't built in CI and needs access to private Dynatrace modules. The binary lands in `build/dbdot_<os>_<arch>`. See [`internal/dbdot/README.md`](internal/dbdot/README.md).

## License

Apache License 2.0 — see [LICENSE](LICENSE).
