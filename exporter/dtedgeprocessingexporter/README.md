# Dynatrace Exporter

**Stability:** alpha | **Signal support:** logs ✓, metrics ✓, traces ✗ (not yet implemented)

Forwards OpenTelemetry logs and metrics to a Dynatrace tenant using the BIRB (Bulk of Ingest Record Batches) wire format
over HTTP. The traces pipeline is registered but returns a permanent error until its IRB conversion is implemented.

## Getting Started

```yaml
exporters:
  dynatrace:
    tenant_uuid: abc12345
```

## Configuration

| Field         | Required | Default                                            | Description                                                                                             |
|---------------|----------|----------------------------------------------------|---------------------------------------------------------------------------------------------------------|
| `tenant_uuid` | **yes**  | —                                                  | 8–10 alphanumeric characters identifying the Dynatrace tenant.                                          |
| `endpoint`    | no       | `https://<tenant_uuid>.live.dynatrace.com/v3/birb` | Full URL of the BIRB bulk ingest endpoint. Set this to override the default derived from `tenant_uuid`. |
| `metrics.histogram_buckets` | no | `true` | Write a `<name>_bucket` record per bucket for histograms exported as custom metrics (see [Histogram buckets](#histogram-buckets)). Self-monitoring metrics always get them. |

### Resource attributes

The BIRB format has no resource level, so the exporter copies each resource's attributes (`service.name`,
`service.instance.id`, ...) into every record converted from that resource: as an attribute for logs, a dimension for
metrics. Values keep their type (string, bool, int, double, array, map, bytes) for logs and metrics alike. Without
that the identity of the source would be lost. For
metrics scraped by the Prometheus receiver, for example, it carries the job and instance, so two collector replicas stay
distinguishable.

- A record's own attribute wins over a resource attribute with the same key.
- Reserved keys are never copied: the first-class record fields (`timestamp`, `content`, `loglevel`, `status`,
  `trace_id`, `span_id`, `metric.key`, `value`, ...) and everything in the `dt.system.*` and `dt.temp.*` namespaces. The
  receiver puts any resource attribute it adds under `dt.system.`, so what it adds is never exported as a dimension.

### Dropped metrics

The exporter drops these metrics instead of sending them:

- Summary metrics.
- Histograms and exponential histograms that are not delta.
- Monotonic sums that are not delta, and sums with no aggregation temporality.

Histograms and monotonic sums must be delta, or they are dropped. Convert cumulative metrics with the
[`cumulativetodelta`](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/processor/cumulativetodeltaprocessor)
processor before they reach the exporter.

### Histogram buckets

Every delta histogram with explicit buckets is sent as one record with its count, sum, min and max, plus one
`<name>_bucket` record per bucket:

- The `le` dimension holds the bucket's upper bound as a string (`"0.5"`, `"10"`, `"1.0E-4"`), and `"+Inf"` for the
  last bucket. It replaces an attribute named `le`.
- The value is the number of observations up to and including that bound (cumulative, as in Prometheus), so the
  `"+Inf"` bucket equals the total count.
- All other dimensions are the same as on the histogram's own record.

A data point whose buckets are invalid (bounds that are not finite or not strictly increasing, a bucket count that doesn't match the
bounds, or more than 1024 buckets) is dropped entirely. Exponential histograms get no bucket records.

Set `metrics.histogram_buckets: false` to stop writing bucket records for custom metrics:

```yaml
exporters:
  dynatrace:
    tenant_uuid: abc12345
    metrics:
      histogram_buckets: false
```

### HTTP headers

The exporter automatically sets the following headers on every request:

| Header                      | Value                                             |
|-----------------------------|---------------------------------------------------|
| `Dt-Tenant`                 | The configured `tenant_uuid`.                     |
| `NobeX-Byte-Format-Version` | The NobeX protocol version in use (e.g. `1.0.0`). |
| `Content-Type`              | `application/nobex+bulk+irb`                      |

### exporterhelper settings

The standard `exporterhelper` knobs are available at the top level:

- `timeout` — per-request deadline (default from exporterhelper).
- `retry_on_failure` — exponential back-off on 5xx / network errors
  (see [configretry](https://github.com/open-telemetry/opentelemetry-collector/blob/main/config/configretry/README.md)).
- `sending_queue` — in-memory or persistent queue ahead of the HTTP client
  (see [exporterhelper](https://github.com/open-telemetry/opentelemetry-collector/blob/main/exporter/exporterhelper/README.md)).
  For logs and metrics the queue holds the already-converted, zstd-compressed IRBs, not pdata (a persistent queue writes
  them to disk as BIRBs): the conversion runs on the caller's goroutine (the receiver's request goroutine) before the
  queue, and `sizer: bytes` counts compressed bytes.

### Response handling

| HTTP status    | Behaviour                                                                |
|----------------|--------------------------------------------------------------------------|
| `202 Accepted` | Success.                                                                 |
| Other `2xx`    | Treated as success with a warning log.                                   |
| `4xx`          | Permanent consumer error — the batch is dropped, not retried.            |
| `5xx`          | Throttle-retry using the configured `retry_on_failure.initial_interval`. |

## Full example

```yaml
exporters:
  dynatrace:
    tenant_uuid: abc12345
    # endpoint: https://abc12345.live.dynatrace.com/v3/birb  # optional override
    timeout: 30s
    retry_on_failure:
      enabled: true
      initial_interval: 5s
      max_interval: 30s
      max_elapsed_time: 300s
    sending_queue:
      enabled: true
      num_consumers: 4
      queue_size: 1000

service:
  pipelines:
    logs:
      exporters: [ dynatrace ]
    metrics:
      exporters: [ dynatrace ]
```

## Authentication with OAuth2

The exporter's HTTP client supports the
[
`oauth2clientauthextension`](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/extension/oauth2clientauthextension)
for bearer-token authentication against the Dynatrace ingest endpoint.

Wire the extension to the exporter via the `auth.authenticator` field, which is
part of the embedded `confighttp.ClientConfig`. The extension fetches and
refreshes the token automatically; the exporter does not need to manage
credentials directly.

```yaml
extensions:
  oauth2client:
    # Dynatrace SSO token endpoint.
    token_url: https://sso.dynatrace.com/sso/oauth2/token
    client_id: ${env:DT_CLIENT_ID}
    client_secret: ${env:DT_CLIENT_SECRET}
    scopes:
      - storage:logs:write
      - storage:metrics:write
      - storage:spans:write
    # Refresh the token 30 s before it expires.
    expiry_buffer: 30s

exporters:
  dynatrace:
    tenant_uuid: ${env:DT_TENANT_UUID}
    auth:
      authenticator: oauth2client
    retry_on_failure:
      enabled: true
    sending_queue:
      enabled: true

service:
  extensions: [ oauth2client ]
  pipelines:
    logs:
      exporters: [ dynatrace ]
    metrics:
      exporters: [ dynatrace ]
```

> **Note:** `oauth2clientauthextension` is part of the
> [opentelemetry-collector-contrib](https://github.com/open-telemetry/opentelemetry-collector-contrib)
> distribution. It must be included in the collector build (OCB manifest) for
> the `authenticator` reference to resolve at startup.

### Authentication with a static bearer token

For environments where a long-lived Dynatrace API token is available, the
[
`bearertokenauthextension`](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/extension/bearertokenauthextension)
is a simpler alternative. The token can be supplied inline or read from a file;
the extension re-reads the file on each request so token rotation does not
require a collector restart.

**Inline token (from environment variable):**

```yaml
extensions:
  bearertokenauth:
    token: ${env:DT_API_TOKEN}

exporters:
  dynatrace:
    tenant_uuid: ${env:DT_TENANT_UUID}
    auth:
      authenticator: bearertokenauth

service:
  extensions: [ bearertokenauth ]
  pipelines:
    logs:
      exporters: [ dynatrace ]
```

**Token file (supports rotation without restart):**

```yaml
extensions:
  bearertokenauth:
    filename: /var/run/secrets/dt-api-token

exporters:
  dynatrace:
    tenant_uuid: ${env:DT_TENANT_UUID}
    auth:
      authenticator: bearertokenauth

service:
  extensions: [ bearertokenauth ]
  pipelines:
    logs:
      exporters: [ dynatrace ]
```

> **Note:** `bearertokenauthextension` is part of the
> [opentelemetry-collector-contrib](https://github.com/open-telemetry/opentelemetry-collector-contrib)
> distribution and must be included in the OCB manifest. Prefer the
> `oauth2clientauthextension` for short-lived tokens that need automatic
> refresh.

## Component metadata

Component identity and stability are defined in **`metadata.yaml`** (the mdatagen source of truth), which generates
`internal/metadata/` and the `generated_*_test.go` files. Do not edit the generated files by hand; run `make generate` from
the repo root after changing `metadata.yaml`.
