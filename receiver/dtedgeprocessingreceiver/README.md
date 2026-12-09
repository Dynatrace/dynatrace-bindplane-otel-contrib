# dt_edge_processing Receiver

**Stability:** alpha | **Signal support:** logs, metrics

Receives BIRB (Binary IRB) payloads over HTTP from Dynatrace edge agents and
forwards them as log records or metric data points to the configured exporter
pipeline.

Data is accepted at `POST <endpoint>/v1/birb`.

## Health check

A `POST` to `/v1/birb` carrying the header `dt-health-check: v1` is treated as a readiness probe: the body is not read or parsed, nothing is forwarded downstream, and the receiver answers `200 OK`.

|Response|Meaning|
|---|---|
|`200`|Probe understood — this receiver is up and reachable.|
|`202`|A real BIRB upload was accepted (probe header absent).|
|`400`|The `dt-health-check` version is not supported by this receiver.|

The probe shares the data path on purpose: the gateway in front of the receiver routes only `/v1/birb`, so a probe on a separate path would not prove that the route real data takes is healthy. It runs inside the request handler, so any configured TLS and `auth` still apply.

The header value is a version. Presence of the header — not its value — marks the request as a probe, so an unrecognized version is rejected with `400` rather than being parsed as BIRB data. A client sending a version this receiver does not know gets a clear failure instead of a misleading `202`.

This includes a `dt-health-check` header sent with an empty value: it counts as a probe with no version and is rejected with `400`. Only a request without the header at all is treated as a BIRB upload.

## Getting Started

```yaml
receivers:
  dt_edge_processing:
    tenant_uuid: abc12345
```

## Configuration

The following settings are configurable:

- `tenant_uuid` (**required**): Alphanumeric identifier of the Dynatrace tenant.
  Must contain only letters and digits — no hyphens, spaces, or special characters.
  IRBs whose tenant ID does not match this value are dropped silently.
- `endpoint` (default = `0.0.0.0:4328`): `host:port` the receiver listens on.
- `max_merge_bytes` (default = `8388608`, 8 MiB): consecutive IRBs of a request are
  merged into one batch for the next component until their decoded size (pdata
  protobuf bytes) would exceed this many bytes. Fewer, larger batches mean fewer
  items for a sending queue to enqueue (with a persistent queue, fewer fsync'd
  writes). The cap limits the size of the batch handed on; it does not limit the
  memory used while decoding, because the next IRB is decoded in full before the
  cap is checked and an IRB larger than the cap is passed on alone. If delivery of
  a merged batch fails, all of its IRBs are lost together. `0` passes every IRB on
  separately.

See [Security best practices](https://opentelemetry.io/docs/security/config-best-practices/#protect-against-denial-of-service-attacks)
for guidance on how to set the endpoint in different environments.

## Advanced Configuration

Several helper files are leveraged to provide additional capabilities
automatically:

- [HTTP settings](https://github.com/open-telemetry/opentelemetry-collector/blob/main/config/confighttp/README.md)
- [TLS and mTLS settings](https://github.com/open-telemetry/opentelemetry-collector/blob/main/config/configtls/README.md)
- [Auth settings](https://github.com/open-telemetry/opentelemetry-collector/blob/main/config/configauth/README.md)

All `confighttp` server settings are available at the top level:

|Setting|Default|Description|
|---|---|---|
|`endpoint`|`0.0.0.0:4328`|`host:port` to listen on.|
|`tls`||TLS configuration (see configtls).|
|`auth`||Authentication extension (see configauth).|
|`cors`||CORS configuration for browser-based clients.|
|`max_request_body_size`|`20971520` (20 MiB)|Maximum allowed HTTP request body size in bytes.|
|`compression_algorithms`|`["", "gzip", "zstd", "zlib", "snappy", "deflate", "lz4"]`|Compression algorithms the server accepts.|
|`include_metadata`|`false`|Propagate incoming request metadata to downstream consumers.|
|`response_headers`||Additional headers attached to every HTTP response.|
|`read_timeout`|`0` (none)|Maximum duration for reading the entire request.|
|`read_header_timeout`|`1m`|Maximum duration for reading request headers.|
|`write_timeout`|`30s`|Maximum duration before timing out response writes.|
|`idle_timeout`|`1m`|Maximum idle time between keep-alive requests.|
|`keep_alives_enabled`|`true`|Enable HTTP keep-alive connections.|

Example with TLS and auth:

```yaml
receivers:
  dt_edge_processing:
    endpoint: 0.0.0.0:4328
    tls:
      cert_file: /path/to/cert.pem
      key_file: /path/to/key.pem
    auth:
      authenticator: bearertokenauth/my-token
```

## Emitted metrics

The receiver reports its own telemetry via the collector's internal metrics
pipeline (prefix `otelcol_dtedgeprocessing_`). See [`documentation.md`](./documentation.md)
for the generated reference.

## Modifying the metrics

The metrics are defined in **`metadata.yaml`** (the mdatagen source of truth),
which generates `internal/metadata/` (the `TelemetryBuilder`) and
`documentation.md`. Do not edit the generated files by hand.

To add or change a metric:

1. Edit the `telemetry.metrics` section of `metadata.yaml`. Metric keys must be
   sorted alphabetically (mdatagen enforces this).
2. Regenerate: `make generate` from the repo root (or `go generate ./...` in
   this directory, with mdatagen from `make install-tools` on the `PATH`). This
   rewrites `internal/metadata/` and `documentation.md`.
3. Wire the emission in `receiver.go` (the generated `TelemetryBuilder` field is
   named from the metric, e.g. `dtedgeprocessing_receive_request_size` →
   `DtedgeprocessingReceiveRequestSize`) and commit the generated output together with
   your source change.

> mdatagen is pinned in `internal/tools/go.mod`. Keep its version in step with
> the `go.opentelemetry.io/collector/*` version in this module's `go.mod`, or the
> generated code may not compile against the pinned dependencies.
