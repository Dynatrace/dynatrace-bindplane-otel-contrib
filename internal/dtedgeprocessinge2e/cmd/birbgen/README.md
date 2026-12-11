# birbgen

Generates synthetic BIRB bulks for testing the `dt_edge_processing` receiver (and anything downstream of it) locally,
and can POST them straight to a
running receiver. All content is made up: RFC 5737 addresses, `example.com`
hosts, synthetic tenants. Never add production data here.

Records have the shapes the receiver maps and the exporter produces:

| Type      | Payload fields                                                                                                                      |
|-----------|-------------------------------------------------------------------------------------------------------------------------------------|
| `logs`    | `timestamp`, `content`, `loglevel`, `status`, `trace_id`, `span_id`, `host.name`, `service.name`, `log.source`, `test.generated_by` |
| `metrics` | `host.name`, `service.name`, `test.generated_by`, `timestamp`, `metric.key`, `value` (SUMMARY_STATS)                                |

Each record's metadata object carries `dt.openpipeline.source`.

Every record is marked with `test.generated_by: "birbgen"` in its payload.
After the receiver it shows up as a log record attribute or a metric
data-point dimension, so generated data can be filtered out downstream, e.g.
in DQL: ``filter isNull(`test.generated_by`)``.

## Usage

From the repo root, through make:

```sh
make birbgen BIRBGEN_ARGS='-type metrics -records 50 -o $(CURDIR)/metrics.birb'
make birbgen-send BIRBGEN_ARGS='-type metrics -irbs 3'                 # POST to BIRBGEN_URL (default http://localhost:4328/v1/birb)
make birbgen-send BIRBGEN_ARGS='-records 200 -interval 2s'             # fresh bulk every 2 seconds
```

Or directly, from `internal/dtedgeprocessinge2e`:

```sh
go run ./cmd/birbgen -type logs -tenant abc12345 -irbs 3 -records 100 -o logs.birb
go run ./cmd/birbgen -type metrics -metrics cpu.usage,mem.used -records 50 -send http://localhost:4328/v1/birb
go run ./cmd/birbgen -tenant abc12345,syn00002 -send http://localhost:4328/v1/birb   # second tenant's IRBs get rejected
go run ./cmd/birbgen -checksum crc32c -send http://localhost:4328/v1/birb            # sets Dt-Checksum-Appended
go run ./cmd/birbgen -send http://localhost:4328/v1/birb -interval 1s -count 10      # fresh bulk every second
```

## Tenant

The receiver drops IRBs of any tenant other than its own `tenant_uuid`, so the
generated tenant has to match it. `-tenant` defaults to the `DT_TENANT_UUID`
environment variable when it is set and not blank, and to `abc12345` otherwise.
An explicit `-tenant` still wins.

## Flags

| Flag        | Default                               | Meaning                                                                                             |
|-------------|---------------------------------------|-----------------------------------------------------------------------------------------------------|
| `-type`     | `logs`                                | `logs` or `metrics`                                                                                 |
| `-tenant`   | `$DT_TENANT_UUID`, else `abc12345`    | Comma-separated tenant UUIDs; each tenant gets `-irbs` IRBs                                         |
| `-irbs`     | `1`                                   | IRBs per tenant                                                                                     |
| `-records`  | `10`                                  | Records per IRB                                                                                     |
| `-source`   | per type                              | Batch ingest source; `/api/v2/otlp/v1/logs` or `/api/v2/otlp/v1/metrics` (the exporter's fallbacks) |
| `-metrics`  | `cpu.usage,memory.used,http.requests` | Metric names, cycled evenly across records (metrics only)                                           |
| `-seed`     | random                                | Random seed; always printed so a run can be reproduced                                              |
| `-start`    | now                                   | RFC 3339 timestamp of the newest record; earlier ones step back 1 ms                                |
| `-checksum` | `none`                                | Trailing checksum: `none`, `sha1` or `crc32c`                                                       |
| `-o`        |                                       | Output file, `-` for stdout                                                                         |
| `-send`     |                                       | POST the bulk to this URL                                                                           |
| `-interval` |                                       | With `-send`: regenerate and POST every interval until Ctrl-C                                       |
| `-count`    | unlimited                             | With `-interval`: stop after this many POSTs                                                        |

At least one of `-o` or `-send` is required.

## Reproducing a run

The seed is printed on every run. Passing the same `-seed` and `-start`
reproduces the same records and batch UUIDs, so a bug report can include a
command line instead of a binary file:

```sh
go run ./cmd/birbgen -type metrics -records 20 -seed 6650342271822350618 -start 2026-10-12T15:58:00Z -o repro.birb
```

The bytes are not fully identical between runs: the bulk UUID in the table of
contents is always drawn by the birb writer.

In loop mode each POST uses the next seed (`seed`, `seed+1`, ...) and, unless
`-start` is given, the current time, so every bulk carries fresh data.

## Using it from tests

The [`gen`](../../gen/) package is what the e2e tests in this module use:

```go
body, err := gen.Generate(gen.Options{Type: gen.Logs, RecordsPerIRB: 5})
code, err := gen.Post(ctx, http.DefaultClient, url, body, birb.ChecksumNone)
```

Component modules must **not** import it, since that would pull this
module into their `go.mod` and every collector build. Their unit tests build
BIRBs in-module instead.
