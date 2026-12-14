# api Source

Looks up keys with an HTTP request. The key is URL-query-escaped and substituted
into the `endpoint` URL template, the request is sent, and the JSON object
response is returned as a map. Values are returned as strings: numbers and
booleans as text, `null` as an empty string, and arrays and objects as JSON.

Failures with a 5xx, 408 or 429 status, and transport errors, are retried with
exponential backoff. A 404 is a "not found" result, so `default` values apply.
Any other status fails the lookup without retrying. Response bodies are read up
to 1 MiB.

When every attempt fails, the endpoint is treated as down: records pass through
un-enriched and only one lookup every 5 seconds reaches the network to probe
it. One warning is logged when it goes down and one info message when it
recovers.

## Configuration

The source embeds the collector's
[HTTP client settings](https://github.com/open-telemetry/opentelemetry-collector/blob/main/config/confighttp/README.md#client-configuration),
so `tls`, `auth`, `proxy_url` and the other client options are available.

| Field | Description | Default |
| ----- | ----------- | ------- |
| `endpoint` | Request URL template (required). `${key}` or `$key` is replaced with the escaped key. `${fieldValue}` and `$fieldValue` are accepted as aliases. In collector configuration, write `${key}` as `$${key}` so it is not expanded as an environment variable | - |
| `method` | HTTP method | `GET` |
| `headers` | Headers sent with every request | - |
| `timeout` | Maximum time for one request attempt (must be `> 0`) | `10s` |
| `lookup_timeout` | Maximum time for one lookup, retries and backoff included (must be `> 0`) | `5s` |
| `max_retries` | Total number of request attempts per lookup (must be `> 0`) | `3` |
| `initial_delay` | Backoff before the second attempt (must be `> 0`) | `100ms` |
| `retry_multiplier` | Factor applied to the backoff after each retry (must be `> 0`) | `2` |
| `response_mapping` | Map of result field name to a dot-separated path into the response, for example `team: data.owner.team`. Unresolvable paths are skipped. When empty, the response's top-level fields are returned | - |
| `cache.enabled` | Enable caching | `true` |
| `cache.size` | Maximum cache entries (LRU eviction) | `100000` |
| `cache.ttl` | Time-to-live for successful lookups | `5m` |
| `cache.negative_ttl` | TTL for "not found" entries. `0` disables negative caching | `0` |
| `cache.storage` | ID of a storage extension (e.g. `file_storage`) that persists cache entries across restarts. `cache.size` does not apply to it | - (in memory) |

Lookup errors are never cached.

## Example

```yaml
processors:
  lookup:
    source:
      type: api
      endpoint: https://cmdb.example.com/hosts/$${key}
      headers:
        Authorization: Bearer ${env:CMDB_TOKEN}
      response_mapping:
        owner: data.owner.team
        region: data.location.region
    lookups:
      - key: resource.attributes["host.name"]
        context: resource
        attributes:
          - source: owner
            destination: host.owner
          - source: region
            destination: cloud.region
```

## Benchmarks

Run with `go test -run '^$' -bench=. -benchmem ./internal/source/api/`

One lookup per iteration against an in-process `httptest` server, so the uncached
numbers include a loopback HTTP round trip. `cache_miss` alternates two keys through
a one-entry cache, so every lookup calls the endpoint.

Measured with `GOMAXPROCS=4` on a 12th Gen Intel Core i7-12700H under other load.
Treat the numbers as indicative:

| Scenario | ns/op | B/op | allocs/op |
|----------|-------|------|-----------|
| Cache disabled | 115,609 | 13,349 | 149 |
| Cache hit | 66 | 0 | 0 |
| Cache miss | 112,994 | 13,467 | 151 |
| Cache disabled (parallel) | 46,989 | 19,030 | 177 |
| Cache hit (parallel) | 122 | 0 | 0 |
| Cache miss (parallel) | 51,061 | 18,904 | 176 |
