# redis Source

Looks up keys in Redis. Each lookup reads the key as a hash with `HGETALL` and
returns its fields as a map. If the key holds a string instead, it is read with
`GET` and must be a JSON object of string values, which is returned as a map. A
missing key is a "not found" result, so `default` values apply.

The client is created during `Start`, which pings the server. An unreachable
server is logged and the collector starts anyway. While Redis is down, records
pass through un-enriched and only one lookup every 5 seconds reaches the
network to probe it. One warning is logged when it goes down and one info
message when it recovers.

## Configuration

| Field | Description | Default |
| ----- | ----------- | ------- |
| `endpoint` | Redis server address, `host:port` (required) | - |
| `username` | ACL username | - |
| `password` | Password | - |
| `db` | Database number | `0` |
| `tls` | Client TLS settings ([configtls](https://github.com/open-telemetry/opentelemetry-collector/blob/main/config/configtls/README.md)). Plaintext unless set, for example `tls: {insecure: false}` | `insecure: true` |
| `key_prefix` | Prefix added to every key as `<key_prefix>:<key>` | - |
| `dial_timeout` | Maximum time to establish a connection (must be `> 0`) | `2s` |
| `lookup_timeout` | Maximum time for one lookup, both commands included (must be `> 0`) | `5s` |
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
      type: redis
      endpoint: redis.example.com:6379
      password: ${env:REDIS_PASSWORD}
      key_prefix: hosts
      tls:
        insecure: false
    lookups:
      - key: resource.attributes["host.ip"]
        context: resource
        attributes:
          - source: owner
            destination: host.owner
          - source: env
            destination: deployment.environment.name
            default: unknown
```

With the data stored as `HSET hosts:10.0.0.1 owner sre env prod`, a resource
with `host.ip: 10.0.0.1` gains `host.owner: sre` and
`deployment.environment.name: prod`.

## Benchmarks

Run with `go test -run '^$' -bench=. -benchmem ./internal/source/redis/`

One lookup per iteration against an in-process [miniredis](https://github.com/alicebob/miniredis)
server, so the uncached numbers include a loopback round trip. `cache_miss` alternates
two keys through a one-entry cache, so every lookup goes to Redis.

Measured with `GOMAXPROCS=4` on a 12th Gen Intel Core i7-12700H under other load.
Treat the numbers as indicative:

| Scenario | ns/op | B/op | allocs/op |
|----------|-------|------|-----------|
| Cache disabled | 25,614 | 1,640 | 42 |
| Cache hit | 70 | 0 | 0 |
| Cache miss | 45,103 | 1,768 | 44 |
| Cache disabled (parallel) | 14,655 | 1,652 | 42 |
| Cache hit (parallel) | 171 | 0 | 0 |
| Cache miss (parallel) | 10,356 | 1,684 | 42 |
