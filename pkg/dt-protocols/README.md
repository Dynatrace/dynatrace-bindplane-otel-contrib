# dt-protocols

Go implementations of the Dynatrace ingest wire formats: the BIRB transport
format and the NobeX record encoding.

The three packages form a single Go module,
`github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols`. Import
only the packages you need: `nobex` and `tenant` use only the standard library,
so they don't compile in the zstd and zap dependencies of `birb`.

| Package            | Description                                                                | Depends on        |
|--------------------|----------------------------------------------------------------------------|-------------------|
| [birb](birb)       | BIRB encode and decode: TOC, checksums, IRB compression, streaming records | `nobex`, `tenant` |
| [nobex](nobex)     | NobeX encode and decode: type tags, scalars, containers, Dynatrace types   | stdlib only       |
| [tenant](tenant)   | Environment ID ↔ `int64` encoding                                          | stdlib only       |

Import paths follow the directory layout:

```text
github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb
github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex
github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant
```

## How the formats fit together

BIRB (Bulk of Ingest Record Batches) is a binary framing format that wraps one
or more compressed Ingest Record Batches (IRBs). A BIRB body has a Table of
Contents (TOC) followed by N compressed IRBs. Each IRB is decompressed on its
own, and its records are streamed to the caller as NobeX objects. Each TOC
entry carries the environment ID as an `int64`, which `tenant` converts back to
its string form.

## Design rules

These rules apply to all three packages. Keep them when you change the code.

- **Stream, never build the whole document.** Decompressed IRBs can be hundreds
  of MB and must never be fully materialized.
- **Treat input as hostile.** Every size field from the wire is a hint, not a
  promise. Malformed input must not cause a panic or an out-of-memory error.
  Parsers have fuzz tests (see the package READMEs).
- **Keep runtime dependencies minimal.** Every dependency is inherited by every
  consumer. `nobex` and `tenant` are stdlib only. `birb` may use only
  `github.com/klauspost/compress`, `github.com/google/uuid` and `go.uber.org/zap`
  (with its dependency `go.uber.org/multierr`). Adding a runtime dependency
  needs maintainer sign-off. Test-only dependencies are fine, but keep them few.
- **Wire-format constants are additive only.** Type tags and
  `birb.IngestDomainType` values are never renumbered or reused.
- **Keep the public API backwards compatible.** This module is versioned and
  tagged together with the rest of this repository.

## Status and support

These packages are officially supported by Dynatrace as part of the Dynatrace
Bindplane edge processing receiver and exporter components.
