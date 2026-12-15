# AGENTS.md

This file provides guidance to LLM Agents when working with this repository.

## Repository Overview

This is `dynatrace-bindplane-otel-contrib`, a multi-module Go repository containing contrib components (receivers, processors, exporters, extensions) for the [Dynatrace Bindplane Distribution of OpenTelemetry Collector (DBDOT Collector)](https://github.com/Dynatrace/dynatrace-bindplane-otel-collector). There is **no root go.mod** and **no main binary** — this repo is a library of components consumed by the collector repo.

## Pull Request Content

The most important rule is not to post AI-generated comments on PRs or open PRs with summaries that are AI-generated. Discussions on the pull requests are for Users/Humans only.

When a user asks you to open a pull request, do not write the PR description yourself. Instead,
before creating the PR, prompt the user for the content of each section in the PR template
(Proposed Change, Documentation, Testing, Describe How The Reviewer Can Validate The Changes) and use their answers verbatim. Do not paraphrase, expand, or "improve" what the user writes. If the user declines to fill in a
section, leave that section of the template unmodified rather than generating content for it.

## Commit formatting

We appreciate it if users disclose the use of AI tools when the significant part of a commit is
taken from a tool without changes. When making a commit this should be disclosed through an
Assisted-by: commit message trailer.

Examples:

```
Assisted-by: ChatGPT 5.2
Assisted-by: Claude Opus 4.5
```

Do NOT use a `Co-authored-by:` trailer to disclose AI assistance. Some AI coding tools add this
trailer by default; please disable or strip it before committing.

## Development Commands

### Setup
- `make install-tools` — Install all required development tools
- `./scripts/generate-gowork.sh` — Generate a `go.work` file for IDE/local dev (gitignored)

### Testing
- `make test` — Run all tests with race detection across all modules
- `make test-receivers` / `make test-processors` / `make test-exporters` / `make test-extensions` / `make test-other` — Run tests for a specific component type
- `make test-no-race` — Run all tests without race detection
- `make test-with-cover` — Run tests with coverage reports
- `make bench` — Run benchmarks

### Code Quality
- `make ci-checks` — Run all CI checks (format, license, mod paths, misspell, lint, gosec, test)
- `make lint` — Run revive linter
- `make fmt` — Format code with goimports
- `make check-fmt` — Check code formatting
- `make gosec` — Run security scanner
- `make misspell` — Check for misspellings in documentation
- `make check-license` — Check license headers
- `make add-license` — Add license headers to source files

### Module Management
- `make tidy` — Tidy go modules across all submodules
- `make generate` — Run go generate across all modules
- `make check-mod-paths` — Verify all go.mod module paths match directory structure

### Building the Collector Locally
- `make build-collector` — Build the basic collector: every contrib component and nothing else, from the local working tree. This is what the CI build check builds.
  - `scripts/gen-basic-manifest.sh` generates its ocb manifest (`build/basic-manifest.yaml`) from each component's `metadata.yaml` (`status.class`); new components are included automatically.
  - `make build-linux` / `build-darwin` / `build-windows` build for that GOOS; `GOOS`/`GOARCH` are honored.
  - Every contrib module must build from the working tree; `_check-local-contrib` fails the build otherwise.
- `make build-dbdot` — Build a DBDOT replica for local testing against Bindplane (not built in CI; needs access to private Dynatrace modules)
  - The replica's ocb manifest is `internal/dbdot/manifest.yaml`, a copy of the collector repo's manifest with contrib `path:` entries and local `replaces` (see `internal/dbdot/README.md`).
  - The binary uses the opamp connection extension's `main.go` and the collector's ldflags, like the collector's `make agent`.
  - When the collector repo's manifest gains or drops components or fork/pin replaces, mirror the change in `internal/dbdot/manifest.yaml`.
  - `./scripts/check-dbdot-drift.sh` compares the replica with the collector's manifest on `main`; the `DBDOT Manifest Drift` workflow runs it on every PR, and `make build-dbdot` runs it as a warning.

### Release
- `make release version=vX.X.X` — Tag root + all submodules and push
- `make update-modules NEW_VERSION=vX.X.X` — Update all inter-module version references
- `make update-otel OTEL_VERSION=vX.X.X CONTRIB_VERSION=vX.X.X PDATA_VERSION=vX.X.X` — Update OTel dependencies (also bumps `internal/dbdot/manifest.yaml` and `OCB_VERSION`)

## Project Architecture

### Component Organization
- **receiver/** — Custom receivers (AWS S3, M365, Okta, SAP NetWeaver, etc.)
- **processor/** — Custom processors (metric extraction, sampling, masking, etc.)
- **exporter/** — Custom exporters (Azure Blob, Chronicle, Google Cloud, Snowflake, etc.)
- **extension/** — Custom extensions (AWS S3 event, Bindplane extension, OpAMP gateway, etc.)
- **internal/** — Shared internal packages (aws, azureblob, measurements, testutils, etc.)

### Key Architectural Patterns

1. **Multi-module repo** — Each component is a separate Go module with its own `go.mod`. There is no root `go.mod`.
2. **No binary builds** — This repo produces libraries, not executables. The collector repo imports these.
3. **`.local.env` pattern** — Environment overrides (like `OCB`) are stored in `.local.env`, which is gitignored.
4. **`go.work` for local dev** — Run `./scripts/generate-gowork.sh` to generate a `go.work` file for IDE support. This file is gitignored.

## Module Management

Each component is its own Go module. When adding or modifying dependencies:
- Run `make tidy` to tidy all modules
- Ensure module paths follow `github.com/dynatrace/dynatrace-bindplane-otel-contrib/<path>` convention
