# DBDOT replica

`manifest.yaml` is a copy of the [DBDOT collector](https://github.com/Dynatrace/dynatrace-bindplane-otel-collector)'s
ocb manifest (`manifests/dynatrace-bindplane-otel-collector/manifest.yaml`). The
build check uses it to build DBDOT from the contrib components in this working
tree, without checking out the collector repo.

## Building

```bash
make build-collector                      # host GOOS/GOARCH
make build-linux                          # every linux arch (likewise build-darwin, build-windows)
```

`_build-setup` runs ocb on `manifest.yaml`, which generates the sources into
`build/dbdot/`. It then replaces ocb's `main.go` with the opamp connection
extension's `cmd/main/main.go`, as the collector's `make agent` does, and runs
`go mod tidy`. The per-arch targets `go build` into `build/collector_<os>_<arch>`
with the collector's ldflags.

The manifest pulls in private Dynatrace modules (`dt-otelcol-edge-processing-components`),
so your git credentials need read access to those repos. The Makefile sets
`GOPRIVATE=github.com/Dynatrace/*`.

## How contrib modules are built from this tree

- Each contrib component has a `path:` next to its `gomod:` entry. The path is
  relative to the repo root, where make runs ocb.
- Contrib modules that aren't components (`pkg/*`, `internal/*`, etc.) have a
  `replaces` entry pointing at `../../<module>`, relative to `build/dbdot`.

ocb writes each `path:` as a replace for the **listed version only**. If another
module requires a newer contrib version, Go uses the published module instead of
your local code. `_build-setup` checks for this after generating and fails,
listing any contrib module that isn't built from this tree. When that happens,
raise the contrib versions in the manifest to the latest release, or add the
missing module to `replaces`.

## Differences from the collector manifest

- The `path:` lines and contrib `replaces` described above.
- The collector's local-path replaces for `opampconnectionextension` and
  `pkg/report` are dropped, so their published versions are used.
- `dist.module` and `dist.output_path` point at `build/dbdot` in this repo.

Everything else, including fork redirects and version pins in `replaces`, should
match the collector manifest.

## Keeping it in sync

- **OTel bumps:** `make update-otel` bumps every OTel component on the current
  minor version, the stable `v1` modules, and `OCB_VERSION`. Entries deliberately
  pinned to an older minor (such as `jmxreceiver`) are left alone. Update the
  fork redirects in `replaces`, the private Dynatrace components and
  `opampconnectionextension` by hand.
- **Component or pin changes in the collector:** when the collector manifest
  adds or drops a component or changes a `replaces` entry, make the same change
  here. Then update the collector commit noted at the top of `manifest.yaml`.
- **New contrib modules:** add a `path:` if it's a component in the manifest,
  otherwise a `replaces` entry if anything in the build depends on it. The
  build's check fails if a needed one is missing.
- **OpAMP extension and OTel bumps:** the published `opampconnectionextension`
  is built against the collector's OTel version. If an OTel API change breaks it
  during a bump, the build check fails until the collector publishes a version
  built against the new OTel.

## Drift check

`scripts/check-dbdot-drift.sh` compares this manifest with the collector's
manifest on `main` (or a local path or URL passed as the first argument). The
`DBDOT Manifest Drift` workflow runs it on every PR and on demand.

- **Fails** when a component or `replaces` entry exists in one manifest but
  not the other.
- **Warns** when an entry's version or replace target differs. These are
  expected while an OTel bump or contrib release is in flight, but a lasting
  difference should be synced.
- **Ignores** `path:` lines and `replaces` entries that point at a local path.

```bash
./scripts/check-dbdot-drift.sh                                  # against collector main
./scripts/check-dbdot-drift.sh ../dynatrace-bindplane-otel-collector/manifests/dynatrace-bindplane-otel-collector/manifest.yaml
```
