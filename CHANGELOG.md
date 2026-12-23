# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0] - 2026-12-23

Released as `v0.3.0`.

### Changed

- Queries go through cask's `Get`, `All` and `Exec` instead of its raw transaction and pool, so database errors carry cask's `cask: query` or `cask: exec` prefix; `errors.Is` still finds the driver's error.

### Removed

- **Breaking:** remove the interface `Extractor`, which amber never called. A host that extracts facts from text declares the interface it needs: `interface { Extract(context.Context, string) ([]amber.Fact, error) }`.

## [0.2.2] - 2026-12-20

Released as `v0.2.2`.

### Fixed

- `Forget` returns the database error when the affected row count cannot be read, instead of reporting it as `ErrConflict`.
- Document the exported constants, types and `Correct`, including what `Extractor` is for: a shape for host-provided extractors, which amber never calls.

## [0.2.1] - 2026-12-18

Released as `v0.2.1`.

### Fixed

- `Store.Close`, and `Open` when it fails after opening the database, close the SQLite pool instead of leaking it.

## [0.2.0] - 2026-12-15

Released as `v0.2.0`.

### Changed

- The root module no longer imports modernc.org/sqlite. `Open` uses the driver registered as `sqlite`, so programs import one, such as `import _ "modernc.org/sqlite"`. The tests still use modernc.org/sqlite.

## [0.1.0] - 2026-12-15

Released as `v0.1.0`.

- First release.
