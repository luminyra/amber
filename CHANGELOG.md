# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.1] - 2026-12-29

Released as `v0.4.1`.

### Dependencies

- [`amber`](https://github.com/luminyra/amber/compare/v0.4.0...v0.4.1) updates its Go module dependencies, including `cask v0.8.1`.

## [0.4.0] - 2026-12-27

Released as `v0.4.0`.

### Added

- `New` keeps facts in a PostgreSQL or SQLite database that the program owns, in tables with a prefix of its choice; `Store.CreateTables` and `Store.Schema` create them. `OpenWith` is `Open` with `Options`.
- Several processes can share one database. Every search first reads what changed in its scope, so it sees what others wrote, corrected and forgot.
- `Store.Search` takes whole questions, several scopes, kinds, a limit and a budget. With `Options.Embedder` it also finds facts of similar meaning; the vectors are kept with the facts.
- `Store.Propose`, `Candidates`, `Accept` and `Reject` hold facts for review.
- `Store.History` returns the earlier versions of a fact, `Store.Get` one fact and `Store.List` those of a scope.
- `Fact.Kind` labels a fact.
- `Store.Snapshot` reads several scopes in one statement, to list and search them without reading the database again. `Search` reads all its scopes in one statement too.
- `Options.MaxFacts` limits the facts, and the candidates, of a scope. More are refused with `ErrFull`.
- `Store.Purge` deletes expired facts, and `Store.DeleteScope` everything in a scope.
- `Options.Cache` bounds the memory that searches use, 256 MiB by default, and `Options.History` the earlier versions of each fact, 20 by default.

### Changed

- `Recall` no longer needs every word of the query in a fact. It ranks facts by the words they share with it, rare ones first, and leaves out those far behind the best. "新服务应该用什么数据库？" now finds "项目的数据库用 PostgreSQL".
- The key of a fact is searched like its text.
- `Open` sets SQLite's WAL mode, which keeps `-wal` and `-shm` files next to the database, and adds a migration. amber v0.3.0 fails to open a migrated database.
- `Forget` also removes the fact's history.
- `Rebuild` only drops what the store holds in memory, and is needed only after the database was replaced while open.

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
