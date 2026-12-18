# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
