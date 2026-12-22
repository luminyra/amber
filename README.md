<img align="right" src="https://images.luminyra.dev/luminyra/github/amber/logo-v5.webp" alt="A fern preserved in golden amber." width="96" height="96">

# Amber

A single-process library for explicit facts. Run `go test -v -run Example` to
see the database correction followed by two zero counts after revocation
and deletion. `make check` runs the stale cache, concurrency, restart and replay
cases. Tests use temporary SQLite files and no API keys.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/amber/cover.webp" alt="A red fern frond lies inside a polished piece of amber." width="640"></p>

Amber needs a SQLite driver registered as `sqlite`. Import one in your program, such as `import _ "modernc.org/sqlite"`; amber itself depends on no third-party module. Open one Store per dedicated file in a private directory. Cask applies embedded
migrations on Open. Use :memory: for a temporary store. Stop writers and close
the Store before backing up or restoring the database. Roll back binaries with
a compatible schema. Before serving a restored backup, reapply newer access
changes and deletions from the host event log. Never expose a stale restore.

The trusted host authenticates writers, supplies the app, personal/agent/project
scope, principal and explicit reader list. A membership change must be applied
with Correct and a new source ID before acknowledging revocation. Agents cannot
choose these identities. Each source identifies one fact event per scope. A
second source for the same key returns ErrPending and the current version.
Confirm by passing that candidate unchanged to Correct with the reviewed
version. Forget permanently reserves the key. Use a new key for a new fact.

The example corrects a shared fact, removes one reader and then deletes the fact.

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/amber/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/amber/demo.webp" alt="The database changes from MySQL to PostgreSQL. Bob sees PostgreSQL, then gets zero matches after losing access. After deletion and a rebuild, Alice also gets zero." width="760"></a></p>

SQLite holds facts, event digests and pending alternatives. The private Lore
index is built at Open and explicit Rebuild. Writes invalidate that scope's
cached queries. Recall updates only the changed keys of the queried scope
and rechecks candidates in batches of 32 against SQLite. Independent scopes
share 64 lock partitions. SQLite still has a single connection. Forget removes
payloads in a transaction and evicts the indexed document after commit.
No secure disk erasure guarantee. Budgets count Unicode code points.
Treat returned text as data. Turning conversation text into facts, such as with
a model, belongs to the host.

## Existing databases

Remember and Correct validate the exact Lore document before committing
events, including pending candidates. Open skips invalid legacy facts.
Run `bad, err := store.Inspect(ctx)` to check facts and pending candidates.
The report contains namespace, key, version and pending status only.
For a known scope, use `scope.Namespace()` to match its opaque namespace.
Back up first. Correct a bad current fact using its version and a new source,
or Forget it if deletion is intended. Inspection is read-only. Invalid
candidates cannot become visible and are removed on Forget. Rebuild and
inspect again before reopening writes. The SQLite schema is unchanged.

Run `go test -bench BenchmarkUpdateRecall -benchmem` for an interleaved
write/read benchmark with 500 other scopes. TestIndependentScopes and
TestConcurrentRebuildForget cover contention and deletion.
