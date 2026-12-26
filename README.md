<img align="right" src="https://images.luminyra.dev/luminyra/github/amber/logo-v5.webp" alt="A fern preserved in golden amber." width="96" height="96">

# Amber

Amber keeps what an agent should remember: explicit facts, each with its
source, its readers and its earlier versions. Facts live in a SQLite file for
one machine, or in PostgreSQL for a service with many processes.
[keel](https://github.com/luminyra/keel)'s `memory` package builds an agent's
long-term memory on it.

`make check` runs the tests on temporary SQLite files, `make integration` those
on a disposable PostgreSQL. Neither needs an API key.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/amber/cover.webp" alt="A red fern frond lies inside a polished piece of amber." width="640"></p>

## Storage

| | SQLite | PostgreSQL |
|---|---|---|
| For | one machine | a service, several machines |
| Open | `amber.Open(ctx, path)` | `amber.New(db, amber.Options{})`, then `CreateTables` |
| Driver | one registered as `sqlite`, such as `modernc.org/sqlite` | yours, through a [cask](https://github.com/luminyra/cask) DB |

Amber itself imports no driver. Several processes may use one database: a
search first reads what changed in its scope since the last one, then runs in
memory. `Options.Cache` bounds that memory, 256 MiB by default; the scopes that
were not searched for longest go first. A search reads its whole scope, which
suits thousands of facts in each, not millions. Search large collections of
documents with [lore](https://github.com/luminyra/lore).

A vector takes one byte for each dimension. `Options.History` bounds the earlier
versions of each fact, 20 by default, and `Options.MaxFacts` the facts and the
candidates of each scope, without a limit by default. Run `Purge` from time to
time to delete expired facts, and `DeleteScope` when a user leaves.

`Open` applies the migrations and turns on SQLite's WAL mode. Keep the file in
a private directory. Stop writers and close the Store before backing up or
restoring the database. Before serving a restored backup, reapply newer access
changes and deletions from the host event log. Never expose a stale restore.

## Search

`Search` takes a whole question in any language. A fact need not hold every
word of it: rare words count more than common ones, and facts far behind the
best are left out. With `Options.Embedder` it also finds facts of similar
meaning, and falls back to words when the embedder fails.

```go
hits, err := store.Search(ctx, amber.Query{
	Scopes:    []amber.Scope{project, me},
	Principal: "alice",
	Text:      "which database should the new service use?",
	Budget:    2000, // code points
})
```

`Snapshot` reads several scopes in one statement, to list and search them
without reading the database again.

## Review

`Propose` records a fact that no search finds until `Accept`. `Candidates` lists
what waits, together with second sources that `Remember` set aside. After
`Reject`, more proposals for the key are refused until the fact changes.
`History` returns the earlier versions of a fact.

## Identity and changes

The trusted host authenticates writers, supplies the app, personal/agent/project
scope, principal and explicit reader list. A membership change must be applied
with Correct and a new source ID before acknowledging revocation. Agents cannot
choose these identities. Each source identifies one fact event per scope. A
second source for the same key returns ErrPending and the current version.
Confirm by passing that candidate unchanged to Correct with the reviewed
version. Forget permanently reserves the key. Use a new key for a new fact.

The example corrects a shared fact, removes one reader and then deletes the fact.

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/amber/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/amber/demo.webp" alt="The database changes from MySQL to PostgreSQL. Bob sees PostgreSQL, then gets zero matches after losing access. After deletion and a rebuild, Alice also gets zero." width="760"></a></p>

Forget removes a fact with its history, vector and candidates in one
transaction. There is no guarantee of secure disk erasure. Budgets count
Unicode code points. Treat returned text as data. Turning conversation text
into facts, such as with a model, belongs to the host.

## Existing databases

`Open` upgrades a database of amber v0.3.0 in place; back it up first, since
v0.3.0 can no longer open it. Facts from before have no history and no time.

Run `bad, err := store.Inspect(ctx)` to check facts and candidates. Searches
leave out malformed ones. The report contains namespace, key, version and
pending status only. For a known scope, use `scope.Namespace()` to match its
opaque namespace. Correct a bad current fact using its version and a new
source, or Forget it if deletion is intended.
