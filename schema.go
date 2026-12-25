package amber

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"

	"github.com/luminyra/cask"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Open owns one dedicated SQLite database and brings its schema up to date.
// Several processes may open the same file. Open uses the database/sql
// driver registered as "sqlite": import one, such as modernc.org/sqlite, in
// the program:
//
//	import _ "modernc.org/sqlite"
func Open(ctx context.Context, path string) (*Store, error) {
	return OpenWith(ctx, path, Options{})
}

// OpenWith is [Open] with options. Options.Prefix is not used.
func OpenWith(ctx context.Context, path string, o Options) (*Store, error) {
	if path == "" {
		return nil, ErrInvalid
	}
	pool, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	// One connection, which also keeps the pragmas and a :memory: database.
	pool.SetMaxOpenConns(1)
	s, err := openPool(ctx, pool, o)
	if err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

func openPool(ctx context.Context, pool *sql.DB, o Options) (*Store, error) {
	// Another process may hold the write lock for a moment.
	for _, pragma := range []string{"PRAGMA busy_timeout = 5000", "PRAGMA journal_mode = WAL"} {
		if _, err := pool.ExecContext(ctx, pragma); err != nil {
			return nil, fmt.Errorf("amber: %s: %w", pragma, err)
		}
	}
	db, err := cask.New(pool, cask.Config{Dialect: cask.SQLite})
	if err != nil {
		return nil, err
	}
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return nil, err
	}
	if err := db.Migrate(ctx, files); err != nil {
		return nil, err
	}
	s := newStore(db, "amber_", o)
	s.owned = true
	return s, nil
}

// New returns a store on a PostgreSQL or SQLite database that the caller
// owns, for programs whose processes share their facts. Create its tables
// with [Store.CreateTables], or add [Store.Schema] to your migrations.
func New(db *cask.DB, o Options) (*Store, error) {
	if db == nil || !db.Dialect().Is(cask.Postgres) && !db.Dialect().Is(cask.SQLite) {
		return nil, fmt.Errorf("%w: amber needs a PostgreSQL or SQLite database", ErrInvalid)
	}
	prefix := o.Prefix
	if prefix == "" {
		prefix = "amber_"
	}
	if _, _, err := cask.SplitName(prefix, 40); err != nil {
		return nil, fmt.Errorf("%w: prefix: %w", ErrInvalid, err)
	}
	return newStore(db, prefix, o), nil
}

// Schema returns the statements that create the tables of a store from
// [New] if they do not exist, one per element.
func (s *Store) Schema() []string {
	blob, id := "BLOB", "INTEGER PRIMARY KEY"
	if s.db.Dialect().Is(cask.Postgres) {
		blob, id = "BYTEA", "BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY"
	}
	_, facts, _ := cask.SplitName(s.facts, 63)
	_, events, _ := cask.SplitName(s.events, 63)
	return []string{
		`CREATE TABLE IF NOT EXISTS ` + s.scopes + ` (
	id ` + id + `,
	name TEXT NOT NULL UNIQUE,
	seq BIGINT NOT NULL,
	cleared BIGINT NOT NULL DEFAULT 0
)`,
		`CREATE TABLE IF NOT EXISTS ` + s.facts + ` (
	scope BIGINT NOT NULL,
	version BIGINT NOT NULL,
	changed BIGINT NOT NULL,
	updated BIGINT NOT NULL,
	expires BIGINT NOT NULL DEFAULT 0,
	name TEXT NOT NULL,
	data ` + blob + `,
	vector ` + blob + `,
	PRIMARY KEY (scope, name)
)`,
		`CREATE INDEX IF NOT EXISTS ` + facts + `_changed ON ` + s.facts + ` (scope, changed)`,
		`CREATE INDEX IF NOT EXISTS ` + facts + `_expires ON ` + s.facts + ` (expires) WHERE expires > 0`,
		`CREATE TABLE IF NOT EXISTS ` + s.events + ` (
	scope BIGINT NOT NULL,
	version BIGINT NOT NULL,
	created BIGINT NOT NULL,
	source ` + blob + ` NOT NULL,
	digest ` + blob + ` NOT NULL,
	name TEXT NOT NULL,
	candidate ` + blob + `,
	PRIMARY KEY (scope, source)
)`,
		`CREATE INDEX IF NOT EXISTS ` + events + `_open ON ` + s.events + ` (scope, name) WHERE candidate IS NOT NULL OR version < 0`,
		`CREATE TABLE IF NOT EXISTS ` + s.revisions + ` (
	scope BIGINT NOT NULL,
	version BIGINT NOT NULL,
	updated BIGINT NOT NULL,
	name TEXT NOT NULL,
	data ` + blob + ` NOT NULL,
	PRIMARY KEY (scope, name, version)
)`,
	}
}

// CreateTables runs the statements of [Store.Schema], in the transaction in
// ctx if there is one. A store from [Open] has its tables already.
func (s *Store) CreateTables(ctx context.Context) error {
	if s.owned {
		return nil
	}
	for _, stmt := range s.Schema() {
		if _, err := s.db.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("amber: create tables: %w", err)
		}
	}
	return nil
}
