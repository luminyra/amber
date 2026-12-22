// Package amber stores scoped facts in SQLite. Lore supplies disposable search candidates.
package amber

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/luminyra/cask"
	"github.com/luminyra/lore"
)

// Scope kinds. A Scope's Kind must be one of these.
const (
	// Personal facts belong to one end user.
	Personal = "personal"
	// Agent facts belong to one agent.
	Agent = "agent"
	// Project facts belong to one project shared by its members.
	Project = "project"
)

// Errors returned by Store methods. Compare with errors.Is.
var (
	ErrInvalid   = errors.New("amber: invalid input")
	ErrConflict  = errors.New("amber: stale version or reused event")
	ErrForgotten = errors.New("amber: deleted fact")
	ErrPending   = errors.New("amber: conflicting source requires confirmation")
)

// Scope names whose facts a call reads or writes: the App, a Kind
// ([Personal], [Agent] or [Project]) and the owner's ID within that kind.
type Scope struct{ App, Kind, ID string }

// Fact is one remembered statement. Key identifies it within a Scope, Source
// names the event that produced it (a reused Source is rejected), Visible
// lists the principals Recall returns it to, and a non-zero Expires hides it
// from Recall from that instant on.
type Fact struct {
	Key, Source, Text string
	Visible           []string
	Expires           time.Time
}

// Fragment is a fact returned by Recall, trimmed to the remaining budget.
// Version is the value to pass to Correct or Forget.
type Fragment struct {
	Scope             Scope
	Key, Source, Text string
	Version           int64
}

// Store holds facts in one SQLite database with a private in-memory search
// index. It is safe for concurrent use. Create one with [Open].
type Store struct {
	mu     sync.RWMutex
	db     *cask.DB
	index  *lore.Index
	shards [64]shard
}

type candidate struct {
	Namespace, Key string
	Version        int64
}

//go:embed migrations/*.sql
var migrations embed.FS

// Open owns one dedicated SQLite database. Use one shared Store per file.
// Open uses the database/sql driver registered as "sqlite": import one,
// such as modernc.org/sqlite, in the program:
//
//	import _ "modernc.org/sqlite"
func Open(ctx context.Context, path string) (*Store, error) {
	if path == "" {
		return nil, ErrInvalid
	}
	pool, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	pool.SetMaxOpenConns(1)
	db, err := cask.New(pool, cask.Config{Dialect: cask.SQLite})
	if err != nil {
		pool.Close()
		return nil, err
	}
	schema, err := fs.Sub(migrations, "migrations")
	if err == nil {
		err = db.Migrate(ctx, schema)
	}
	s := &Store{db: db}
	if err == nil {
		err = s.Rebuild(ctx)
	}
	if err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the database. cask.New leaves the pool to its caller, so
// Close closes the pool Open opened.
func (s *Store) Close() error { return s.db.Pool().Close() }

func valid(v string) bool { return strings.TrimSpace(v) != "" && utf8.ValidString(v) }
func hash(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// Namespace returns the storage identifier used by Inspect.
func (sc Scope) Namespace() (string, error) {
	if !valid(sc.App) || !valid(sc.ID) || (sc.Kind != Personal && sc.Kind != Agent && sc.Kind != Project) {
		return "", ErrInvalid
	}
	return "amber/" + hash(sc), nil
}

// Remember treats a second distinct source for an existing key as a candidate.
func (s *Store) Remember(ctx context.Context, sc Scope, f Fact) (int64, error) {
	return s.write(ctx, sc, f, 0)
}

// Correct writes f at f.Key when the stored version equals expected, which
// also confirms a pending alternative recorded from the same Source, and
// returns the new version. A stale expected version returns ErrConflict.
func (s *Store) Correct(ctx context.Context, sc Scope, f Fact, expected int64) (int64, error) {
	if expected <= 0 {
		return 0, ErrInvalid
	}
	return s.write(ctx, sc, f, expected)
}

func (s *Store) write(ctx context.Context, sc Scope, f Fact, expected int64) (int64, error) {
	ns, err := sc.Namespace()
	if err != nil {
		return 0, err
	}
	if _, err := document(ns, f, 1); err != nil {
		return 0, err
	}
	body, err := json.Marshal(f)
	if err != nil {
		return 0, ErrInvalid
	}
	digest := sha256.Sum256(body)
	s.mu.RLock()
	defer s.mu.RUnlock()
	part := s.partition(ns)
	part.Lock()
	defer part.Unlock()
	var v int64
	var pending, changed bool
	err = s.db.Tx(ctx, func(ctx context.Context) error {
		type current struct {
			Version int64
			Deleted bool
		}
		fact, err := s.db.Get[current](ctx, "SELECT version,data IS NULL AS deleted FROM facts WHERE scope=@scope AND name=@name", cask.Args{"scope": ns, "name": f.Key})
		if err != nil && !errors.Is(err, cask.ErrNotFound) {
			return err
		}
		if fact.Deleted {
			return ErrForgotten
		}
		v = fact.Version
		type event struct {
			Digest  []byte
			Version int64
			Pending bool
		}
		seen, err := s.db.Get[event](ctx, "SELECT digest,version,candidate IS NOT NULL AS pending FROM events WHERE scope=@scope AND source=@source", cask.Args{"scope": ns, "source": f.Source})
		if err == nil {
			if !slices.Equal(seen.Digest, digest[:]) {
				return ErrConflict
			}
			if !seen.Pending || expected == 0 {
				v, pending = seen.Version, seen.Pending
				return nil
			}
		} else if !errors.Is(err, cask.ErrNotFound) {
			return err
		}
		pending = expected == 0 && v > 0
		if !pending && v != expected {
			return ErrConflict
		}
		var candidate []byte
		if pending {
			candidate = body
		} else {
			v++
			_, err = s.db.Exec(ctx, `INSERT INTO facts VALUES(@scope,@name,@version,@data) ON CONFLICT(scope,name) DO UPDATE SET version=excluded.version,data=excluded.data`,
				cask.Args{"scope": ns, "name": f.Key, "version": v, "data": body})
			if err != nil {
				return err
			}
			changed = true
		}
		_, err = s.db.Exec(ctx, `INSERT INTO events VALUES(@scope,@source,@name,@digest,@version,@candidate) ON CONFLICT(scope,source) DO UPDATE SET version=excluded.version,candidate=excluded.candidate`,
			cask.Args{"scope": ns, "source": f.Source, "name": f.Key, "digest": digest[:], "version": v, "candidate": candidate})
		return err
	})
	if err != nil {
		return 0, err
	}
	if pending {
		return v, ErrPending
	}
	if changed {
		part.mark(ns, f.Key)
	}
	return v, nil
}

// Forget removes content and pending alternatives in one transaction. The key stays reserved.
func (s *Store) Forget(ctx context.Context, sc Scope, key string, expected int64) error {
	ns, err := sc.Namespace()
	if err != nil || !valid(key) || expected <= 0 {
		return ErrInvalid
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	part := s.partition(ns)
	part.Lock()
	defer part.Unlock()
	err = s.db.Tx(ctx, func(ctx context.Context) error {
		r, err := s.db.Exec(ctx, "UPDATE facts SET data=NULL,version=version+1 WHERE scope=@scope AND name=@name AND version=@version AND data IS NOT NULL",
			cask.Args{"scope": ns, "name": key, "version": expected})
		if err != nil {
			return err
		}
		n, err := r.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrConflict
		}
		_, err = s.db.Exec(ctx, "UPDATE events SET candidate=NULL WHERE scope=@scope AND name=@name", cask.Args{"scope": ns, "name": key})
		return err
	})
	if err == nil {
		part.mark(ns, key)
		// Logical deletion is durable. Retry any failed index cleanup on read.
		if _, e := s.index.Delete(context.WithoutCancel(ctx), ns, hash(key)); e == nil {
			delete(part.dirty[ns], key)
			if len(part.dirty[ns]) == 0 {
				delete(part.dirty, ns)
			}
		}
	}
	return err
}
