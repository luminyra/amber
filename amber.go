// Package amber stores scoped facts in SQLite or PostgreSQL: what an agent
// remembers, with where it came from, who may see it, and its earlier
// versions.
package amber

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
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
	ErrNotFound  = errors.New("amber: no such fact or candidate")
	ErrRejected  = errors.New("amber: rejected before")
	ErrFull      = errors.New("amber: the scope holds as many facts as it may")
)

// Scope names whose facts a call reads or writes: the App, a Kind
// ([Personal], [Agent] or [Project]) and the owner's ID within that kind.
type Scope struct{ App, Kind, ID string }

// Fact is one remembered statement. Key identifies it within a Scope, Source
// names the event that produced it (a reused Source is rejected), Visible
// lists the principals that searches return it to, and a non-zero Expires
// hides it from them from that instant on.
type Fact struct {
	Key, Source, Text string
	Visible           []string
	Expires           time.Time
	// Kind is a label of the host's choosing, such as "decision", that
	// searches can filter by.
	Kind string `json:",omitempty"`
}

// Entry is a stored fact. Version is the value to pass to Correct or Forget.
type Entry struct {
	Scope Scope
	Fact
	Version int64
	// Updated is when this version was written. It is zero for facts that
	// amber before v0.4.0 stored.
	Updated time.Time
}

// Fragment is a fact returned by Recall, trimmed to the remaining budget.
// Version is the value to pass to Correct or Forget.
type Fragment struct {
	Scope             Scope
	Key, Source, Text string
	Version           int64
}

// Options configure a [Store].
type Options struct {
	// Prefix starts the names of the tables of a store from [New],
	// "amber_" by default, optionally with a schema, such as "agents.amber_".
	Prefix string
	// Embedder adds search by meaning. Nil searches by words alone.
	Embedder lore.Embedder
	// Model names the embedding model. Vectors are kept with their facts
	// and made again when the name changes. Required with an Embedder.
	Model string
	// MinSimilarity is the least cosine similarity for a fact that shares no
	// word with the query, 0.4 by default. The right value depends on the
	// embedding model.
	MinSimilarity float64
	// History is how many earlier versions of a fact to keep, 20 by default.
	// Negative keeps none.
	History int
	// MaxFacts is the most facts a scope may hold, and the most candidates.
	// Another new one is refused with ErrFull; changes to facts are not.
	// Expired facts count until Purge. Zero is no limit.
	MaxFacts int
	// Cache is roughly how many bytes of facts to hold in memory, 256 MiB by
	// default. The scopes that were not searched for longest go first.
	Cache int64
	// OnError is told when the Embedder fails. The search goes on by words.
	OnError func(error)
	// Now returns the current time. Nil is time.Now.
	Now func() time.Time
}

// Store holds facts in a database. Searches run on a copy of the scope in
// memory, which is brought up to date first, so a search sees what any
// process has written. It is safe for concurrent use. Create one with
// [Open] or [New].
type Store struct {
	db                               *cask.DB
	opts                             Options
	owned                            bool
	scopes, facts, events, revisions string

	mu    sync.Mutex
	views map[string]*view
	order *list.List // of *view, the last used first
	held  int64      // the sizes of all views
}

func newStore(db *cask.DB, prefix string, o Options) *Store {
	if o.MinSimilarity == 0 {
		o.MinSimilarity = 0.4
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.History == 0 {
		o.History = 20
	}
	if o.Cache <= 0 {
		o.Cache = 256 << 20
	}
	return &Store{db: db, opts: o, views: map[string]*view{}, order: list.New(),
		scopes: prefix + "scopes", facts: prefix + "facts", events: prefix + "events", revisions: prefix + "revisions"}
}

// Close closes the database if [Open] opened it. That of [New] belongs to
// the caller.
func (s *Store) Close() error {
	if !s.owned {
		return nil
	}
	return s.db.Pool().Close()
}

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

// check reports whether f can be stored, by the limits of a lore document.
func check(ns string, f Fact) error {
	if !valid(f.Key) || !valid(f.Source) || !valid(f.Text) || len(f.Visible) == 0 || len(f.Kind) > 64 || !utf8.ValidString(f.Kind) {
		return ErrInvalid
	}
	for _, reader := range f.Visible {
		if !valid(reader) || reader == lore.Public {
			return ErrInvalid
		}
	}
	// PostgreSQL text cannot hold a NUL.
	if strings.ContainsRune(f.Source, 0) || len(f.Source) > lore.MaxValueBytes {
		return ErrInvalid
	}
	d := lore.Document{Namespace: ns, ID: hash(f.Key), Text: f.Text, Access: f.Visible, Metadata: map[string]string{"key": f.Key}}
	if d.Validate() != nil {
		return ErrInvalid
	}
	return nil
}

// Remember stores a new fact and returns its version. A second distinct
// source for an existing key is kept as a candidate instead, and returns
// ErrPending with the current version.
func (s *Store) Remember(ctx context.Context, sc Scope, f Fact) (int64, error) {
	return s.write(ctx, sc, f, 0, remember)
}

// Correct writes f at f.Key when the stored version equals expected, which
// also confirms a pending alternative recorded from the same Source, and
// returns the new version. A stale expected version returns ErrConflict.
// [Store.History] keeps the version before.
func (s *Store) Correct(ctx context.Context, sc Scope, f Fact, expected int64) (int64, error) {
	if expected <= 0 {
		return 0, ErrInvalid
	}
	return s.write(ctx, sc, f, expected, correct)
}

type mode int

const (
	remember mode = iota // a new fact, or a candidate if the key exists
	correct              // the next version, also from a candidate
	propose              // a candidate in any case
)

// place is a scope in the database, at one change of it.
type place struct{ ID, Seq int64 }

// scopeID stands for the number of the scope called @scope in a statement.
func (s *Store) scopeID() string { return `(SELECT id FROM ` + s.scopes + ` WHERE name = @scope)` }

// sourceArgs adds the forms of a source to args: a digest, and the source
// itself, as amber kept it before v0.4.0.
func sourceArgs(source string, args cask.Args) cask.Args {
	h := sha256.Sum256([]byte(source))
	args["source"], args["raw"] = h[:16], []byte(source)
	return args
}

// encode returns f as it is stored, without what the row says already.
func encode(f Fact) ([]byte, error) {
	type stored struct {
		Source, Text string
		Visible      []string
		Expires      time.Time `json:",omitzero"`
		Kind         string    `json:",omitempty"`
	}
	return json.Marshal(stored{f.Source, f.Text, f.Visible, f.Expires, f.Kind})
}

// decode returns the fact called name from its stored form. Before v0.4.0
// that had the key too.
func decode(name string, data []byte) (Fact, bool) {
	var f Fact
	if json.Unmarshal(data, &f) != nil || f.Key != "" && f.Key != name {
		return Fact{}, false
	}
	f.Key = name
	return f, true
}

func expiry(f Fact) int64 {
	if f.Expires.IsZero() {
		return 0
	}
	return max(1, f.Expires.UnixMicro())
}

// lock counts a change of the scope and returns its number. It is the first
// statement of every writing transaction: it makes the writers of a scope
// wait for one another, so whoever sees a change sees all those before it.
func (s *Store) lock(ctx context.Context, ns string) (place, error) {
	return s.db.Get[place](ctx, `INSERT INTO `+s.scopes+` AS s (name, seq) VALUES (@scope, 1)
ON CONFLICT (name) DO UPDATE SET seq = s.seq + 1 RETURNING id, seq`, cask.Args{"scope": ns})
}

func (s *Store) write(ctx context.Context, sc Scope, f Fact, expected int64, m mode) (int64, error) {
	ns, err := sc.Namespace()
	if err != nil {
		return 0, err
	}
	if err := check(ns, f); err != nil {
		return 0, err
	}
	body, err := json.Marshal(f)
	if err != nil {
		return 0, ErrInvalid
	}
	digest := sha256.Sum256(body)
	data, err := encode(f)
	if err != nil {
		return 0, ErrInvalid
	}
	var v int64
	var pending bool
	err = s.db.Tx(ctx, func(ctx context.Context) error {
		at, err := s.lock(ctx, ns)
		if err != nil {
			return err
		}
		type current struct {
			Version int64
			Deleted bool
		}
		fact, err := s.db.Get[current](ctx, `SELECT version, data IS NULL AS deleted FROM `+s.facts+` WHERE scope = @scope AND name = @name`,
			cask.Args{"scope": at.ID, "name": f.Key})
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
		seen, err := s.db.Get[event](ctx, `SELECT digest, version, candidate IS NOT NULL AS pending FROM `+s.events+` WHERE scope = @scope AND source IN (@source, @raw)`,
			sourceArgs(f.Source, cask.Args{"scope": at.ID}))
		if err == nil {
			switch {
			case !slices.Equal(seen.Digest, digest[:]):
				return ErrConflict
			case seen.Version < 0: // see Reject
				return ErrRejected
			case !seen.Pending || m != correct:
				v, pending = seen.Version, seen.Pending
				return nil
			}
		} else if !errors.Is(err, cask.ErrNotFound) {
			return err
		}
		if m == propose {
			if known, err := s.proposed(ctx, at.ID, f, v); err != nil || known {
				pending = known
				return err
			}
		}
		pending = m == propose || m == remember && v > 0
		if !pending && v != expected {
			return ErrConflict
		}
		if pending || v == 0 {
			if err := s.room(ctx, at.ID, pending); err != nil {
				return err
			}
		}
		now := s.opts.Now().UnixMicro()
		var candidate []byte
		if pending {
			candidate = data
		} else {
			if v > 0 {
				if err := s.archive(ctx, at.ID, f.Key, v); err != nil {
					return err
				}
			}
			v++
			if _, err = s.db.Exec(ctx, `INSERT INTO `+s.facts+` (scope, name, version, data, changed, updated, expires) VALUES (@scope, @name, @version, @data, @changed, @updated, @expires)
ON CONFLICT (scope, name) DO UPDATE SET version = excluded.version, data = excluded.data, changed = excluded.changed, updated = excluded.updated, expires = excluded.expires, vector = NULL`,
				cask.Args{"scope": at.ID, "name": f.Key, "version": v, "data": data, "changed": at.Seq, "updated": now, "expires": expiry(f)}); err != nil {
				return err
			}
		}
		r, err := s.db.Exec(ctx, `UPDATE `+s.events+` SET version = @version, candidate = @candidate WHERE scope = @scope AND source IN (@source, @raw)`,
			sourceArgs(f.Source, cask.Args{"scope": at.ID, "version": v, "candidate": candidate}))
		if err != nil {
			return err
		}
		if n, err := r.RowsAffected(); err != nil || n > 0 {
			return err
		}
		args := sourceArgs(f.Source, cask.Args{"scope": at.ID, "name": f.Key, "digest": digest[:], "version": v, "candidate": candidate, "created": now})
		delete(args, "raw")
		_, err = s.db.Exec(ctx, `INSERT INTO `+s.events+` (scope, source, name, digest, version, candidate, created) VALUES (@scope, @source, @name, @digest, @version, @candidate, @created)`, args)
		return err
	})
	if err != nil {
		return 0, err
	}
	if pending {
		return v, ErrPending
	}
	return v, nil
}

// room fails with ErrFull when the scope can take no other fact, or no other
// candidate. Its writers wait for one another, so the count holds.
func (s *Store) room(ctx context.Context, scope int64, candidate bool) error {
	if s.opts.MaxFacts <= 0 {
		return nil
	}
	from := s.facts + ` WHERE scope = @scope AND data IS NOT NULL`
	if candidate {
		from = s.events + ` WHERE scope = @scope AND candidate IS NOT NULL`
	}
	n, err := s.db.Get[int](ctx, `SELECT COUNT(*) FROM `+from, cask.Args{"scope": scope})
	if err == nil && n >= s.opts.MaxFacts {
		err = ErrFull
	}
	return err
}

// archive copies the current version of a fact to its history, and drops the
// versions that are too many.
func (s *Store) archive(ctx context.Context, scope int64, name string, version int64) error {
	args := cask.Args{"scope": scope, "name": name}
	if s.opts.History > 0 {
		if _, err := s.db.Exec(ctx, `INSERT INTO `+s.revisions+` (scope, name, version, data, updated)
SELECT scope, name, version, data, updated FROM `+s.facts+` WHERE scope = @scope AND name = @name`, args); err != nil {
			return err
		}
	}
	args["last"] = version - int64(max(s.opts.History, 0))
	_, err := s.db.Exec(ctx, `DELETE FROM `+s.revisions+` WHERE scope = @scope AND name = @name AND version <= @last`, args)
	return err
}

// Forget removes a fact, its history, its vector and its candidates in one
// transaction. The key stays reserved.
func (s *Store) Forget(ctx context.Context, sc Scope, key string, expected int64) error {
	ns, err := sc.Namespace()
	if err != nil || !valid(key) || expected <= 0 {
		return ErrInvalid
	}
	err = s.db.Tx(ctx, func(ctx context.Context) error {
		at, err := s.lock(ctx, ns)
		if err != nil {
			return err
		}
		r, err := s.db.Exec(ctx, `UPDATE `+s.facts+` SET data = NULL, vector = NULL, expires = 0, version = version + 1, changed = @changed, updated = @updated
WHERE scope = @scope AND name = @name AND version = @version AND data IS NOT NULL`,
			cask.Args{"scope": at.ID, "name": key, "version": expected, "changed": at.Seq, "updated": s.opts.Now().UnixMicro()})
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
		args := cask.Args{"scope": at.ID, "name": key}
		if _, err = s.db.Exec(ctx, `UPDATE `+s.events+` SET candidate = NULL WHERE scope = @scope AND name = @name AND candidate IS NOT NULL`, args); err != nil {
			return err
		}
		_, err = s.db.Exec(ctx, `DELETE FROM `+s.revisions+` WHERE scope = @scope AND name = @name`, args)
		return err
	})
	if err == nil {
		// Drop the text from this process's memory too. Others drop it when
		// they next search the scope, before they answer.
		s.dropView(ns)
	}
	return err
}
