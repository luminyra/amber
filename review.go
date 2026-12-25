package amber

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/luminyra/cask"
)

// Candidate is a fact that waits for a decision: a second source for a key
// that Remember found taken, or a fact from Propose.
type Candidate struct {
	Scope Scope
	Fact
	// Current is the version of the stored fact with this key now, to pass
	// to Accept. It is 0 when there is none.
	Current int64
	// Created is when the candidate was recorded.
	Created time.Time
}

// Propose records f as a candidate, whether or not its key is taken, and
// returns ErrPending with the current version, 0 for a new key. Searches do
// not find it until Accept. A candidate with the same key and text is not
// recorded twice. After a candidate for a key was rejected, more are refused
// with ErrRejected until the fact changes.
func (s *Store) Propose(ctx context.Context, sc Scope, f Fact) (int64, error) {
	return s.write(ctx, sc, f, 0, propose)
}

// proposed reports whether a candidate says what f says already, and fails
// with ErrRejected when one for its key was rejected while the fact was at
// version current, as it is now.
func (s *Store) proposed(ctx context.Context, ns string, f Fact, current int64) (bool, error) {
	type event struct {
		Version   int64
		Candidate []byte
	}
	events, err := s.db.List[event](ctx, `SELECT version, candidate FROM `+s.events+` WHERE scope = @scope AND name = @name AND (candidate IS NOT NULL OR version = @rejected)`,
		cask.Args{"scope": ns, "name": f.Key, "rejected": -1 - current})
	if err != nil {
		return false, err
	}
	known := false
	for _, e := range events {
		if e.Version < 0 {
			return false, ErrRejected
		}
		var c Fact
		known = known || json.Unmarshal(e.Candidate, &c) == nil && c.Text == f.Text && c.Kind == f.Kind
	}
	return known, nil
}

// Candidates returns what waits for a decision in a scope, oldest first. It
// is for the host: it does not check who may see them.
func (s *Store) Candidates(ctx context.Context, sc Scope) ([]Candidate, error) {
	ns, err := sc.Namespace()
	if err != nil {
		return nil, err
	}
	type event struct {
		Candidate []byte
		Created   int64
		Current   int64
	}
	var out []Candidate
	for e, err := range s.db.All[event](ctx, `SELECT e.candidate, e.created, COALESCE(f.version, 0) AS current FROM `+s.events+` e
LEFT JOIN `+s.facts+` f ON f.scope = e.scope AND f.name = e.name
WHERE e.scope = @scope AND e.candidate IS NOT NULL ORDER BY e.created, e.source`, cask.Args{"scope": ns}) {
		if err != nil {
			return nil, err
		}
		c := Candidate{Scope: sc, Current: e.Current, Created: when(e.Created)}
		if json.Unmarshal(e.Candidate, &c.Fact) == nil {
			out = append(out, c)
		}
	}
	return out, nil
}

// Accept makes the candidate from source the current fact and returns its
// version. expected is the version it replaces, as the reviewer saw it in
// Candidate.Current; if the fact changed since, Accept returns ErrConflict.
func (s *Store) Accept(ctx context.Context, sc Scope, source string, expected int64) (int64, error) {
	ns, err := sc.Namespace()
	if err != nil || expected < 0 {
		return 0, ErrInvalid
	}
	body, err := s.db.Get[[]byte](ctx, `SELECT candidate FROM `+s.events+` WHERE scope = @scope AND source = @source AND candidate IS NOT NULL`,
		cask.Args{"scope": ns, "source": source})
	if errors.Is(err, cask.ErrNotFound) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	var f Fact
	if err := json.Unmarshal(body, &f); err != nil {
		return 0, ErrInvalid
	}
	return s.write(ctx, sc, f, expected, correct)
}

// Reject drops the candidate from source. Its event keeps the version of the
// fact it was rejected against, v, as -1-v.
func (s *Store) Reject(ctx context.Context, sc Scope, source string) error {
	ns, err := sc.Namespace()
	if err != nil {
		return err
	}
	r, err := s.db.Exec(ctx, `UPDATE `+s.events+` SET candidate = NULL,
version = -1 - COALESCE((SELECT f.version FROM `+s.facts+` f WHERE f.scope = `+s.events+`.scope AND f.name = `+s.events+`.name), 0)
WHERE scope = @scope AND source = @source AND candidate IS NOT NULL`, cask.Args{"scope": ns, "source": source})
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err == nil && n == 0 {
		err = ErrNotFound
	}
	return err
}

type factRow struct {
	Version int64
	Data    []byte
	Updated int64
}

func (r factRow) entry(sc Scope) (Entry, bool) {
	e := Entry{Scope: sc, Version: r.Version, Updated: when(r.Updated)}
	return e, json.Unmarshal(r.Data, &e.Fact) == nil
}

func when(micros int64) time.Time {
	if micros == 0 {
		return time.Time{}
	}
	return time.UnixMicro(micros).UTC()
}

// Get returns the current fact with key, expired or not. It is for the
// host: it does not check who may see it.
func (s *Store) Get(ctx context.Context, sc Scope, key string) (Entry, error) {
	ns, err := sc.Namespace()
	if err != nil {
		return Entry{}, err
	}
	r, err := s.db.Get[factRow](ctx, `SELECT version, data, updated FROM `+s.facts+` WHERE scope = @scope AND name = @name AND data IS NOT NULL`,
		cask.Args{"scope": ns, "name": key})
	if errors.Is(err, cask.ErrNotFound) {
		return Entry{}, ErrNotFound
	}
	if err != nil {
		return Entry{}, err
	}
	e, ok := r.entry(sc)
	if !ok {
		return Entry{}, ErrInvalid
	}
	return e, nil
}

// History returns the versions of a fact, newest first. To go back to one,
// pass its text to Correct with a new source. Forget removes the history.
func (s *Store) History(ctx context.Context, sc Scope, key string) ([]Entry, error) {
	ns, err := sc.Namespace()
	if err != nil {
		return nil, err
	}
	rows, err := s.db.List[factRow](ctx, `SELECT version, data, updated FROM `+s.revisions+` WHERE scope = @scope AND name = @name ORDER BY version DESC`,
		cask.Args{"scope": ns, "name": key})
	if err != nil {
		return nil, err
	}
	var out []Entry
	for _, r := range rows {
		if e, ok := r.entry(sc); ok {
			out = append(out, e)
		}
	}
	return out, nil
}

// List returns the facts of a scope that principal may see and that have
// not expired, newest first, of the given kinds or of all.
func (s *Store) List(ctx context.Context, sc Scope, principal string, kinds ...string) ([]Entry, error) {
	if !valid(principal) {
		return nil, ErrInvalid
	}
	items, err := s.visible(ctx, sc, principal, kinds, nil, false)
	if err != nil {
		return nil, err
	}
	out := make([]Entry, len(items))
	for i, it := range items {
		out[i] = it.Entry
	}
	slices.SortFunc(out, newest)
	return out, nil
}

// InvalidRecord identifies quarantined rows without returning their text.
type InvalidRecord struct {
	Namespace, Key string
	Version        int64
	Pending        bool
}

// Inspect scans facts and candidates for rows that searches leave out
// because they are malformed. It changes nothing.
func (s *Store) Inspect(ctx context.Context) ([]InvalidRecord, error) {
	type entry struct {
		Scope, Name string
		Version     int64
		Data        []byte
		Pending     bool
	}
	var out []InvalidRecord
	for x, err := range s.db.All[entry](ctx, `SELECT scope, name, version, data, FALSE AS pending FROM `+s.facts+` WHERE data IS NOT NULL
UNION ALL SELECT scope, name, version, candidate, TRUE FROM `+s.events+` WHERE candidate IS NOT NULL`) {
		if err != nil {
			return nil, err
		}
		var f Fact
		if json.Unmarshal(x.Data, &f) != nil || check(x.Scope, f) != nil || x.Name != f.Key {
			out = append(out, InvalidRecord{x.Scope, x.Name, x.Version, x.Pending})
		}
	}
	return out, nil
}
