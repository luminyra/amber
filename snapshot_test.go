package amber

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/luminyra/cask"
)

func TestSnapshot(t *testing.T) {
	pool, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "a.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	pool.SetMaxOpenConns(1)
	statements := 0
	db, err := cask.New(pool, cask.Config{Dialect: cask.SQLite, Hook: func(ctx context.Context, _ cask.Statement) (context.Context, func(error)) {
		statements++
		return ctx, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(db, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateTables(t.Context()); err != nil {
		t.Fatal(err)
	}
	me, nobody := Scope{"app", Personal, "u"}, Scope{"app", Personal, "nobody"}
	put(t, s, team, "db", "decision", "The project uses PostgreSQL as its database.")
	put(t, s, team, "tests", "constraint", "Run the tests before a commit.")
	put(t, s, me, "editor", "preference", "Ann edits PostgreSQL functions in Vim.")
	if _, err := s.Remember(t.Context(), me, Fact{Key: "secret", Source: "x", Text: "PostgreSQL is not for her", Visible: []string{"other"}}); err != nil {
		t.Fatal(err)
	}

	statements = 0
	n, err := s.Snapshot(t.Context(), "u", team, me, nobody, team)
	if err != nil || statements != 1 {
		t.Fatal(statements, err)
	}
	// What comes later is not in it.
	put(t, s, team, "late", "decision", "PostgreSQL gets an upgrade.")
	statements = 0
	if l := n.List(team, "constraint"); len(l) != 1 || l[0].Key != "tests" {
		t.Fatal(l)
	}
	if l := n.List(team); len(l) != 2 || l[0].Scope != team {
		t.Fatal(l)
	}
	if l := n.List(me); len(l) != 1 || l[0].Scope != me {
		t.Fatal(l)
	}
	if l := append(n.List(nobody), n.List(Scope{"app", Agent, "a"})...); len(l) != 0 {
		t.Fatal(l)
	}
	for _, c := range []struct {
		q    Query
		want int
	}{
		{Query{Text: "PostgreSQL"}, 2},
		{Query{Text: "PostgreSQL", Principal: "u", Scopes: []Scope{me}}, 1},
		{Query{Text: "PostgreSQL", Scopes: []Scope{nobody}}, 0},
		{Query{Text: "PostgreSQL", Except: []string{"decision"}}, 1},
	} {
		if hits, err := n.Search(t.Context(), c.q); err != nil || len(hits) != c.want {
			t.Fatal(c.q, hits, err)
		}
	}
	if statements != 0 {
		t.Fatal("a snapshot read the database", statements)
	}
	if _, err := n.Search(t.Context(), Query{Text: "PostgreSQL", Principal: "other"}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := s.Snapshot(t.Context(), "u"); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := s.Snapshot(t.Context(), "u", Scope{}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func TestCandidatesOfScopes(t *testing.T) {
	s := open(t, ":memory:", Options{})
	other := Scope{"app", Personal, "u"}
	for i, sc := range []Scope{team, other, team} {
		f := Fact{Key: "k", Source: fmt.Sprint(i), Text: fmt.Sprint("text ", i), Visible: []string{"u"}}
		if _, err := s.Propose(t.Context(), sc, f); !errors.Is(err, ErrPending) {
			t.Fatal(err)
		}
	}
	l, err := s.Candidates(t.Context(), team, other)
	if err != nil || len(l) != 3 || l[0].Scope != team || l[1].Scope != other || l[2].Text != "text 2" {
		t.Fatal(l, err)
	}
	if l, err := s.Candidates(t.Context()); err != nil || len(l) != 0 {
		t.Fatal(l, err)
	}
}

func TestMaxFacts(t *testing.T) {
	ctx := t.Context()
	s := open(t, ":memory:", Options{MaxFacts: 2})
	f := func(key, source, text string) Fact {
		return Fact{Key: key, Source: source, Text: text, Visible: []string{"u"}}
	}
	put(t, s, team, "a", "", "one")
	put(t, s, team, "b", "", "two")
	if _, err := s.Remember(ctx, team, f("c", "3", "three")); !errors.Is(err, ErrFull) {
		t.Fatal(err)
	}
	put(t, s, Scope{"app", Project, "q"}, "c", "", "another scope has room")
	if v, err := s.Correct(ctx, team, f("a", "4", "uno"), 1); err != nil || v != 2 {
		t.Fatal(v, err)
	}
	// Candidates count by themselves.
	for i := range 3 {
		want := ErrPending
		if i == 2 {
			want = ErrFull
		}
		if _, err := s.Propose(ctx, team, f(fmt.Sprint("p", i), fmt.Sprint("p", i), "maybe")); !errors.Is(err, want) {
			t.Fatal(i, err)
		}
	}
	if _, err := s.Accept(ctx, team, "p0", 0); !errors.Is(err, ErrFull) {
		t.Fatal(err)
	}
	if err := s.Forget(ctx, team, "b", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Accept(ctx, team, "p0", 0); err != nil {
		t.Fatal(err)
	}
}

// gate is an embedder that waits to be let through.
type gate struct{ asked, open chan struct{} }

func (g gate) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	g.asked <- struct{}{}
	select {
	case <-g.open:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	out := make([][]float32, len(texts))
	for i := range out {
		out[i] = []float32{1, 1}
	}
	return out, nil
}

// TestSlowEmbedder: while vectors are made, others can list a scope, write to
// it and give up waiting; a fact that changes meanwhile gets a vector of its
// own.
func TestSlowEmbedder(t *testing.T) {
	g := gate{make(chan struct{}, 9), make(chan struct{})}
	s := open(t, ":memory:", Options{Embedder: g, Model: "m", OnError: func(error) {}})
	put(t, s, team, "a", "", "one")
	put(t, s, team, "b", "", "two")
	ended := make(chan error)
	go func() { _, err := s.Snapshot(t.Context(), "u", team); ended <- err }()
	<-g.asked
	if l, err := s.List(t.Context(), team, "u"); err != nil || len(l) != 2 {
		t.Fatal(l, err)
	}
	if _, err := s.Correct(t.Context(), team, Fact{Key: "a", Source: "new", Text: "uno", Visible: []string{"u"}}, 1); err != nil {
		t.Fatal(err)
	}
	if l, err := s.List(t.Context(), team, "u"); err != nil || l[0].Text != "uno" {
		t.Fatal(l, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := s.Snapshot(ctx, "u", team); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	g.open <- struct{}{}
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	go func() { _, err := s.Snapshot(t.Context(), "u", team); ended <- err }()
	<-g.asked
	g.open <- struct{}{}
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	n, err := s.db.Get[int](t.Context(), `SELECT COUNT(*) FROM amber_facts WHERE vector IS NOT NULL`)
	if err != nil || n != 2 || len(g.asked) != 0 {
		t.Fatal(n, err, len(g.asked))
	}
}
