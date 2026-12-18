package amber

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func Example() {
	ctx := context.Background()
	s, err := Open(ctx, ":memory:")
	if err != nil {
		panic(err)
	}
	defer s.Close()
	sc := Scope{"docs", Project, "db"}
	f := Fact{Key: "database", Source: "chat-1", Text: "项目使用 MySQL", Visible: []string{"alice", "bob"}}
	v, err := s.Remember(ctx, sc, f)
	if err != nil {
		panic(err)
	}
	f.Source, f.Text = "chat-2", "项目使用 PostgreSQL"
	v, err = s.Correct(ctx, sc, f, v)
	if err != nil {
		panic(err)
	}
	recall := func(user string) []Fragment {
		r, err := s.Recall(ctx, sc, user, "PostgreSQL", 100)
		if err != nil {
			panic(err)
		}
		return r
	}
	fmt.Println(recall("bob")[0].Text)
	f.Source, f.Visible = "chat-3", []string{"alice"}
	v, err = s.Correct(ctx, sc, f, v)
	if err != nil {
		panic(err)
	}
	fmt.Println(len(recall("bob")))
	if err = s.Forget(ctx, sc, f.Key, v); err != nil {
		panic(err)
	}
	if err = s.Rebuild(ctx); err != nil {
		panic(err)
	}
	fmt.Println(len(recall("alice")))
	// Output:
	// 项目使用 PostgreSQL
	// 0
	// 0
}

func TestCloseClosesPool(t *testing.T) {
	s, err := Open(context.Background(), filepath.Join(t.TempDir(), "facts.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.db.Pool().Ping(); err == nil {
		t.Fatal("pool still open after Close")
	}
}

func TestFacts(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "facts.db")
	open := func() *Store {
		s, err := Open(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open()
	sc := Scope{"app", Project, "one"}
	f := Fact{Key: "db", Source: "event1", Text: "项目使用 MySQL", Visible: []string{"alice", "bob"}}
	recall := func(scope Scope, user, query string, budget, n int) []Fragment {
		t.Helper()
		r, err := s.Recall(ctx, scope, user, query, budget)
		if err != nil || len(r) != n {
			t.Fatal(r, err, n)
		}
		return r
	}
	for range 2 {
		if v, err := s.Remember(ctx, sc, f); err != nil || v != 1 {
			t.Fatal(v, err)
		}
	}
	for _, other := range []Scope{{"other", Project, "one"}, {"app", Agent, "one"}, {"app", Personal, "one"}, {"app", Project, "two"}} {
		recall(other, "alice", "MySQL", 10, 0)
	}
	old := f
	f.Text = "项目使用 PostgreSQL"
	if _, err := s.Remember(ctx, sc, f); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	f.Source = "event2"
	if _, err := s.Remember(ctx, sc, f); !errors.Is(err, ErrPending) {
		t.Fatal(err)
	}
	recall(sc, "alice", "PostgreSQL", 50, 0)
	recall(sc, "bob", "MySQL", 50, 1)
	if v, err := s.Correct(ctx, sc, f, 1); err != nil || v != 2 {
		t.Fatal(v, err)
	}
	ns, _ := sc.Namespace()
	part := s.partition(ns)
	// Force an index lag and a stale candidate cache.
	delete(part.dirty, ns)
	recall(sc, "bob", "MySQL", 50, 0)
	clear(part.cache)
	recall(sc, "bob", "MySQL", 50, 0)
	if err := s.Rebuild(ctx); err != nil {
		t.Fatal(err)
	}
	r := recall(sc, "bob", "PostgreSQL", 2, 1)[0]
	if r.Text != "项目" || r.Source != "event2" || r.Version != 2 {
		t.Fatal(r)
	}
	f.Visible = []string{"alice"}
	ch := make(chan error, 2)
	for _, event := range []string{"e3", "e4"} {
		go func(in Fact) { in.Source = event; _, err := s.Correct(ctx, sc, in, 2); ch <- err }(f)
	}
	a, b := <-ch, <-ch
	if !((a == nil && errors.Is(b, ErrConflict)) || (b == nil && errors.Is(a, ErrConflict))) {
		t.Fatal(a, b)
	}
	delete(part.dirty, ns)
	recall(sc, "bob", "PostgreSQL", 100, 0)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	recall(sc, "bob", "PostgreSQL", 50, 0)
	recall(sc, "alice", "PostgreSQL", 50, 1)
	part = s.partition(ns)
	staleIndex, staleCache := s.index, part.cache
	if err := s.Rebuild(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Forget(ctx, sc, "db", 3); err != nil {
		t.Fatal(err)
	}
	if len(part.cache) != 0 {
		t.Fatal("retained deleted content")
	}
	s.index, part.cache = staleIndex, staleCache
	delete(part.dirty, ns)
	recall(sc, "alice", "PostgreSQL", 50, 0)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	defer s.Close()
	recall(sc, "alice", "PostgreSQL", 50, 0)
	if _, err := s.Remember(ctx, sc, old); !errors.Is(err, ErrForgotten) {
		t.Fatal(err)
	}
	f.Key, f.Source, f.Expires = "expired", "event5", time.Now().Add(-time.Second)
	if _, err := s.Remember(ctx, sc, f); err != nil {
		t.Fatal(err)
	}
	recall(sc, "alice", "PostgreSQL", 50, 0)
}
