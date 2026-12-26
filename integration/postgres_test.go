//go:build integration

package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/amber"
	"github.com/luminyra/cask"
	"github.com/luminyra/lore"
)

var team = amber.Scope{App: "app", Kind: amber.Project, ID: "p"}

// stores returns two stores with pools of their own on the same tables, as
// two processes have them.
func stores(t *testing.T, o amber.Options) (a, b *amber.Store) {
	t.Helper()
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set POSTGRES_DSN or run make integration")
	}
	schema := strings.ToLower(t.Name())
	o.Prefix = schema + ".amber_"
	var out [2]*amber.Store
	for i := range out {
		pool, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { pool.Close() })
		db, err := cask.New(pool, cask.Config{Dialect: cask.Postgres})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec("CREATE SCHEMA IF NOT EXISTS " + schema); err != nil {
			t.Fatal(err)
		}
		if out[i], err = amber.New(db, o); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := out[i].CreateTables(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
	}
	return out[0], out[1]
}

func fact(key, source, text string) amber.Fact {
	return amber.Fact{Key: key, Source: source, Text: text, Visible: []string{"u"}}
}

func find(t *testing.T, s *amber.Store, text string, n int) {
	t.Helper()
	hits, err := s.Search(t.Context(), amber.Query{Scopes: []amber.Scope{team}, Principal: "u", Text: text})
	if err != nil || len(hits) != n {
		t.Fatal(text, hits, err, n)
	}
}

func TestLifecycle(t *testing.T) {
	ctx := t.Context()
	a, b := stores(t, amber.Options{})
	if v, err := a.Remember(ctx, team, fact("db", "1", "项目的数据库用 MySQL")); err != nil || v != 1 {
		t.Fatal(v, err)
	}
	find(t, b, "应该用什么数据库？", 1)
	if v, err := b.Remember(ctx, team, fact("db", "2", "数据库改用 PostgreSQL")); v != 1 || !errors.Is(err, amber.ErrPending) {
		t.Fatal(v, err)
	}
	cs, err := a.Candidates(ctx, team)
	if err != nil || len(cs) != 1 || cs[0].Current != 1 {
		t.Fatal(cs, err)
	}
	if v, err := a.Accept(ctx, team, cs[0].Source, 1); err != nil || v != 2 {
		t.Fatal(v, err)
	}
	find(t, b, "PostgreSQL", 1)
	find(t, b, "MySQL", 0)
	if h, err := b.History(ctx, team, "db"); err != nil || len(h) != 2 {
		t.Fatal(h, err)
	}
	if _, err := b.Propose(ctx, team, fact("db", "3", "SQLite")); !errors.Is(err, amber.ErrPending) {
		t.Fatal(err)
	}
	if err := a.Reject(ctx, team, "3"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Propose(ctx, team, fact("db", "4", "SQLite")); !errors.Is(err, amber.ErrRejected) {
		t.Fatal(err)
	}
	if err := b.Forget(ctx, team, "db", 2); err != nil {
		t.Fatal(err)
	}
	find(t, a, "PostgreSQL", 0)
	gone := fact("old", "5", "PostgreSQL 9")
	gone.Expires = time.Now().Add(-time.Hour)
	if _, err := a.Remember(ctx, team, gone); err != nil {
		t.Fatal(err)
	}
	if n, err := b.Purge(ctx); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err := a.Remember(ctx, team, fact("new", "6", "PostgreSQL 18")); err != nil {
		t.Fatal(err)
	}
	find(t, b, "PostgreSQL", 1)
	if err := a.DeleteScope(ctx, team); err != nil {
		t.Fatal(err)
	}
	find(t, b, "PostgreSQL", 0)
	if bad, err := a.Inspect(ctx); err != nil || len(bad) != 0 {
		t.Fatal(bad, err)
	}
}

func TestVectors(t *testing.T) {
	calls := 0
	a, b := stores(t, amber.Options{Model: "m", Embedder: lore.EmbedFunc(func(_ context.Context, texts []string) ([][]float32, error) {
		calls += len(texts)
		out := make([][]float32, len(texts))
		for i := range out {
			out[i] = []float32{1, 2}
		}
		return out, nil
	})})
	if _, err := a.Remember(t.Context(), team, fact("tea", "1", "green tea")); err != nil {
		t.Fatal(err)
	}
	find(t, a, "something to drink", 1)
	find(t, b, "something to drink", 1)
	if calls != 3 {
		t.Fatal("the vector was not shared:", calls)
	}
}

// TestConcurrentWriters checks that a reader misses no change while several
// writers commit.
func TestConcurrentWriters(t *testing.T) {
	a, b := stores(t, amber.Options{})
	const writers, facts = 8, 25
	errc := make(chan error, writers)
	for w := range writers {
		go func() {
			s := []*amber.Store{a, b}[w%2]
			for n := range facts {
				k := fmt.Sprintf("k%d-%d", w, n)
				if _, err := s.Remember(context.Background(), team, fact(k, k, "parallel")); err != nil {
					errc <- err
					return
				}
				if _, err := s.List(context.Background(), team, "u"); err != nil {
					errc <- err
					return
				}
			}
			errc <- nil
		}()
	}
	for range writers {
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range []*amber.Store{a, b} {
		if l, err := s.List(t.Context(), team, "u"); err != nil || len(l) != writers*facts {
			t.Fatal(len(l), err)
		}
	}
}

// TestCrowd has writers and readers in two processes at once: every fact
// arrives once, limits hold, and nobody waits for ever.
func TestCrowd(t *testing.T) {
	a, b := stores(t, amber.Options{MaxFacts: 25})
	shared := amber.Scope{App: "app", Kind: amber.Project, ID: "crowd"}
	var wg sync.WaitGroup
	var stored atomic.Int64
	for i := range 40 {
		s := []*amber.Store{a, b}[i%2]
		wg.Go(func() {
			own := amber.Scope{App: "app", Kind: amber.Personal, ID: fmt.Sprint("u", i%10)}
			switch _, err := s.Remember(t.Context(), shared, fact(fmt.Sprint("k", i), fmt.Sprint("s", i), "a shared fact")); {
			case err == nil:
				stored.Add(1)
			case !errors.Is(err, amber.ErrFull):
				t.Error(err)
			}
			for range 5 {
				// Scopes in either order.
				scopes := []amber.Scope{shared, own}
				if i%3 == 0 {
					scopes = []amber.Scope{own, shared}
				}
				if _, err := s.Snapshot(t.Context(), "u", scopes...); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	for _, s := range []*amber.Store{a, b} {
		n, err := s.Snapshot(t.Context(), "u", shared)
		if err != nil || len(n.List(shared)) != 25 || stored.Load() != 25 {
			t.Fatal(stored.Load(), err)
		}
	}
}
