package amber

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/lore"
)

func open(t *testing.T, path string, o Options) *Store {
	t.Helper()
	s, err := OpenWith(t.Context(), path, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func keys(hits []Hit) []string {
	var out []string
	for _, h := range hits {
		out = append(out, h.Key)
	}
	return out
}

var team = Scope{"app", Project, "p"}

func put(t *testing.T, s *Store, sc Scope, key, kind, text string) int64 {
	t.Helper()
	v, err := s.Remember(t.Context(), sc, Fact{Key: key, Source: "s-" + key, Text: text, Kind: kind, Visible: []string{"u"}})
	if err != nil {
		t.Fatal(key, err)
	}
	return v
}

func TestSearchQuestions(t *testing.T) {
	s := open(t, ":memory:", Options{})
	put(t, s, team, "db", "decision", "The project uses PostgreSQL as its database.")
	put(t, s, team, "deploy", "fact", "Releases go out on Tuesdays with make release.")
	put(t, s, team, "zh-db", "decision", "项目的数据库用 PostgreSQL")
	put(t, s, team, "zh-test", "constraint", "提交之前必须运行全部测试")
	for q, want := range map[string][]string{
		"which database should I use for the new service?": {"db"},
		"新服务应该用什么数据库？":                                     {"zh-db"},
		"帮我提交一下，测试要跑吗":                                     {"zh-test"},
		"how do we do releases here":                       {"deploy"},
		"what is the weather in Oslo":                      nil,
		"我们应该怎么做":                                          nil,
	} {
		hits, err := s.Search(t.Context(), Query{Scopes: []Scope{team}, Principal: "u", Text: q})
		if err != nil || !slices.Equal(keys(hits), want) {
			t.Errorf("%s: %v %v, want %v", q, keys(hits), err, want)
		}
	}
}

func TestSearchFilters(t *testing.T) {
	s := open(t, ":memory:", Options{})
	me := Scope{"app", Personal, "u"}
	put(t, s, team, "a", "decision", "tabs in Go code")
	put(t, s, me, "b", "preference", "likes tabs")
	put(t, s, team, "c", "handoff", "tabs migration half done, "+strings.Repeat("x", 100))
	q := Query{Scopes: []Scope{team, me}, Principal: "u", Text: "tabs"}
	check := func(want ...string) {
		t.Helper()
		hits, err := s.Search(t.Context(), q)
		got := keys(hits)
		slices.Sort(got)
		if err != nil || !slices.Equal(got, want) {
			t.Fatal(got, err, want)
		}
	}
	check("a", "b", "c")
	q.Except = []string{"handoff"}
	check("a", "b")
	q.Except, q.Kinds = nil, []string{"preference"}
	check("b")
	q.Kinds, q.Budget = nil, 30
	check("a", "b") // c is left out, not cut
	q.Budget, q.Limit = 0, 1
	if hits, _ := s.Search(t.Context(), q); len(hits) != 1 {
		t.Fatal(hits)
	}
	q.Limit, q.Principal = 0, "stranger"
	check()
	for _, bad := range []Query{{}, {Scopes: []Scope{team}, Text: "x"}, {Scopes: []Scope{team}, Principal: "u"},
		{Scopes: []Scope{team}, Principal: lore.Public, Text: "x"}, {Scopes: []Scope{{}}, Principal: "u", Text: "x"}} {
		if _, err := s.Search(t.Context(), bad); !errors.Is(err, ErrInvalid) {
			t.Error(bad, err)
		}
	}
	list, err := s.List(t.Context(), team, "u", "decision")
	if err != nil || len(list) != 1 || list[0].Key != "a" || list[0].Updated.IsZero() {
		t.Fatal(list, err)
	}
}

// TestTwoStores checks that stores on one file, as two processes have them,
// see each other's changes, also while both write.
func TestTwoStores(t *testing.T) {
	path := filepath.Join(t.TempDir(), "facts.db")
	a, b := open(t, path, Options{}), open(t, path, Options{})
	find := func(s *Store, n int) {
		t.Helper()
		if r, err := s.Recall(t.Context(), team, "u", "PostgreSQL", 100); err != nil || len(r) != n {
			t.Fatal(r, err, n)
		}
	}
	find(b, 0)
	v := put(t, a, team, "db", "", "PostgreSQL")
	find(b, 1)
	if v, err := b.Correct(t.Context(), team, Fact{Key: "db", Source: "2", Text: "MySQL", Visible: []string{"u"}}, v); err != nil || v != 2 {
		t.Fatal(v, err)
	}
	find(a, 0)
	put(t, b, team, "db2", "", "PostgreSQL 18")
	find(a, 1)
	if err := b.Forget(t.Context(), team, "db2", 1); err != nil {
		t.Fatal(err)
	}
	find(a, 0)

	errc := make(chan error, 2)
	for i, s := range []*Store{a, b} {
		go func() {
			for n := range 25 {
				k := fmt.Sprintf("k%d-%d", i, n)
				if _, err := s.Remember(context.Background(), team, Fact{Key: k, Source: k, Text: "parallel fact", Visible: []string{"u"}}); err != nil {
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
	for range 2 {
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range []*Store{a, b} {
		if l, err := s.List(t.Context(), team, "u"); err != nil || len(l) != 51 {
			t.Fatal(len(l), err)
		}
	}
}

func TestReview(t *testing.T) {
	ctx := t.Context()
	s := open(t, ":memory:", Options{})
	f := Fact{Key: "db", Source: "p1", Text: "PostgreSQL", Visible: []string{"u"}}
	if v, err := s.Propose(ctx, team, f); v != 0 || !errors.Is(err, ErrPending) {
		t.Fatal(v, err)
	}
	f.Source = "p2" // The same said twice is one candidate.
	if _, err := s.Propose(ctx, team, f); !errors.Is(err, ErrPending) {
		t.Fatal(err)
	}
	if l, _ := s.List(ctx, team, "u"); len(l) != 0 {
		t.Fatal("found a candidate", l)
	}
	cs, err := s.Candidates(ctx, team)
	if err != nil || len(cs) != 1 || cs[0].Current != 0 || cs[0].Text != "PostgreSQL" || cs[0].Created.IsZero() {
		t.Fatal(cs, err)
	}
	if _, err := s.Accept(ctx, team, "p1", 4); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if v, err := s.Accept(ctx, team, "p1", 0); err != nil || v != 1 {
		t.Fatal(v, err)
	}
	if _, err := s.Accept(ctx, team, "p1", 1); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}

	f.Source, f.Text = "p3", "MySQL"
	if v, err := s.Propose(ctx, team, f); v != 1 || !errors.Is(err, ErrPending) {
		t.Fatal(v, err)
	}
	if err := s.Reject(ctx, team, "p3"); err != nil {
		t.Fatal(err)
	}
	if err := s.Reject(ctx, team, "p3"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	for _, source := range []string{"p3", "p4"} {
		f.Source = source
		if _, err := s.Propose(ctx, team, f); !errors.Is(err, ErrRejected) {
			t.Fatal(source, err)
		}
	}
	// Once the fact changed, there may be news about it.
	f.Source, f.Text = "c1", "PostgreSQL 18"
	if v, err := s.Correct(ctx, team, f, 1); err != nil || v != 2 {
		t.Fatal(v, err)
	}
	f.Source, f.Text = "p5", "MySQL"
	if v, err := s.Propose(ctx, team, f); v != 2 || !errors.Is(err, ErrPending) {
		t.Fatal(v, err)
	}
}

func TestHistory(t *testing.T) {
	ctx := t.Context()
	s := open(t, ":memory:", Options{})
	v := put(t, s, team, "db", "", "MySQL")
	if _, err := s.Correct(ctx, team, Fact{Key: "db", Source: "2", Text: "PostgreSQL", Visible: []string{"u"}}, v); err != nil {
		t.Fatal(err)
	}
	h, err := s.History(ctx, team, "db")
	if err != nil || len(h) != 2 || h[0].Text != "PostgreSQL" || h[1].Text != "MySQL" || h[1].Source != "s-db" {
		t.Fatal(h, err)
	}
	if e, err := s.Get(ctx, team, "db"); err != nil || e.Version != 2 || e.Text != "PostgreSQL" {
		t.Fatal(e, err)
	}
	if err := s.Forget(ctx, team, "db", 2); err != nil {
		t.Fatal(err)
	}
	if h, err := s.History(ctx, team, "db"); err != nil || len(h) != 0 {
		t.Fatal("history outlived the fact", h, err)
	}
	if _, err := s.Get(ctx, team, "db"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

// meaning is an embedder that knows two topics.
type meaning struct {
	calls int
	err   error
}

func (m *meaning) Embed(_ context.Context, texts []string) ([][]float32, error) {
	m.calls += len(texts)
	if m.err != nil {
		return nil, m.err
	}
	out := make([][]float32, len(texts))
	for i, t := range texts {
		if strings.Contains(t, "tea") || strings.Contains(t, "drink") {
			out[i] = []float32{3, 0.1}
		} else {
			out[i] = []float32{0.1, 3}
		}
	}
	return out, nil
}

func TestEmbedder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "facts.db")
	m := &meaning{}
	var reported error
	o := Options{Embedder: m, Model: "m1", OnError: func(err error) { reported = err }}
	s := open(t, path, o)
	put(t, s, team, "tea", "", "prefers green tea")
	put(t, s, team, "ci", "", "the pipeline runs on arm64")
	q := Query{Scopes: []Scope{team}, Principal: "u", Text: "something to drink"}
	search := func(s *Store, calls int, want ...string) {
		t.Helper()
		m.calls = 0
		hits, err := s.Search(t.Context(), q)
		if err != nil || !slices.Equal(keys(hits), want) || m.calls != calls {
			t.Fatal(keys(hits), err, m.calls)
		}
	}
	search(s, 3, "tea")
	search(s, 1, "tea")
	search(open(t, path, o), 1, "tea") // The vectors are in the database.
	o.Model = "m2"
	search(open(t, path, o), 3, "tea")

	m.err = errors.New("down")
	q.Text = "arm64"
	search(s, 1, "ci") // Words still work.
	if reported == nil {
		t.Fatal("failure not reported")
	}
}

// TestUpgrade opens a database of amber v0.3.0.
func TestUpgrade(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "old.db")
	pool, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	db, err := cask.New(pool, cask.Config{Dialect: cask.SQLite})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	first, err := migrations.ReadFile("migrations/0001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "0001_init.sql"), first, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx, os.DirFS(dir)); err != nil {
		t.Fatal(err)
	}
	ns, _ := team.Namespace()
	if _, err := pool.Exec(`INSERT INTO facts VALUES (?, 'db', 3, ?), (?, 'gone', 2, NULL)`, ns,
		`{"Key":"db","Source":"s","Text":"PostgreSQL","Visible":["u"],"Expires":"0001-01-01T00:00:00Z"}`, ns); err != nil {
		t.Fatal(err)
	}
	pool.Close()

	s := open(t, path, Options{})
	if r, err := s.Recall(ctx, team, "u", "PostgreSQL", 100); err != nil || len(r) != 1 || r[0].Version != 3 {
		t.Fatal(r, err)
	}
	// What Forget of v0.3.0 does: it knows nothing of the history.
	if _, err := s.db.Pool().Exec("UPDATE facts SET data=NULL,version=version+1 WHERE scope=? AND name='db'", ns); err == nil || !strings.Contains(err.Error(), "needs amber v0.4.0") {
		t.Fatal(err)
	}
	f := Fact{Key: "db", Source: "s2", Text: "MySQL", Visible: []string{"u"}}
	if v, err := s.Correct(ctx, team, f, 3); err != nil || v != 4 {
		t.Fatal(v, err)
	}
	if r, err := s.Recall(ctx, team, "u", "MySQL", 100); err != nil || len(r) != 1 {
		t.Fatal(r, err)
	}
	if h, err := s.History(ctx, team, "db"); err != nil || len(h) != 2 {
		t.Fatal(h, err)
	}
	f.Key, f.Source = "gone", "s3"
	if _, err := s.Remember(ctx, team, f); !errors.Is(err, ErrForgotten) {
		t.Fatal(err)
	}
}

func TestManyScopes(t *testing.T) {
	s := open(t, ":memory:", Options{Now: func() time.Time { return time.Unix(1e9, 0) }})
	for i := range maxViews + 5 {
		if _, err := s.List(t.Context(), Scope{"app", Project, fmt.Sprint(i)}, "u"); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.views) != maxViews {
		t.Fatal(len(s.views))
	}
	if _, err := New(nil, Options{}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := New(s.db, Options{Prefix: "a b"}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

// TestRolledBack searches in a transaction of the caller that then fails.
func TestRolledBack(t *testing.T) {
	ctx := t.Context()
	s := open(t, ":memory:", Options{})
	put(t, s, team, "a", "", "first")
	list := func(ctx context.Context, want ...string) {
		t.Helper()
		l, err := s.List(ctx, team, "u")
		var got []string
		for _, e := range l {
			got = append(got, e.Key)
		}
		slices.Sort(got)
		if err != nil || !slices.Equal(got, want) {
			t.Fatal(got, err, want)
		}
	}
	list(ctx, "a")
	failed := errors.New("failed")
	if err := s.db.Tx(ctx, func(ctx context.Context) error {
		if _, err := s.Remember(ctx, team, Fact{Key: "b", Source: "b", Text: "second", Visible: []string{"u"}}); err != nil {
			return err
		}
		list(ctx, "a", "b")
		return failed
	}); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	list(ctx, "a")
	put(t, s, team, "c", "", "third") // It gets the number of the change that was undone.
	list(ctx, "a", "c")
}
