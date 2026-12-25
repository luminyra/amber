package amber

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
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

// TestUpgrade opens databases of amber v0.3.0 and of the version after it.
func TestUpgrade(t *testing.T) {
	ctx := t.Context()
	ns, _ := team.Namespace()
	fact := func(source, text, expires string) string {
		return `{"Key":"db","Source":"` + source + `","Text":"` + text + `","Visible":["u"],"Expires":"` + expires + `"}`
	}
	const never = "0001-01-01T00:00:00Z"
	f := Fact{Key: "db", Source: "s", Text: "PostgreSQL", Visible: []string{"u"}}
	body, _ := json.Marshal(f)
	digest := sha256.Sum256(body)
	old := func(files []string, seed func(*sql.DB)) *Store {
		t.Helper()
		path, dir := filepath.Join(t.TempDir(), "old.db"), t.TempDir()
		pool, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		db, err := cask.New(pool, cask.Config{Dialect: cask.SQLite})
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range files {
			data, err := migrations.ReadFile("migrations/" + name)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Migrate(ctx, os.DirFS(dir)); err != nil {
			t.Fatal(err)
		}
		seed(pool)
		pool.Close()
		return open(t, path, Options{})
	}
	exec := func(pool *sql.DB, query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}

	s := old([]string{"0001_init.sql"}, func(pool *sql.DB) {
		exec(pool, `INSERT INTO facts VALUES (?, 'db', 3, ?), (?, 'gone', 2, NULL), (?, 'broken', 1, 'no json')`, ns, body, ns, ns)
		exec(pool, `INSERT INTO events VALUES (?, 's', 'db', ?, 3, NULL), (?, 'c', 'db', x'00', 3, ?)`, ns, digest[:], ns, fact("c", "DuckDB", never))
	})
	if r, err := s.Recall(ctx, team, "u", "PostgreSQL", 100); err != nil || len(r) != 1 || r[0].Version != 3 {
		t.Fatal(r, err)
	}
	// The source is known, though it is kept in another form now.
	if v, err := s.Remember(ctx, team, f); err != nil || v != 3 {
		t.Fatal(v, err)
	}
	if c, err := s.Candidates(ctx, team); err != nil || len(c) != 1 || c[0].Text != "DuckDB" || c[0].Key != "db" {
		t.Fatal(c, err)
	}
	if err := s.Reject(ctx, team, "c"); err != nil {
		t.Fatal(err)
	}
	f.Source, f.Text = "s2", "MySQL"
	if v, err := s.Correct(ctx, team, f, 3); err != nil || v != 4 {
		t.Fatal(v, err)
	}
	if h, err := s.History(ctx, team, "db"); err != nil || len(h) != 2 || h[1].Text != "PostgreSQL" {
		t.Fatal(h, err)
	}
	f.Key, f.Source = "gone", "s3"
	if _, err := s.Remember(ctx, team, f); !errors.Is(err, ErrForgotten) {
		t.Fatal(err)
	}
	if bad, err := s.Inspect(ctx); err != nil || len(bad) != 1 || bad[0].Key != "broken" || bad[0].Namespace != ns {
		t.Fatal(bad, err)
	}

	s = old([]string{"0001_init.sql", "0002_shared.sql"}, func(pool *sql.DB) {
		exec(pool, `INSERT INTO scopes VALUES (?, 7)`, ns)
		exec(pool, `INSERT INTO facts VALUES (?, 'db', 2, ?, 7, 5, NULL, '')`, ns, fact("b", "MySQL", "2020-01-01T08:00:00.5+08:00"))
		exec(pool, `INSERT INTO revisions VALUES (?, 'db', 1, ?, 4), (?, 'db', 2, ?, 5)`, ns, fact("a", "PostgreSQL", never), ns, fact("b", "MySQL", never))
	})
	if h, err := s.History(ctx, team, "db"); err != nil || len(h) != 2 || h[0].Version != 2 || h[1].Text != "PostgreSQL" {
		t.Fatal(h, err)
	}
	if n, err := s.Purge(ctx); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}

func TestCache(t *testing.T) {
	s := open(t, ":memory:", Options{Cache: 20_000})
	scope := func(i int) Scope { return Scope{"app", Project, fmt.Sprint(i)} }
	check := func() {
		t.Helper()
		var sum int64
		for _, v := range s.views {
			var bytes int64
			for _, it := range v.items {
				bytes += it.bytes()
			}
			if bytes != v.bytes || v.size != bytes+500 {
				t.Fatal("miscounted", bytes, v.bytes, v.size)
			}
			sum += v.size
		}
		if sum != s.held || len(s.views) != s.order.Len() || s.held > s.opts.Cache && len(s.views) > 1 {
			t.Fatal(sum, s.held, len(s.views), s.order.Len())
		}
	}
	ns := func(i int) string { n, _ := scope(i).Namespace(); return n }
	for i := range 40 {
		put(t, s, scope(i), "k", "", strings.Repeat("word ", 100))
		for _, j := range []int{i, 0} { // 0 stays in use
			if l, err := s.List(t.Context(), scope(j), "u"); err != nil || len(l) != 1 {
				t.Fatal(l, err)
			}
		}
		check()
	}
	if s.views[ns(0)] == nil || s.views[ns(39)] == nil || s.views[ns(1)] != nil {
		t.Fatal("dropped the wrong ones")
	}
	// A changed and a forgotten fact are counted anew.
	if _, err := s.Correct(t.Context(), scope(0), Fact{Key: "k", Source: "2", Text: "short", Visible: []string{"u"}}, 1); err != nil {
		t.Fatal(err)
	}
	put(t, s, scope(0), "large", "", strings.Repeat("word ", 9000))
	if l, err := s.List(t.Context(), scope(0), "u"); err != nil || len(l) != 2 || len(s.views) != 1 {
		t.Fatal("a scope larger than the cache", len(l), err, len(s.views))
	}
	check()
	if err := s.Forget(t.Context(), scope(0), "large", 1); err != nil {
		t.Fatal(err)
	}
	check()
	if _, err := New(nil, Options{}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := New(s.db, Options{Prefix: "a b"}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func TestHistoryLimit(t *testing.T) {
	for limit, want := range map[int]int{2: 3, -1: 1, 0: 6} {
		s := open(t, ":memory:", Options{History: limit})
		v := put(t, s, team, "k", "", "text 0")
		for i := range 5 {
			var err error
			if v, err = s.Correct(t.Context(), team, Fact{Key: "k", Source: fmt.Sprint(i), Text: fmt.Sprint("text ", i+1), Visible: []string{"u"}}, v); err != nil {
				t.Fatal(err)
			}
		}
		h, err := s.History(t.Context(), team, "k")
		if err != nil || len(h) != want || h[0].Text != "text 5" || h[len(h)-1].Version != int64(7-want) {
			t.Error(limit, h, err)
		}
	}
}

func TestPurgeAndDelete(t *testing.T) {
	ctx, now := t.Context(), time.Unix(1e9, 0)
	path := filepath.Join(t.TempDir(), "facts.db")
	o := Options{Now: func() time.Time { return now }}
	a, b := open(t, path, o), open(t, path, o)
	rows := func(want int) {
		t.Helper()
		n, err := a.db.Get[int](ctx, `SELECT (SELECT count(*) FROM amber_facts) + (SELECT count(*) FROM amber_events) + (SELECT count(*) FROM amber_revisions)`)
		if err != nil || n != want {
			t.Fatal(n, err, want)
		}
	}
	list := func(s *Store, want int) {
		t.Helper()
		if l, err := s.List(ctx, team, "u"); err != nil || len(l) != want {
			t.Fatal(l, err, want)
		}
	}
	put(t, a, team, "stays", "", "for good")
	f := Fact{Key: "goes", Source: "1", Text: "for an hour", Visible: []string{"u"}, Expires: now.Add(time.Hour)}
	if _, err := a.Remember(ctx, team, f); err != nil {
		t.Fatal(err)
	}
	f.Source = "2"
	if _, err := a.Correct(ctx, team, f, 1); err != nil {
		t.Fatal(err)
	}
	list(b, 2)
	if n, err := a.Purge(ctx); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	rows(2 + 3 + 1)
	now = now.Add(time.Hour)
	list(b, 1)
	if n, err := a.Purge(ctx); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	rows(1 + 1)
	f.Expires = time.Time{} // The key is free again.
	if v, err := a.Remember(ctx, team, f); err != nil || v != 1 {
		t.Fatal(v, err)
	}
	list(b, 2)

	other := Scope{"app", Project, "other"}
	put(t, a, other, "k", "", "not theirs")
	list(a, 2)
	if err := a.DeleteScope(ctx, team); err != nil {
		t.Fatal(err)
	}
	rows(2)
	list(a, 0)
	list(b, 0)
	if v := put(t, a, team, "stays", "", "again"); v != 1 {
		t.Fatal(v)
	}
	list(b, 1)
	if l, err := b.List(ctx, other, "u"); err != nil || len(l) != 1 {
		t.Fatal(l, err)
	}
	if err := a.DeleteScope(ctx, Scope{}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

// TestQuantize checks that a byte for each dimension ranks as floats do.
func TestQuantize(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	cosine := func(a, b []float32) float64 {
		var ab, aa, bb float64
		for i := range a {
			x, y := float64(a[i]), float64(b[i])
			ab, aa, bb = ab+x*y, aa+x*x, bb+y*y
		}
		return ab / math.Sqrt(aa*bb)
	}
	worst := 0.0
	for range 500 {
		a, b := make([]float32, 1536), make([]float32, 1536)
		near := r.Float64()
		for i := range a {
			a[i] = float32(r.NormFloat64())
			b[i] = float32(near*float64(a[i]) + (1-near)*r.NormFloat64())
		}
		qa, _ := quantize(a)
		qb, _ := quantize(b)
		worst = max(worst, math.Abs(cosine(a, b)-similarity(qa, qb)))
	}
	t.Logf("largest error of the cosine: %.5f", worst)
	if worst > 0.002 {
		t.Fatal(worst)
	}
	tag := []byte("12345678")
	v, _ := quantize([]float32{1, -2, 0.5})
	if got := decodeVector(tag, encodeVector(tag, v)); !slices.Equal(got, []int8{64, -127, 32}) {
		t.Fatal(got)
	}
	if decodeVector([]byte("other678"), encodeVector(tag, v)) != nil || decodeVector(tag, nil) != nil {
		t.Fatal("took a vector of another model")
	}
	inf := float32(math.Inf(1))
	for _, bad := range [][]float32{nil, {0, 0}, {1, inf}, {inf - inf, 1}, {1, inf - inf, 2}} {
		if _, ok := quantize(bad); ok {
			t.Error("accepted", bad)
		}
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
