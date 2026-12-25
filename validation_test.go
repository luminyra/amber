package amber

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/lore"
)

func TestDocumentValidation(t *testing.T) {
	s, err := Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	sc := Scope{"a", Project, "p"}
	f := Fact{Key: "k", Source: "event", Text: "hello", Visible: []string{"reader"}}
	for _, change := range []func(*Fact){
		func(x *Fact) { x.Visible = []string{strings.Repeat("x", lore.MaxKeyBytes+1)} },
		func(x *Fact) {
			x.Visible = make([]string, lore.MaxLabels+1)
			for i := range x.Visible {
				x.Visible[i] = "reader"
			}
		},
		func(x *Fact) { x.Text = strings.Repeat("a", lore.MaxTextBytes+1) },
		func(x *Fact) { x.Key = strings.Repeat("k", lore.MaxValueBytes+1) },
		func(x *Fact) { x.Text = "hello\x00world" },
	} {
		bad := f
		change(&bad)
		if _, err := s.Remember(t.Context(), sc, bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("accepted invalid document: %v", err)
		}
	}
	if v, err := s.Remember(t.Context(), sc, f); err != nil || v != 1 {
		t.Fatal(v, err)
	}
	f.Source = "event2"
	f.Text = "invalid\x00"
	if _, err = s.Remember(t.Context(), sc, f); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err = s.Correct(t.Context(), sc, f, 1); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func TestLegacyInvalid(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "old.db")
	s, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	a, b := Scope{"a", Project, "p"}, Scope{"b", Project, "p"}
	ns, _ := a.Namespace()
	f := Fact{Key: "k", Source: "legacy", Text: "hello", Visible: []string{"bob"}}
	if _, err = s.Remember(ctx, b, f); err != nil {
		t.Fatal(err)
	}
	bad := f
	bad.Visible = []string{strings.Repeat("x", 257)}
	body, _ := json.Marshal(bad)
	if _, err = s.db.Pool().Exec("INSERT INTO amber_scopes(name,seq) VALUES(?,1)", ns); err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Pool().Exec("INSERT INTO amber_facts(scope,name,version,data,changed,updated) SELECT id,?,1,?,1,0 FROM amber_scopes WHERE name=?", bad.Key, body, ns); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if r, err := s.Recall(ctx, b, "bob", "hello", 100); err != nil || len(r) != 1 {
		t.Fatal(r, err)
	}
	if r, err := s.Recall(ctx, a, "bob", "hello", 100); err != nil || len(r) != 0 {
		t.Fatal(r, err)
	}

	issues, err := s.Inspect(ctx)
	if err != nil || len(issues) != 1 || issues[0].Key != "k" {
		t.Fatal(issues, err)
	}
	if _, err := s.Correct(ctx, a, f, 1); err != nil {
		t.Fatal(err)
	}
	if r, err := s.Recall(ctx, a, "bob", "hello", 100); err != nil || len(r) != 1 {
		t.Fatal(r, err)
	}
	if issues, err := s.Inspect(ctx); err != nil || len(issues) != 0 {
		t.Fatal(issues, err)
	}
}

func TestConcurrentRebuildForget(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	a := Scope{"a", Project, "p"}
	f := Fact{Key: "k", Source: "source", Text: "hello", Visible: []string{"bob"}}
	if _, err = s.Remember(ctx, a, f); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 2)
	go func() { done <- s.Rebuild(ctx) }()
	go func() { done <- s.Forget(ctx, a, "k", 1) }()
	for range 2 {
		if e := <-done; e != nil {
			t.Fatal(e)
		}
	}
	if r, e := s.Recall(ctx, a, "bob", "hello", 20); e != nil || len(r) > 0 {
		t.Fatal(r, e)
	}
}

func BenchmarkUpdateRecall(b *testing.B) {
	ctx := b.Context()
	s, err := Open(ctx, ":memory:")
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	a := Scope{"a", Project, "p"}
	f := Fact{Key: "k", Source: "start", Text: "hello", Visible: []string{"bob"}}
	for i := range 500 {
		if _, err = s.Remember(ctx, Scope{"b", Project, strconv.Itoa(i)}, f); err != nil {
			b.Fatal(err)
		}
	}
	v, err := s.Remember(ctx, a, f)
	if err != nil {
		b.Fatal(err)
	}
	if err = s.Rebuild(ctx); err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		f.Source = strconv.FormatInt(v, 10)
		v, err = s.Correct(ctx, a, f, v)
		if err != nil {
			b.Fatal(err)
		}
		if r, e := s.Recall(ctx, a, "bob", "hello", 30); e != nil || len(r) != 1 {
			b.Fatal(r, e)
		}
	}
}

func TestIndependentScopes(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	a, b := Scope{"a", Project, "p"}, Scope{"b", Project, "p"}
	na, _ := a.Namespace()
	f := Fact{Key: "k", Source: "start", Text: "hello", Visible: []string{"bob"}}
	for _, scope := range []Scope{a, b} {
		if _, err = s.Remember(ctx, scope, f); err != nil {
			t.Fatal(err)
		}
	}
	// A busy project should not make another one wait.
	busy := s.view(na)
	busy.mu.Lock()
	defer busy.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		rows, e := s.Recall(ctx, b, "bob", "hello", 50)
		if e == nil && len(rows) != 1 {
			e = errors.New("missing result")
		}
		done <- e
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cross-project wait")
	}
	if len(busy.items) != 0 {
		t.Fatal("read an unrelated scope")
	}
}
