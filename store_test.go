package amber

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

// fill stores n facts in one scope.
func fill(tb testing.TB, s *Store, n int) Scope {
	tb.Helper()
	sc := Scope{"a", Project, "p"}
	for i := range n {
		f := Fact{Key: fmt.Sprint("key", i), Source: fmt.Sprint("event", i), Text: fmt.Sprint("hello fact ", i), Visible: []string{"bob"}}
		if _, err := s.Remember(tb.Context(), sc, f); err != nil {
			tb.Fatal(err)
		}
	}
	return sc
}

// TestDatabaseErrors checks that a failing database is reported as itself,
// neither as an absent fact nor as a conflict.
func TestDatabaseErrors(t *testing.T) {
	s, err := Open(t.Context(), filepath.Join(t.TempDir(), "facts.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	sc := fill(t, s, 1)
	f := Fact{Key: "new", Source: "new", Text: "hello", Visible: []string{"bob"}}
	calls := map[string]func(context.Context) error{
		"Remember": func(ctx context.Context) error { _, err := s.Remember(ctx, sc, f); return err },
		"Correct":  func(ctx context.Context) error { _, err := s.Correct(ctx, sc, f, 1); return err },
		"Forget":   func(ctx context.Context) error { return s.Forget(ctx, sc, "key0", 1) },
		"Inspect":  func(ctx context.Context) error { _, err := s.Inspect(ctx); return err },
		"Recall":   func(ctx context.Context) error { _, err := s.Recall(ctx, sc, "bob", "hello", 10); return err },
	}
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	for name, call := range calls {
		if err := call(ended); !errors.Is(err, context.Canceled) {
			t.Errorf("%s with an ended context: %v", name, err)
		}
	}
	// The failures left the store as it was.
	if r, err := s.Recall(t.Context(), sc, "bob", "hello", 100); err != nil || len(r) != 1 {
		t.Fatal(r, err)
	}
	if _, err := s.db.Pool().Exec("DROP TABLE amber_facts; DROP TABLE amber_events"); err != nil {
		t.Fatal(err)
	}
	for name, call := range calls {
		if err := call(t.Context()); err == nil || errors.Is(err, ErrConflict) || errors.Is(err, sql.ErrNoRows) {
			t.Errorf("%s without tables: %v", name, err)
		}
	}
}

func BenchmarkRecall(b *testing.B) {
	s, err := Open(b.Context(), ":memory:")
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	sc := fill(b, s, 64)
	b.ReportAllocs()
	for b.Loop() {
		if r, err := s.Recall(b.Context(), sc, "bob", "hello", 10000); err != nil || len(r) == 0 {
			b.Fatal(r, err)
		}
	}
}

// BenchmarkLoad reads a scope of 1000 facts anew.
func BenchmarkLoad(b *testing.B) {
	s, err := Open(b.Context(), ":memory:")
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	sc := fill(b, s, 1000)
	b.ReportAllocs()
	for b.Loop() {
		if err := s.Rebuild(b.Context()); err != nil {
			b.Fatal(err)
		}
		if l, err := s.List(b.Context(), sc, "bob"); err != nil || len(l) != 1000 {
			b.Fatal(len(l), err)
		}
	}
}

func BenchmarkInspect(b *testing.B) {
	s, err := Open(b.Context(), ":memory:")
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	fill(b, s, 1000)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := s.Inspect(b.Context()); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCorrectFile writes to a file, as programs do; BenchmarkUpdateRecall
// uses memory, where the cost of a statement is not hidden by the disk.
func BenchmarkCorrectFile(b *testing.B) {
	s, err := Open(b.Context(), filepath.Join(b.TempDir(), "facts.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	sc := fill(b, s, 1)
	f := Fact{Key: "key0", Text: "hello", Visible: []string{"bob"}}
	v := int64(1)
	b.ReportAllocs()
	for b.Loop() {
		f.Source = fmt.Sprint("correct", v)
		if v, err = s.Correct(b.Context(), sc, f, v); err != nil {
			b.Fatal(err)
		}
	}
}
