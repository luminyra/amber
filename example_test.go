package amber_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/luminyra/amber"
)

func ExampleStore_Remember() {
	ctx := context.Background()
	store, err := amber.Open(ctx, ":memory:")
	if err != nil {
		panic(err)
	}
	defer store.Close()
	scope := amber.Scope{App: "docs", Kind: amber.Project, ID: "backend"}
	fact := amber.Fact{Key: "database", Source: "chat-1", Text: "MySQL", Visible: []string{"alice"}}
	version, err := store.Remember(ctx, scope, fact)
	if err != nil {
		panic(err)
	}
	fact.Source, fact.Text = "chat-2", "PostgreSQL"
	current, err := store.Remember(ctx, scope, fact)
	fmt.Println(errors.Is(err, amber.ErrPending), current == version)
	// Output: true true
}
