package icebergstore

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

type noCreateNamespace struct{ catalog.Catalog }

func (noCreateNamespace) CreateNamespace(context.Context, table.Identifier, iceberg.Properties) error {
	return errors.New("not permitted")
}

// Catalogs may not let icekube create namespaces, which is fine if it exists.
func TestNamespaceCreationIsOptional(t *testing.T) {
	ctx := context.Background()
	s := newTestSQLiteStore(t)
	restricted := NewStore(noCreateNamespace{s.cat})
	if _, err := restricted.EnsureTable(ctx, table.Identifier{"ns", "t"}, envelopeSchema(), true); err == nil || !strings.Contains(err.Error(), "not permitted") {
		t.Fatalf("missing namespace: err=%v, want the reason it could not be created", err)
	}
	if err := s.cat.CreateNamespace(ctx, table.Identifier{"ns"}, nil); err != nil {
		t.Fatal(err)
	}
	for _, step := range []string{"create", "reuse"} {
		if _, err := restricted.EnsureTable(ctx, table.Identifier{"ns", "t"}, envelopeSchema(), true); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
	}
}

func TestIsFenced(t *testing.T) {
	mine := &Checkpoint{RV: "1000", Owner: "me"}
	for name, tc := range map[string]struct {
		cur  *Checkpoint
		want bool
	}{
		"same cursor":                {mine, false},
		"new generation":             {&Checkpoint{RV: "1000", Owner: "me", Generation: "next"}, true},
		"no checkpoint":              {nil, true},
		"stale same owner":           {&Checkpoint{RV: "2000", Owner: "me"}, true},
		"owner changed":              {&Checkpoint{RV: "1000", Owner: "other"}, true},
		"other advanced":             {&Checkpoint{RV: "1001", Owner: "other"}, true},
		"other rebuilt at lower rv":  {&Checkpoint{RV: "50", Owner: "other"}, true},
		"other raised the rv offset": {&Checkpoint{RV: "1000", RVOffset: 9, Owner: "other"}, true},
	} {
		if got := isFenced(tc.cur, mine); got != tc.want {
			t.Errorf("%s: fenced=%v, want %v", name, got, tc.want)
		}
	}
}
