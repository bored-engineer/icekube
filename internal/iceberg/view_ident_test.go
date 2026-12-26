package icebergstore

import (
	"context"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

func TestViewQuotesIdentifiers(t *testing.T) {
	str := iceberg.PrimitiveTypes.String
	sc := envelopeSchema(iceberg.NestedField{ID: 7, Name: "group", Type: str},
		iceberg.NestedField{ID: 8, Name: "max-size", Type: str}, iceberg.NestedField{ID: 9, Name: "spec", Type: str})
	for dialect, want := range map[string][]string{
		"trino": {`, "group", "max-size", spec`, `FROM "my-ns".t`},
		"spark": {", `group`, `max-size`, spec", "FROM `my-ns`.t"},
	} {
		sql := currentStateSelectSQL(dialect, table.Identifier{"my-ns", "t"}, sc)
		for _, w := range want {
			if !strings.Contains(sql, w) {
				t.Errorf("%s: missing %q in:\n%s", dialect, w, sql)
			}
		}
	}
}

// A stream that read the table before another one evolved it must not remove the
// new columns from the view.
func TestViewIsNotDowngraded(t *testing.T) {
	ctx := context.Background()
	s := newTestSQLiteStore(t)
	id := table.Identifier{"k", "t"}
	old, err := s.EnsureTable(ctx, id, envelopeSchema(), true)
	if err != nil {
		t.Fatal(err)
	}
	latest, err := s.EnsureTable(ctx, id, envelopeSchema(iceberg.NestedField{ID: 7, Name: "newCol", Type: iceberg.PrimitiveTypes.String}), true)
	if err != nil {
		t.Fatal(err)
	}
	for _, sc := range []*iceberg.Schema{latest.Schema(), old.Schema()} {
		if err := s.EnsureCurrentStateView(ctx, id, sc); err != nil {
			t.Fatal(err)
		}
	}
	v, err := s.cat.(catalog.ViewCatalog).LoadView(ctx, CurrentStateViewIdent(id))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(v.Versions()); n != 1 || !strings.Contains(v.CurrentVersion().Representations[0].SQL, "newCol") {
		t.Fatalf("view was rewritten without newCol (%d versions)", n)
	}
}
