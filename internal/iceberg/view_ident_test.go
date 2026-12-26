package icebergstore

import (
	"context"
	"strings"
	"testing"
	"time"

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
		sql := currentStateSelectSQL(dialect, table.Identifier{"my-ns", "t"}, sc, 0)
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

// The view must only skip earlier days once all clusters have a snapshot.
func TestViewStartsAtSnapshotFloor(t *testing.T) {
	ctx := t.Context()
	s := newTestSQLiteStore(t)
	id := table.Identifier{"k", "t"}
	tbl, err := s.EnsureTable(ctx, id, envelopeSchema(), true)
	if err != nil {
		t.Fatal(err)
	}
	check := func(want map[string]string) {
		t.Helper()
		if err := s.EnsureCurrentStateView(ctx, id, tbl.Schema()); err != nil {
			t.Fatal(err)
		}
		v, err := s.cat.(catalog.ViewCatalog).LoadView(ctx, CurrentStateViewIdent(id))
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range v.CurrentVersion().Representations {
			_, got, _ := strings.Cut(r.SQL, "WHERE __ts >= ")
			got, _, _ = strings.Cut(got, "\n")
			if got != want[r.Dialect] {
				t.Errorf("%s: floor %q, want %q", r.Dialect, got, want[r.Dialect])
			}
		}
	}
	day := time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC).UnixMicro()
	if err := s.CommitSnapshot(ctx, id, "a", day, nil); err != nil {
		t.Fatal(err)
	}
	check(nil)
	if err := s.SetSnapshotFloor(ctx, id, day); err != nil {
		t.Fatal(err)
	}
	check(map[string]string{
		"ansi":   "TIMESTAMP '2026-12-26 00:00:00+00:00'",
		"trino":  "TIMESTAMP '2026-12-26 00:00:00 +00:00'",
		"spark":  "TIMESTAMP '2026-12-26 00:00:00+00:00'",
		"duckdb": "TIMESTAMPTZ '2026-12-26 00:00:00+00'",
	})
}
