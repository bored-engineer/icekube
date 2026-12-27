package icebergstore

import (
	"errors"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

func TestCurrentViewFollowsNestedSchema(t *testing.T) {
	s := newTestSQLiteStore(t)
	id := table.Identifier{"ns", "pods"}
	for _, extra := range []bool{false, true} {
		fields := []iceberg.NestedField{{ID: 8, Name: "existing", Type: iceberg.PrimitiveTypes.String}}
		if extra {
			fields = append(fields, iceberg.NestedField{ID: 9, Name: "newField", Type: iceberg.PrimitiveTypes.String})
		}
		sc := envelopeSchema(iceberg.NestedField{ID: 7, Name: "spec", Type: &iceberg.StructType{FieldList: fields}})
		tbl, err := s.EnsureResourceTable(t.Context(), id, sc, true, "append", "v1/pods")
		if err != nil {
			t.Fatal(err)
		}
		if err := s.EnsureCurrentStateView(t.Context(), tbl); err != nil {
			t.Fatal(err)
		}
		v, err := s.cat.(catalog.ViewCatalog).LoadView(t.Context(), CurrentStateViewIdent(id))
		if err != nil {
			t.Fatal(err)
		}
		if extra {
			if _, ok := tbl.Schema().FindFieldByName("spec.newField"); !ok {
				t.Fatal("fixture failed to evolve")
			}
			if _, ok := v.CurrentSchema().FindFieldByName("spec.newField"); !ok {
				t.Errorf("table has spec.newField but view has %d version(s) and lacks new field", len(v.Versions()))
			}
		}
	}
}

func TestBoundStoreRejectsReplacementEvenWithSameResource(t *testing.T) {
	ctx := t.Context()
	s := newTestSQLiteStore(t)
	id := table.Identifier{"ns", "pods"}
	create := func() *table.Table {
		tbl, err := s.EnsureResourceTable(ctx, id, envelopeSchema(), true, "append", "v1/pods")
		if err != nil {
			t.Fatal(err)
		}
		return tbl
	}
	old := create()
	bound := s.Bind(old)
	if err := s.cat.DropTable(ctx, id); err != nil {
		t.Fatal(err)
	}
	replacement := create()
	if old.Metadata().TableUUID() == replacement.Metadata().TableUUID() {
		t.Fatal("expected a new table UUID")
	}
	_, err := bound.AppendWithCheckpoint(ctx, id, "cluster", nil, nil, Checkpoint{RV: "100"})
	if !errors.Is(err, ErrFenced) {
		t.Errorf("bookmark: %v", err)
	}
	if err := bound.CloseDays(ctx, id, 123); !errors.Is(err, ErrFenced) {
		t.Errorf("maintenance: %v", err)
	}
	if err := s.EnsureCurrentStateView(ctx, old); !errors.Is(err, ErrFenced) {
		t.Errorf("view: %v", err)
	}
	if _, err := bound.NewStage(ctx, id); !errors.Is(err, ErrFenced) {
		t.Errorf("stage: %v", err)
	}
	latest, err := s.LoadTable(ctx, id)
	if err != nil || latest.MetadataLocation() != replacement.MetadataLocation() {
		t.Fatalf("replacement modified: %v", err)
	}
}
