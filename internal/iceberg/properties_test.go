package icebergstore

import (
	"context"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func TestTableProperties(t *testing.T) {
	ctx := context.Background()
	s := newTestSQLiteStore(t)
	ident := table.Identifier{"k8s", "core_pods"}
	var want map[string]string
	s.Configure(Options{TableProperties: func(table.Identifier) map[string]string { return want }})
	if err := s.ApplyTableProperties(ctx, ident); err != nil {
		t.Fatalf("missing table: %v", err)
	}
	check := func(step string, size, codec, custom any) {
		t.Helper()
		tbl, err := s.cat.LoadTable(ctx, ident)
		if err != nil {
			t.Fatal(err)
		}
		for key, value := range map[string]any{table.WriteTargetFileSizeBytesKey: size, table.ParquetCompressionKey: codec, "custom": custom} {
			if got, ok := tbl.Properties()[key]; ok != (value != nil) || ok && got != value {
				t.Errorf("%s: %s=%q (set: %v), want %v", step, key, got, ok, value)
			}
		}
		if cp, err := ReadCheckpoint(tbl, "a"); step != "created" && (err != nil || cp == nil || cp.RV != "7") {
			t.Errorf("%s: lost the checkpoint: %v, %v", step, cp, err)
		}
	}
	ensure := func() {
		t.Helper()
		if _, err := s.EnsureResourceTable(ctx, ident, envelopeSchema(), true, "append", "v1/pods"); err != nil {
			t.Fatal(err)
		}
	}

	want = map[string]string{table.WriteTargetFileSizeBytesKey: "1000", table.ParquetCompressionKey: "gzip"}
	ensure()
	check("created", "1000", "gzip", nil)

	// Someone else's property, and one that takes the place of a configured one.
	tbl, err := s.cat.LoadTable(ctx, ident)
	if err != nil {
		t.Fatal(err)
	}
	txn := tbl.NewTransaction()
	if err := txn.SetProperties(iceberg.Properties{"custom": "x", CheckpointKey("a"): `{"rv":"7","owner":"o"}`}); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	want = map[string]string{table.WriteTargetFileSizeBytesKey: "2000"}
	ensure()
	check("changed by a stream", "2000", nil, "x")

	want = map[string]string{table.ParquetCompressionKey: "snappy", "empty.prop": ""}
	if err := s.ApplyTableProperties(ctx, ident); err != nil {
		t.Fatal(err)
	}
	check("changed by the compactor", nil, "snappy", "x")

	want = nil
	ensure()
	check("no longer configured", nil, nil, "x")
	if tbl, _ := s.cat.LoadTable(ctx, ident); tbl != nil {
		if _, exists := tbl.Properties()["empty.prop"]; exists {
			t.Error("empty-value configured property was not removed")
		}
	}
	before, _ := s.cat.LoadTable(ctx, ident)
	if err := s.ApplyTableProperties(ctx, ident); err != nil {
		t.Fatal(err)
	}
	if after, _ := s.cat.LoadTable(ctx, ident); after.MetadataLocation() != before.MetadataLocation() {
		t.Error("committed although nothing changed")
	}
}
