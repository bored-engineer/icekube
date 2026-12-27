package icebergstore

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
)

func uploadTest(t *testing.T, timeout time.Duration) *Stage {
	t.Helper()
	s := newTestSQLiteStore(t)
	s.commitTimeout = timeout
	ident := table.Identifier{"k8s", "p"}
	if _, err := s.EnsureTable(t.Context(), ident, envelopeSchema(), false); err != nil {
		t.Fatal(err)
	}
	stage, err := s.NewStage(t.Context(), ident)
	if err != nil {
		t.Fatal(err)
	}
	return stage
}

// A cluster may need longer to list its objects than an upload is allowed to take.
func TestUploadWaitsForRows(t *testing.T) {
	stage := uploadTest(t, 300*time.Millisecond)
	defer stage.Abort()
	first := clusterRow(t, stage.tbl, "a", "u1", 1, batch.OpAdded, time.Now())
	u := stage.StartUpload(t.Context(), first.Schema())
	if err := u.Add(first); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	if err := u.Add(clusterRow(t, stage.tbl, "a", "u2", 2, batch.OpAdded, time.Now())); err != nil {
		t.Fatal(err)
	}
	if err := u.Close(); err != nil {
		t.Fatal(err)
	}
	if len(stage.files) != 1 || stage.files[0].Count() != 2 {
		t.Errorf("staged %v, want one file with 2 rows", stage.files)
	}
}

func TestAbortedUploadLeavesNoFiles(t *testing.T) {
	stage := uploadTest(t, time.Minute)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for i := range 2 {
		rec := clusterRow(t, stage.tbl, "a", "u", int64(i+1), batch.OpAdded, time.Now())
		u := stage.StartUpload(ctx, rec.Schema())
		if err := u.Add(rec); err != nil {
			t.Fatal(err)
		}
		if i == 0 { // The second one is still open.
			if err := u.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	stage.Abort()
	if err := stage.upload.Add(clusterRow(t, stage.tbl, "a", "u", 3, batch.OpAdded, time.Now())); !errors.Is(err, context.Canceled) {
		t.Errorf("Add after Abort: %v", err)
	}
	err := filepath.WalkDir(strings.TrimPrefix(stage.tbl.Location(), "file://"), func(path string, d fs.DirEntry, err error) error {
		if strings.HasSuffix(path, ".parquet") {
			t.Errorf("%s was left behind", path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}
