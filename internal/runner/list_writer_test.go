package runner

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bored-engineer/icekube/internal/batch"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
)

func TestListWriter(t *testing.T) {
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	enc := ensurePods(t, store, true)
	stage, err := store.NewStage(t.Context(), podsIdent)
	if err != nil {
		t.Fatal(err)
	}
	defer stage.Abort()
	w := newListWriter(t.Context(), enc, stage, "c", time.Now(), 2*maxPieceBytes)
	defer w.close()

	var want []string
	add := func(n int) {
		t.Helper()
		for range n {
			uid := fmt.Sprintf("u%02d", len(want))
			raw := fmt.Appendf(nil, `{"metadata":{"name":%q}}`, strings.Repeat("x", maxPieceBytes/3))
			if err := w.add(batch.Event{UID: uid, ResourceVersion: "7", Op: batch.OpAdded, ContentType: batch.ContentTypeJSON, Raw: raw}); err != nil {
				t.Fatal(err)
			}
			want = append(want, uid+"@7 ADDED")
		}
	}
	// 10 rows make 4 pieces, of which 2 go to a file. The writer can be used after a flush.
	add(10)
	if err := w.flush(); err != nil {
		t.Fatal(err)
	}
	add(1)
	if err := w.flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := stage.Commit(t.Context(), "c", nil, icebergstore.Checkpoint{RV: "7", UpdatedAt: time.Now()}, false); err != nil {
		t.Fatal(err)
	}
	if got := tableRows(t, cat); !slices.Equal(got, want) {
		t.Errorf("rows %v, want %v", got, want)
	}
	tbl, err := cat.LoadTable(t.Context(), podsIdent)
	if err != nil {
		t.Fatal(err)
	}
	if files, err := tbl.Scan().PlanFiles(t.Context()); err != nil || len(files) != 3 {
		t.Errorf("%d files, want 3 (%v)", len(files), err)
	}
}

// An error in the background is returned for one of the next objects or at the end.
func TestListWriterReturnsEncodingErrors(t *testing.T) {
	store := icebergstore.NewStore(newTestCatalog(t))
	enc := ensurePods(t, store, true)
	stage, err := store.NewStage(t.Context(), podsIdent)
	if err != nil {
		t.Fatal(err)
	}
	defer stage.Abort()
	for _, events := range []int{1, 20} {
		w := newListWriter(t.Context(), enc, stage, "c", time.Now(), 1)
		var err error
		for range events {
			if err = w.add(batch.Event{UID: "u", ResourceVersion: "7", Op: batch.OpAdded, ContentType: batch.ContentTypeJSON, Raw: []byte("{")}); err != nil {
				break
			}
		}
		err = errors.Join(err, w.flush())
		w.close()
		if err == nil || errors.Is(err, context.Canceled) {
			t.Errorf("%d events: got %v, want the encoding error", events, err)
		}
	}
}
