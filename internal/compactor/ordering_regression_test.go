package compactor

import (
	"testing"

	"github.com/bored-engineer/icekube/internal/batch"
)

func TestRecentLateEvent(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(9, 1), "p", "30", batch.OpDeleted)
	f.archive(dec(17, 2))
	f.append(dec(10, 3), "p", "20", batch.OpModified)
	f.archive(dec(17, 4))
	f.archive(dec(17, 5))
	assertRows(t, f.rows(f.ident), []string{"09T01 p@30 DELETED", "10T03 p@20 MODIFIED"})
	live, err := f.store.ScanLiveUIDs(t.Context(), f.ident, "a")
	if err != nil {
		t.Fatal(err)
	}
	if len(live) > 0 {
		t.Fatalf("older event visible after compaction: %v", live)
	}
	f.archive(dec(18, 5))
	assertRows(t, f.rows(f.ident), []string{})
	assertRows(t, f.rows(ArchiveTableIdent(f.ident, "_archive")), []string{"09T01 p@30 DELETED", "10T03 p@20 MODIFIED"})
}

func TestMixedRV(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(9, 1), "p", "30", batch.OpAdded)
	f.append(dec(9, 2), "p", "rev-31", batch.OpDeleted)
	live, err := f.store.ScanLiveUIDs(t.Context(), f.ident, "a")
	if err != nil {
		t.Fatal(err)
	}
	if len(live) > 0 {
		t.Fatalf("deleted object still visible: %v", live)
	}
}
