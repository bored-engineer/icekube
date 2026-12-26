package compactor

import (
	"testing"

	"github.com/bored-engineer/icekube/internal/batch"
)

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
