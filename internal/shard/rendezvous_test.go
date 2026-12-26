package shard

import (
	"fmt"
	"testing"
)

func TestRendezvousMinimalMovement(t *testing.T) {
	peers3 := StatefulSetPeers(3)
	peers4 := StatefulSetPeers(4)

	const numClusters = 100
	moved := 0
	for i := 0; i < numClusters; i++ {
		c := fmt.Sprintf("prod-cluster-%03d", i)
		o3 := Owner(c, peers3)
		o4 := Owner(c, peers4)
		if o3 == "" || o4 == "" {
			t.Fatalf("empty owner for %s", c)
		}
		if o3 != o4 {
			moved++
		}
	}

	// Ideal movement when scaling 3 -> 4 is 25% (~25/100). Allow wide margin for FNV variance.
	if moved < 10 || moved > 45 {
		t.Fatalf("expected ~25%% cluster movement on 3->4 scale, got %d/%d", moved, numClusters)
	}
}
