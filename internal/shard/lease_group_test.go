package shard

import (
	"context"
	"slices"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"
)

func TestLeaseGroupsAreSeparate(t *testing.T) {
	ctx := context.Background()
	client := fake.NewClientset()
	pod := func(name, group string) *LeasePeerDiscoverer {
		d := &LeasePeerDiscoverer{Client: client, Namespace: "ns", Self: name, Group: group}
		if err := d.renewSelf(ctx, 30*time.Second); err != nil {
			t.Fatal(err)
		}
		return d
	}
	a1 := pod("a1", "a")
	pod("a2", "")
	pod("a2", "a") // an upgraded pod relabels its existing Lease
	pod("b1", "b")
	got, err := a1.listLivePeers(ctx, 30*time.Second)
	if err != nil || !slices.Equal(got, []string{"a1", "a2"}) {
		t.Fatalf("peers=%v err=%v, want a1 and a2", got, err)
	}
}
