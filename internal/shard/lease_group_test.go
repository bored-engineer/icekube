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
	ungrouped := pod("a2", "")
	pod("a2", "a")
	pod("a2", "b")
	if peers, err := ungrouped.listLivePeers(ctx, 30*time.Second); err != nil || !slices.Equal(peers, []string{"a2"}) {
		t.Fatalf("ungrouped peers=%v err=%v", peers, err)
	}
	pod("b1", "b")
	got, err := a1.listLivePeers(ctx, 30*time.Second)
	if err != nil || !slices.Equal(got, []string{"a1", "a2"}) {
		t.Fatalf("peers=%v err=%v, want a1 and a2", got, err)
	}
}

func TestUngroupedLeaseExcludesGroupedWorkers(t *testing.T) {
	client := fake.NewClientset()
	a := LeasePeerDiscoverer{Self: "a", Namespace: "ns", Client: client}
	b := LeasePeerDiscoverer{Self: "b", Namespace: "ns", Client: client, Group: "other"}
	for _, d := range []*LeasePeerDiscoverer{&a, &b} {
		if e := d.renewSelf(t.Context(), time.Minute); e != nil {
			t.Fatal(e)
		}
	}
	peers, e := a.listLivePeers(t.Context(), time.Minute)
	if e != nil || !slices.Equal(peers, []string{"a"}) {
		t.Fatal("peers", peers, e)
	}
}
