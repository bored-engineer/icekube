package shard

import (
	"slices"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// Two pods that each believe the other to be gone would stream the same clusters.
func TestPeersWithWrongClocks(t *testing.T) {
	const dur = 200 * time.Millisecond
	for name, skew := range map[string]time.Duration{"behind": -10 * time.Minute, "ahead": 10 * time.Minute} {
		t.Run(name, func(t *testing.T) {
			leases := fake.NewClientset()
			d := &LeasePeerDiscoverer{Client: leases, Namespace: "ns", Self: "self"}
			peer := "peer"
			lease, err := leases.CoordinationV1().Leases("ns").Create(t.Context(), &coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: peer, Labels: d.labels()},
				Spec:       coordinationv1.LeaseSpec{HolderIdentity: &peer},
			}, metav1.CreateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			live := func() bool {
				peers, err := d.listLivePeers(t.Context(), dur)
				if err != nil {
					t.Fatal(err)
				}
				return slices.Contains(peers, peer)
			}
			renew := func() {
				now := metav1.NewMicroTime(time.Now().Add(skew))
				lease.Spec.RenewTime = &now
				if lease, err = leases.CoordinationV1().Leases("ns").Update(t.Context(), lease, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			renew()
			live() // unknown so far
			for range 3 {
				time.Sleep(dur / 2)
				renew()
				if !live() {
					t.Fatal("peer that renews its lease counts as gone")
				}
			}
			time.Sleep(dur + 50*time.Millisecond)
			if live() {
				t.Fatal("peer that stopped renewing counts as live")
			}
			if err := leases.CoordinationV1().Leases("ns").Delete(t.Context(), peer, metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			live()
			if len(d.seen) != 0 {
				t.Fatalf("deleted lease still retained in seen map: %v", d.seen)
			}
		})
	}
}
