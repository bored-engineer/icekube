package shard

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestLeasePeerDiscoverer(t *testing.T) {
	now := time.Now().UTC()
	dur := int32(30)
	liveHolder := "pod-b"
	staleHolder := "pod-dead"
	liveTime := metav1.NewMicroTime(now.Add(-5 * time.Second))
	staleTime := metav1.NewMicroTime(now.Add(-2 * time.Minute))

	client := fake.NewSimpleClientset(
		&coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "icekube-peer-pod-b",
				Namespace: "icekube",
				Labels:    map[string]string{peerLeaseLabelKey: peerLeaseLabelVal},
			},
			Spec: coordinationv1.LeaseSpec{
				HolderIdentity:       &liveHolder,
				LeaseDurationSeconds: &dur,
				RenewTime:            &liveTime,
			},
		},
		&coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "icekube-peer-pod-dead",
				Namespace: "icekube",
				Labels:    map[string]string{peerLeaseLabelKey: peerLeaseLabelVal},
			},
			Spec: coordinationv1.LeaseSpec{
				HolderIdentity:       &staleHolder,
				LeaseDurationSeconds: &dur,
				RenewTime:            &staleTime,
			},
		},
	)

	d := &LeasePeerDiscoverer{
		Client:        client,
		Namespace:     "icekube",
		Self:          "pod-a",
		LeaseDuration: 30 * time.Second,
		RenewInterval: 50 * time.Millisecond,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	peersCh := make(chan []string, 2)
	go func() {
		_ = d.Run(ctx, func(peers []string) {
			peersCh <- peers
		})
	}()

	select {
	case peers := <-peersCh:
		if !slices.Equal(peers, []string{"pod-a", "pod-b"}) {
			t.Fatalf("got peers=%v, want [pod-a pod-b] (excluding expired pod-dead)", peers)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for peer discovery")
	}
}

func TestLeaseRenewalFailureRelinquishesThenRecovers(t *testing.T) {
	client := fake.NewSimpleClientset()
	var fail atomic.Bool
	client.PrependReactor("update", "leases", func(ktesting.Action) (bool, runtime.Object, error) {
		if fail.Load() {
			return true, nil, errors.New("forbidden")
		}
		return false, nil, nil
	})
	d := &LeasePeerDiscoverer{Client: client, Self: "pod", Namespace: "test", LeaseDuration: 200 * time.Millisecond, RenewInterval: 20 * time.Millisecond}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	changes := make(chan []string, 5)
	go func() { _ = d.Run(ctx, func(peers []string) { changes <- peers }) }()
	for _, want := range [][]string{{"pod"}, nil, {"pod"}} {
		select {
		case got := <-changes:
			if !slices.Equal(got, want) {
				t.Fatalf("got %v want %v", got, want)
			}
			fail.Store(len(want) > 0)
		case <-ctx.Done():
			t.Fatalf("waiting for peers %v", want)
		}
	}
}
