package shard

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

func TestAbandonedLeasesAreDeleted(t *testing.T) {
	ctx := context.Background()
	client := fake.NewClientset()
	d := &LeasePeerDiscoverer{Client: client, Namespace: "ns", Self: "a"}
	dur := int32(30)
	for name, age := range map[string]time.Duration{"live": 0, "expired": 5 * time.Minute, "abandoned": 2 * time.Hour} {
		renewed := metav1.NewMicroTime(time.Now().Add(-age))
		if _, err := client.CoordinationV1().Leases("ns").Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: d.labels()},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: &name, LeaseDurationSeconds: &dur, RenewTime: &renewed},
		}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	peers, err := d.listLivePeers(ctx, 30*time.Second)
	if err != nil || len(peers) != 1 || peers[0] != "live" {
		t.Fatalf("peers=%v err=%v, want only live", peers, err)
	}
	for name, wantGone := range map[string]bool{"live": false, "expired": false, "abandoned": true} {
		_, err := client.CoordinationV1().Leases("ns").Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) != wantGone {
			t.Errorf("%s: err=%v, want deleted=%v", name, err, wantGone)
		}
	}
}

// A request that hangs must not keep the Lease from being renewed.
func TestHungLeaseRequestIsRetried(t *testing.T) {
	var requests atomic.Int32
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
		<-release
	}))
	defer srv.Close()
	defer close(release)
	client, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		for requests.Load() < 3 && ctx.Err() == nil {
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	}()
	d := &LeasePeerDiscoverer{Client: client, Namespace: "ns", Self: "a", RenewInterval: 50 * time.Millisecond}
	_ = d.Run(ctx, func([]string) {})
	if n := requests.Load(); n < 3 {
		t.Fatalf("made %d requests, want the hung one to be abandoned", n)
	}
}
