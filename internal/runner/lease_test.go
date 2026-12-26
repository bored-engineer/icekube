package runner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/shard"
)

const unreachableKubeconfig = `apiVersion: v1
kind: Config
clusters:
- name: c1
  cluster:
    server: http://127.0.0.1:1
contexts:
- name: c1
  context:
    cluster: c1
`

// A reconcile can block for a long time on shutdowns and tombstone scans. The peer
// Lease must keep being renewed meanwhile, or other pods take over this one's shard.
func TestLeaseIsRenewedDuringSlowReconcile(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r := newTestRunner(t, icebergstore.NewStore(newTestCatalog(t)), "append")
	r.cfg.Kubeconfig = filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(r.cfg.Kubeconfig, []byte(unreachableKubeconfig), 0o600); err != nil {
		t.Fatal(err)
	}
	client := fake.NewClientset()
	leases := client.CoordinationV1().Leases("icekube")
	r.SetLeaseDiscoverer(&shard.LeasePeerDiscoverer{
		Client: client, Namespace: "icekube", Self: "pod-a", LeaseDuration: 30 * time.Second, RenewInterval: 20 * time.Millisecond,
	})

	r.mu.Lock() // Stands in for a reconcile that is stuck.
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	renewedAfter := func(after time.Time) time.Time {
		t.Helper()
		for ctx.Err() == nil {
			if l, err := leases.Get(ctx, "icekube-peer-pod-a", metav1.GetOptions{}); err == nil && l.Spec.RenewTime.After(after) {
				return l.Spec.RenewTime.Time
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("Lease was not renewed while a reconcile was in progress")
		return time.Time{}
	}
	renewedAfter(time.Time{})

	// A peer joining triggers another reconcile request.
	peer, dur, now := "pod-b", int32(30), metav1.NewMicroTime(time.Now())
	if _, err := leases.Create(ctx, &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "icekube-peer-pod-b", Labels: map[string]string{"app.kubernetes.io/component": "icekube-peer"}},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: &peer, LeaseDurationSeconds: &dur, RenewTime: &now},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for sawPeer := false; !sawPeer; {
		if ctx.Err() != nil {
			t.Fatal("peer change was not observed while a reconcile was in progress")
		}
		r.stateMu.Lock()
		sawPeer = len(r.activePeers) == 2
		r.stateMu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	renewedAfter(time.Now())

	r.mu.Unlock()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// A starting pod must learn about its peers before claiming clusters, but still
// work if discovery is unavailable.
func TestLeaseModeWaitsForPeers(t *testing.T) {
	for name, listErr := range map[string]error{"slow": nil, "failing": errors.New("forbidden")} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			self, peer := "pod-a", "pod-b"
			if shard.Owner("c1", []string{self, peer}) == self {
				self, peer = peer, self
			}
			r := newTestRunner(t, icebergstore.NewStore(newTestCatalog(t)), "append")
			r.cfg.Kubeconfig = filepath.Join(t.TempDir(), "kubeconfig")
			if err := os.WriteFile(r.cfg.Kubeconfig, []byte(unreachableKubeconfig), 0o600); err != nil {
				t.Fatal(err)
			}
			if listErr != nil {
				r.peerWait = 200 * time.Millisecond
			}
			client := fake.NewClientset()
			dur, now := int32(30), metav1.NewMicroTime(time.Now())
			if _, err := client.CoordinationV1().Leases("icekube").Create(ctx, &coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: "icekube-peer-" + peer, Labels: map[string]string{"app.kubernetes.io/component": "icekube-peer"}},
				Spec:       coordinationv1.LeaseSpec{HolderIdentity: &peer, LeaseDurationSeconds: &dur, RenewTime: &now},
			}, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			client.PrependReactor("list", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
				time.Sleep(300 * time.Millisecond)
				return listErr != nil, nil, listErr
			})
			r.SetLeaseDiscoverer(&shard.LeasePeerDiscoverer{Client: client, Namespace: "icekube", Self: self})
			var claimed atomic.Bool
			polled := make(chan struct{})
			go func() {
				defer close(polled)
				for ctx.Err() == nil {
					r.mu.Lock()
					if _, ok := r.clusters["c1"]; ok {
						claimed.Store(true)
					}
					r.mu.Unlock()
					time.Sleep(5 * time.Millisecond)
				}
			}()
			if err := r.Run(ctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			<-polled
			if want := listErr != nil; claimed.Load() != want {
				t.Fatalf("claimed a cluster owned by the peer: %v, want %v", claimed.Load(), want)
			}
		})
	}
}

// If the kubeconfig cannot be loaded, the process must exit rather than keep
// renewing its Lease without doing any work.
func TestKubeconfigErrorIsReturnedInLeaseMode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r := newTestRunner(t, icebergstore.NewStore(newTestCatalog(t)), "append")
	r.cfg.Kubeconfig = filepath.Join(t.TempDir(), "missing")
	r.SetLeaseDiscoverer(&shard.LeasePeerDiscoverer{Client: fake.NewClientset(), Namespace: "icekube", Self: "pod-a"})
	if err := r.Run(ctx); !errors.Is(err, os.ErrNotExist) || ctx.Err() != nil {
		t.Fatalf("err=%v timed_out=%v, want a prompt not-exist error", err, ctx.Err() != nil)
	}
}
