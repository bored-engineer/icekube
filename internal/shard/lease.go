package shard

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
)

const peerLeaseLabelKey = "app.kubernetes.io/component"
const peerLeaseLabelVal = "icekube-peer"
const peerLeaseGroupKey = "app.kubernetes.io/instance"

// abandonedAfter is how long after its last renewal a Lease is deleted.
const abandonedAfter = time.Hour

// LeasePeerDiscoverer maintains a heartbeat Kubernetes Lease for this worker pod
// and periodically discovers live sibling worker pods for dynamic Rendezvous Hashing
// when running as a Deployment instead of a StatefulSet.
type LeasePeerDiscoverer struct {
	Client        kubernetes.Interface
	Namespace     string
	Group         string // only Leases of the same group are peers; may be empty
	Self          string
	LeaseDuration time.Duration
	RenewInterval time.Duration
	Logger        *slog.Logger

	seen map[string]renewal // by Lease name; only used by Run
}

// renewal is the last known renewal of a Lease.
type renewal struct {
	stamp time.Time // by the clock of its holder
	at    time.Time // by ours
}

// Run continuously renews this pod's Lease and invokes onPeers whenever the
// sorted list of live peer identities changes.
func (d *LeasePeerDiscoverer) Run(ctx context.Context, onPeers func([]string)) error {
	logger := d.Logger
	if logger == nil {
		logger = slog.Default()
	}
	leaseDur := d.LeaseDuration
	if leaseDur <= 0 {
		leaseDur = 30 * time.Second
	}
	renewInt := d.RenewInterval
	if renewInt <= 0 {
		renewInt = leaseDur / 3
	}

	var mu sync.Mutex
	var lastPeers []string
	var expiry *time.Timer
	var validUntil time.Time
	defer func() {
		mu.Lock()
		defer mu.Unlock()
		if expiry != nil {
			expiry.Stop()
		}
		validUntil = time.Time{}
	}()
	syncOnce := func() {
		started := time.Now()
		request, cancel := context.WithTimeout(ctx, renewInt)
		defer cancel()
		// A worker that cannot discover peers must stop advertising itself,
		// otherwise healthy peers keep assigning it clusters it cannot serve.
		peers, err := d.listLivePeers(request, leaseDur)
		if err != nil {
			logger.Warn("failed to list peer leases", "err", err)
			return
		}
		if err := d.renewSelf(request, leaseDur); err != nil {
			logger.Warn("failed to renew peer heartbeat lease", "self", d.Self, "err", err)
			return
		}
		// The list predates our successful create or renewal.
		if !slices.Contains(peers, d.Self) {
			peers = append(peers, d.Self)
			slices.Sort(peers)
		}
		// Expire independently of blocked API requests. Only a successful renewal
		// and a complete peer list authorize work.
		until := started.Add(leaseDur)
		mu.Lock()
		defer mu.Unlock()
		if !time.Now().Before(until) {
			return
		}
		if expiry != nil {
			expiry.Stop()
		}
		validUntil = until
		expiry = time.AfterFunc(time.Until(until), func() {
			mu.Lock()
			defer mu.Unlock()
			if !validUntil.Equal(until) {
				return
			}
			lastPeers = nil
			logger.Warn("lease peer discovery expired, relinquishing clusters")
			onPeers(nil)
		})
		if !slices.Equal(peers, lastPeers) {
			lastPeers = peers
			logger.Info("updated live peer set", "peers", peers)
			onPeers(peers)
		}
	}

	syncOnce()
	ticker := time.NewTicker(renewInt)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			// Best-effort delete of our heartbeat Lease so surviving peers fail over immediately.
			delCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = d.Client.CoordinationV1().Leases(d.Namespace).Delete(delCtx, d.leaseName(), metav1.DeleteOptions{})
			cancel()
			return ctx.Err()
		case <-ticker.C:
			syncOnce()
		}
	}
}

func (d *LeasePeerDiscoverer) labels() map[string]string {
	labels := map[string]string{peerLeaseLabelKey: peerLeaseLabelVal}
	if d.Group != "" {
		labels[peerLeaseGroupKey] = d.Group
	}
	return labels
}

func (d *LeasePeerDiscoverer) leaseName() string {
	if d.Group != "" {
		// Bound the name even for long pod and group names.
		sum := sha256.Sum256([]byte(d.Group + "\x00" + d.Self))
		return fmt.Sprintf("icekube-group-%x", sum[:20])
	}
	return "icekube-peer-" + d.Self
}

func (d *LeasePeerDiscoverer) renewSelf(ctx context.Context, leaseDur time.Duration) error {
	leases := d.Client.CoordinationV1().Leases(d.Namespace)
	now := metav1.NewMicroTime(time.Now().UTC())
	durSec := max(1, int32((leaseDur+time.Second-1)/time.Second))

	existing, err := leases.Get(ctx, d.leaseName(), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		lease := &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name:      d.leaseName(),
				Namespace: d.Namespace,
				Labels:    d.labels(),
			},
			Spec: coordinationv1.LeaseSpec{
				HolderIdentity:       &d.Self,
				LeaseDurationSeconds: &durSec,
				AcquireTime:          &now,
				RenewTime:            &now,
			},
		}
		_, err = leases.Create(ctx, lease, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}

	if existing.Labels == nil {
		existing.Labels = make(map[string]string)
	}
	maps.Copy(existing.Labels, d.labels())
	existing.Spec.HolderIdentity = &d.Self
	existing.Spec.LeaseDurationSeconds = &durSec
	existing.Spec.RenewTime = &now
	_, err = leases.Update(ctx, existing, metav1.UpdateOptions{})
	return err
}

func (d *LeasePeerDiscoverer) listLivePeers(ctx context.Context, defaultDur time.Duration) ([]string, error) {
	selector := labels.SelectorFromSet(d.labels()).String()
	if d.Group == "" {
		selector += ",!" + peerLeaseGroupKey
	}
	list, err := d.Client.CoordinationV1().Leases(d.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector,
	})
	if err != nil {
		return nil, err
	}

	now := time.Now()
	if d.seen == nil {
		d.seen = make(map[string]renewal)
	}
	present := make(map[string]bool, len(list.Items))
	var peers []string
	for _, l := range list.Items {
		present[l.Name] = true
		if l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity == "" || l.Spec.RenewTime == nil {
			continue
		}
		dur := defaultDur
		if l.Spec.LeaseDurationSeconds != nil && *l.Spec.LeaseDurationSeconds > 0 {
			dur = time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second
		}
		// Clocks of nodes can differ by more than a Lease lasts. Compare them only for a
		// Lease that is new to us, and from then on measure when its renewals arrive.
		last, known := d.seen[l.Name]
		if stamp := l.Spec.RenewTime.Time; !known || !stamp.Equal(last.stamp) {
			last = renewal{stamp: stamp, at: now}
			if !known && stamp.Before(now) {
				last.at = stamp
			}
			d.seen[l.Name] = last
		}
		if now.Sub(last.at) <= dur {
			peers = append(peers, *l.Spec.HolderIdentity)
		} else if now.Sub(last.at) > max(abandonedAfter, dur) {
			// Left behind by a pod that was killed; nothing else would remove it.
			_ = d.Client.CoordinationV1().Leases(d.Namespace).Delete(ctx, l.Name, metav1.DeleteOptions{
				Preconditions: &metav1.Preconditions{ResourceVersion: &l.ResourceVersion},
			})
		}
	}
	for name := range d.seen {
		if !present[name] {
			delete(d.seen, name)
		}
	}
	slices.Sort(peers)
	return slices.Compact(peers), nil
}
