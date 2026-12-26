package shard

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const peerLeaseLabelKey = "app.kubernetes.io/component"
const peerLeaseLabelVal = "icekube-peer"

// LeasePeerDiscoverer maintains a heartbeat Kubernetes Lease for this worker pod
// and periodically discovers live sibling worker pods for dynamic Rendezvous Hashing
// when running as a Deployment instead of a StatefulSet.
type LeasePeerDiscoverer struct {
	Client        kubernetes.Interface
	Namespace     string
	Self          string
	LeaseDuration time.Duration
	RenewInterval time.Duration
	Logger        *slog.Logger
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

	var lastPeers []string
	syncOnce := func() {
		if err := d.renewSelf(ctx, leaseDur); err != nil {
			logger.Warn("failed to renew peer heartbeat lease", "self", d.Self, "err", err)
		}
		peers, err := d.listLivePeers(ctx, leaseDur)
		if err != nil {
			logger.Warn("failed to list live peer leases", "err", err)
			return
		}
		if !slices.Contains(peers, d.Self) {
			peers = append(peers, d.Self)
			slices.Sort(peers)
		}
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

func (d *LeasePeerDiscoverer) leaseName() string {
	return "icekube-peer-" + d.Self
}

func (d *LeasePeerDiscoverer) renewSelf(ctx context.Context, leaseDur time.Duration) error {
	leases := d.Client.CoordinationV1().Leases(d.Namespace)
	now := metav1.NewMicroTime(time.Now().UTC())
	durSec := int32(leaseDur.Seconds())

	existing, err := leases.Get(ctx, d.leaseName(), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		lease := &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name:      d.leaseName(),
				Namespace: d.Namespace,
				Labels:    map[string]string{peerLeaseLabelKey: peerLeaseLabelVal},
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

	existing.Spec.HolderIdentity = &d.Self
	existing.Spec.LeaseDurationSeconds = &durSec
	existing.Spec.RenewTime = &now
	_, err = leases.Update(ctx, existing, metav1.UpdateOptions{})
	return err
}

func (d *LeasePeerDiscoverer) listLivePeers(ctx context.Context, defaultDur time.Duration) ([]string, error) {
	list, err := d.Client.CoordinationV1().Leases(d.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("%s=%s", peerLeaseLabelKey, peerLeaseLabelVal),
	})
	if err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	var peers []string
	for _, l := range list.Items {
		if l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity == "" || l.Spec.RenewTime == nil {
			continue
		}
		dur := defaultDur
		if l.Spec.LeaseDurationSeconds != nil && *l.Spec.LeaseDurationSeconds > 0 {
			dur = time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second
		}
		if now.Sub(l.Spec.RenewTime.Time) <= dur {
			peers = append(peers, *l.Spec.HolderIdentity)
		}
	}
	slices.Sort(peers)
	return peers, nil
}
