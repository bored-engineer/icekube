package k8s

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

// DiscoveredResource describes a single resource exposed by a Kubernetes cluster.
type DiscoveredResource struct {
	Resource   string
	Kind       string
	Namespaced bool
	Verbs      []string
	ShortNames []string
}

// DiscoveredGroupVersion groups all discovered resources under one API group/version.
type DiscoveredGroupVersion struct {
	Group     string
	Version   string
	Resources []DiscoveredResource
}

// NamedCluster mirrors a kubeconfig NamedCluster entry (name + Cluster).
type NamedCluster struct {
	Name    string
	Cluster *clientcmdapi.Cluster
}

// ClusterProbe holds the result of probing a cluster's /version endpoint and
// aggregated API discovery endpoints.
type ClusterProbe struct {
	Cluster      string
	ProbedAt     time.Time
	NamedCluster *NamedCluster
	Version      *version.Info
	APIGroups    []DiscoveredGroupVersion
	Resources    map[schema.GroupVersionResource]DiscoveredResource
	// FailedGroupVersions lists group/versions whose discovery failed (e.g. an
	// unavailable aggregated API), so absence from Resources is inconclusive.
	FailedGroupVersions map[schema.GroupVersion]error
}

// SupportsListWatch reports whether gvr is present on the probed cluster and
// supports both "list" and "watch" verbs.
func (p *ClusterProbe) SupportsListWatch(gvr schema.GroupVersionResource) (DiscoveredResource, bool) {
	if p == nil {
		return DiscoveredResource{}, false
	}
	res, ok := p.Resources[gvr]
	if !ok {
		return DiscoveredResource{}, false
	}
	if len(res.Verbs) == 0 {
		// Some mock/minimal discovery responses omit verbs; treat as supported.
		return res, true
	}
	hasList := slices.Contains(res.Verbs, "list")
	hasWatch := slices.Contains(res.Verbs, "watch")
	return res, hasList && hasWatch
}

// ProbeCluster queries a cluster's /version endpoint and runs Kubernetes
// Aggregated Discovery v2 to determine supported APIs and resources.
//
// probeTimeout bounds TCP dial and HTTP response time so clusters with
// firewall/IP-allowlist drops fail fast with an actionable timeout error.
func ProbeCluster(ctx context.Context, restCfg *rest.Config, contextName, clusterName string, rawCluster *clientcmdapi.Cluster, probeTimeout time.Duration) (*ClusterProbe, error) {
	return ProbeClusterWithClient(ctx, restCfg, nil, contextName, clusterName, rawCluster, probeTimeout)
}

// ProbeClusterWithClient is like ProbeCluster, reusing hc if non-nil so probes
// share the cluster's HTTP/2 connection pool and token cache with streams.
func ProbeClusterWithClient(ctx context.Context, restCfg *rest.Config, hc *http.Client, contextName, clusterName string, rawCluster *clientcmdapi.Cluster, probeTimeout time.Duration) (*ClusterProbe, error) {
	if probeTimeout <= 0 {
		probeTimeout = 10 * time.Second
	}
	var (
		client *discovery.DiscoveryClient
		err    error
	)
	if hc != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, probeTimeout)
		defer cancel()
		client, err = discovery.NewDiscoveryClientForConfigAndClient(restCfg, hc)
	} else {
		probeCfg := rest.CopyConfig(restCfg)
		probeCfg.Timeout = probeTimeout
		client, err = discovery.NewDiscoveryClientForConfig(probeCfg)
	}
	if err != nil {
		return nil, fmt.Errorf("create discovery client: %w", err)
	}
	disc := discovery.ToAggregatedDiscoveryInterfaceWithContext(client)

	var nc *NamedCluster
	if rawCluster != nil {
		cloned := rawCluster.DeepCopy()
		if len(cloned.CertificateAuthorityData) == 0 && cloned.CertificateAuthority != "" {
			if b, err := os.ReadFile(cloned.CertificateAuthority); err == nil {
				cloned.CertificateAuthorityData = b
			}
		}
		// The probe is written to a table; keep proxy credentials out of it.
		if u, err := url.Parse(cloned.ProxyURL); err != nil {
			cloned.ProxyURL = ""
		} else if u.User != nil {
			u.User = nil
			cloned.ProxyURL = u.String()
		}
		nc = &NamedCluster{
			Name:    clusterName,
			Cluster: cloned,
		}
	}

	probe := &ClusterProbe{
		Cluster:      contextName,
		ProbedAt:     time.Now().UTC(),
		NamedCluster: nc,
		Resources:    make(map[schema.GroupVersionResource]DiscoveredResource),
	}

	ver, err := disc.ServerVersionWithContext(ctx)
	if err != nil {
		if isTimeoutErr(err) {
			return nil, fmt.Errorf("probe server version timed out after %s (check network connectivity or cluster IP allowlist): %w", probeTimeout, transportFailure(err))
		}
		return nil, fmt.Errorf("probe server version: %w", transportFailure(err))
	}
	probe.Version = ver

	// Aggregated Discovery (v2) — fetches all groups & resources in 1-2 requests.
	_, resourcesByGV, failedGVs, err := disc.GroupsAndMaybeResourcesWithContext(ctx)
	if err != nil {
		if isTimeoutErr(err) {
			return nil, fmt.Errorf("aggregated discovery timed out after %s: %w", probeTimeout, err)
		}
		return nil, fmt.Errorf("aggregated discovery: %w", err)
	}

	if resourcesByGV == nil {
		return nil, errors.New("cluster must support Kubernetes Aggregated Discovery v2")
	}
	populateFromResourceMap(probe, resourcesByGV)
	probe.FailedGroupVersions = failedGVs
	return probe, nil
}

func isTimeoutErr(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func populateFromResourceMap(probe *ClusterProbe, byGV map[schema.GroupVersion]*metav1.APIResourceList) {
	gvs := make([]schema.GroupVersion, 0, len(byGV))
	for gv := range byGV {
		gvs = append(gvs, gv)
	}
	slices.SortFunc(gvs, func(a, b schema.GroupVersion) int {
		if c := cmp.Compare(a.Group, b.Group); c != 0 {
			return c
		}
		return cmp.Compare(a.Version, b.Version)
	})

	for _, gv := range gvs {
		list := byGV[gv]
		if list == nil {
			continue
		}
		var resList []DiscoveredResource
		for _, r := range list.APIResources {
			// Skip subresources (e.g., pods/status, pods/log).
			if strings.Contains(r.Name, "/") {
				continue
			}
			verbs := slices.Clone([]string(r.Verbs))
			slices.Sort(verbs)
			shortNames := slices.Clone(r.ShortNames)
			slices.Sort(shortNames)

			dr := DiscoveredResource{
				Resource:   r.Name,
				Kind:       r.Kind,
				Namespaced: r.Namespaced,
				Verbs:      verbs,
				ShortNames: shortNames,
			}
			resList = append(resList, dr)
			probe.Resources[schema.GroupVersionResource{
				Group:    gv.Group,
				Version:  gv.Version,
				Resource: r.Name,
			}] = dr
		}
		slices.SortFunc(resList, func(a, b DiscoveredResource) int {
			return cmp.Compare(a.Resource, b.Resource)
		})
		probe.APIGroups = append(probe.APIGroups, DiscoveredGroupVersion{
			Group:     gv.Group,
			Version:   gv.Version,
			Resources: resList,
		})
	}
}
