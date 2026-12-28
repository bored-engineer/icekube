// Package discover finds the managed Kubernetes clusters of cloud accounts and writes a
// kubeconfig for them. Failures only affect the part of a cloud where they happen: its
// clusters are taken over from the previous kubeconfig, since those that are missing from
// the result count as removed.
package discover

import (
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/config"
)

// cluster is an entry of the kubeconfig.
type cluster struct {
	name   string // of the context, which becomes _icekube_cluster
	server string
	ca     []byte   // empty for publicly trusted certificates
	login  []string // arguments of "icekube token" with the identity to use
	meta   cloudauth.Metadata
	// state decides whether to use the cluster. Only name and meta matter otherwise.
	state state
}

type state int

const (
	usable state = iota
	// starting clusters are being created and cannot be used yet.
	starting
	// ending clusters are being deleted or are broken for good. They are not added, but
	// stay if they are known, since a missing cluster counts as removed and deleting one
	// can take long or fail.
	ending
)

// finder holds the endpoints that tests replace.
type finder struct {
	http      *http.Client
	gke       string
	assets    string
	projects  string
	azure     string
	retryWait time.Duration
	limits    limits
	logger    *slog.Logger
}

type source struct {
	name       string
	provider   string
	allowEmpty bool
	find       func(context.Context) result
}

// Run searches all sources and updates the kubeconfig in the store. If parts of the search
// failed, it still does that, but returns an error.
func Run(ctx context.Context, cfg *config.Config, store Store, logger *slog.Logger) error {
	f := &finder{
		http:      &http.Client{Timeout: time.Minute},
		gke:       "https://container.googleapis.com",
		assets:    "https://cloudasset.googleapis.com",
		projects:  "https://cloudresourcemanager.googleapis.com",
		azure:     cloudauth.AzureEndpoint,
		retryWait: time.Second,
		logger:    logger,
	}
	return f.run(ctx, cfg, store)
}

func (f *finder) run(ctx context.Context, cfg *config.Config, store Store) error {
	if err := cfg.Discovery.Validate(); err != nil {
		return err
	}
	f.limits = limits{
		timeout:  cmp.Or(cfg.Discovery.SearchTimeout, config.DefaultSearchTimeout),
		accounts: cmp.Or(cfg.Discovery.MaxConcurrentAccounts, config.DefaultMaxConcurrentAccounts),
		requests: cmp.Or(cfg.Discovery.MaxConcurrentRequests, config.DefaultMaxConcurrentRequests),
	}
	raw, err := store.Load(ctx)
	if err != nil {
		return fmt.Errorf("read the previous kubeconfig: %w", err)
	}
	previous, err := clientcmd.Load(raw)
	if err != nil {
		return fmt.Errorf("parse the previous kubeconfig: %w", err)
	}

	searchCtx, cancel := context.WithTimeout(ctx, cfg.Discovery.Timeout)
	found := f.search(searchCtx, cfg.Discovery)
	cancel()
	if ctx.Err() != nil {
		return ctx.Err() // stopped from outside, which says nothing about the clusters
	}
	out, err := f.merge(cfg, &found, previous)
	if err != nil {
		return err
	}
	kubeconfig, err := clientcmd.Write(*out)
	if err != nil {
		return err
	}
	if err := store.Save(ctx, kubeconfig); err != nil {
		return err
	}
	if len(found.failed) > 0 {
		return fmt.Errorf("discovery is incomplete: %d searches failed; the clusters known from before were kept for those", len(found.failed))
	}
	return nil
}

func (f *finder) search(ctx context.Context, d config.DiscoveryConfig) result {
	var sources []source
	for i, s := range d.EKS {
		sources = append(sources, source{fmt.Sprintf("eks[%d]", i), "eks", s.AllowEmpty,
			func(ctx context.Context) result { return f.findEKS(ctx, s) }})
	}
	for i, s := range d.GKE {
		sources = append(sources, source{fmt.Sprintf("gke[%d]", i), "gke", s.AllowEmpty,
			func(ctx context.Context) result { return f.findGKE(ctx, s) }})
	}
	for i, s := range d.AKS {
		sources = append(sources, source{fmt.Sprintf("aks[%d]", i), "aks", s.AllowEmpty,
			func(ctx context.Context) result { return f.findAKS(ctx, s) }})
	}
	results := make([]result, len(sources))
	var wg sync.WaitGroup
	for i, s := range sources {
		wg.Go(func() { results[i] = s.find(ctx) })
	}
	wg.Wait()

	var all result
	for i, s := range sources {
		r := results[i]
		for _, failed := range r.failed {
			f.logger.Error("search failed", "source", s.name, "scope", failed.scope.String(), "err", failed.err)
		}
		if len(r.clusters) == 0 && !s.allowEmpty && (len(r.searched) > 0 || len(r.failed) == 0) {
			// Some APIs leave out what the identity may not see.
			err := errors.New("no clusters found; check the permissions and accountFilter, or set allowEmpty")
			for _, searched := range r.searched {
				r.fail(searched, err)
			}
			if len(r.searched) == 0 {
				r.fail(scope{provider: s.provider}, err)
			}
			r.searched = nil
			f.logger.Error("search failed", "source", s.name, "err", err) // once for all scopes
		}
		f.logger.Info("searched source", "source", s.name, "found", len(r.clusters), "failed", len(r.failed))
		all.add(r)
	}
	return all
}

// merge returns a kubeconfig with the clusters that were found and those of the previous
// one that may still exist, except for clusters that the configuration excludes.
func (f *finder) merge(cfg *config.Config, found *result, previous *clientcmdapi.Config) (*clientcmdapi.Config, error) {
	out := clientcmdapi.NewConfig()
	seen := make(map[string]bool)
	isEnding := make(map[string]bool)
	indeterminate := make(map[string]bool)
	excluded, kept := 0, 0
	for _, c := range found.clusters {
		if c.state != usable {
			isEnding[c.name] = isEnding[c.name] || c.state == ending
			f.logger.Info("not adding a cluster that is being created or deleted", "context", c.name)
			continue
		}
		if seen[c.name] {
			f.logger.Warn("cluster found more than once; using the first source", "context", c.name)
			continue
		}
		seen[c.name] = true
		extensions, err := c.meta.Extension()
		if err != nil {
			return nil, fmt.Errorf("metadata of %s: %w", c.name, err)
		}
		// Clusters with the same identity share a user; the rest is in the metadata.
		user := strings.Join(c.login, " ")
		entry := &clientcmdapi.Cluster{Server: c.server, CertificateAuthorityData: c.ca, Extensions: extensions}
		if selected, err := cfg.MatchCluster(c.name, c.name, entry); err != nil {
			f.logger.Error("cannot tell whether clusterFilter selects a cluster", "context", c.name, "err", err)
			found.fail(scope{c.meta.Provider, c.meta.Account, c.meta.Location, c.meta.Name, c.meta.ResourceGroup}, err)
			// An exact lookup succeeded, but selection failed at the same scope.
			indeterminate[c.name] = true
			seen[c.name] = false
			continue
		} else if !selected {
			excluded++
			continue
		}
		out.Clusters[c.name] = entry
		out.Contexts[c.name] = &clientcmdapi.Context{Cluster: c.name, AuthInfo: user}
		out.AuthInfos[user] = &clientcmdapi.AuthInfo{Exec: &clientcmdapi.ExecConfig{
			APIVersion:         "client.authentication.k8s.io/v1",
			InteractiveMode:    clientcmdapi.NeverExecInteractiveMode,
			Command:            "icekube",
			Args:               append([]string{"token"}, c.login...),
			ProvideClusterInfo: true,
		}}
	}
	for name, old := range previous.Contexts {
		if old == nil {
			continue
		}
		c, user := previous.Clusters[old.Cluster], previous.AuthInfos[old.AuthInfo]
		if seen[name] || c == nil || user == nil {
			continue
		}
		meta, _ := cloudauth.MetadataOf(c) // without it, the cluster is kept if anything failed
		if !indeterminate[name] && !isEnding[name] && !found.mayStillExist(meta) {
			continue
		}
		if selected, err := cfg.MatchCluster(name, old.Cluster, c); err == nil && !selected {
			continue
		}
		kept++
		if isEnding[name] {
			f.logger.Info("keeping a cluster until it is deleted", "context", name)
		} else {
			f.logger.Warn("keeping a cluster that could not be checked", "context", name)
		}
		out.Clusters[old.Cluster], out.Contexts[name] = c, old
		if _, ok := out.AuthInfos[old.AuthInfo]; !ok {
			out.AuthInfos[old.AuthInfo] = user
		}
	}
	if len(out.Contexts) == 0 && len(found.failed) > 0 {
		return nil, fmt.Errorf("%d searches failed and no clusters are known; nothing was written", len(found.failed))
	}
	if len(out.Contexts) == 0 {
		return nil, errors.New("no clusters found that clusterFilter selects; nothing was written")
	}
	f.logger.Info("discovered clusters", "total", len(out.Contexts), "kept_from_before", kept, "excluded", excluded, "failed_searches", len(found.failed))
	return out, nil
}

func decodeCA(data string) ([]byte, error) {
	ca, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return nil, fmt.Errorf("certificate authority: %w", err)
	}
	return ca, nil
}
