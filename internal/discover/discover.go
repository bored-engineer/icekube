// Package discover finds the managed Kubernetes clusters of cloud accounts and writes a
// kubeconfig for them. Any failed request fails the whole run, since clusters that are
// missing from the result count as removed.
package discover

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/config"
)

const (
	// maxParallel bounds the simultaneous requests per source.
	maxParallel = 8
	// maxConfigMapBytes is the limit of the API server on all data of a ConfigMap.
	maxConfigMapBytes = 1 << 20
)

// cluster is an entry of the kubeconfig.
type cluster struct {
	name   string // of the context, which becomes __cluster
	server string
	ca     []byte   // empty for publicly trusted certificates
	login  []string // arguments of "icekube token" with the identity to use
	meta   cloudauth.Metadata
}

// finder holds the endpoints that tests replace.
type finder struct {
	http      *http.Client
	gke       string
	assets    string
	azure     string
	retryWait time.Duration
	logger    *slog.Logger
}

type source struct {
	name       string
	allowEmpty bool
	find       func(context.Context) ([]cluster, error)
}

// Kubeconfig returns a kubeconfig with the clusters of all sources that the
// configuration does not exclude.
func Kubeconfig(ctx context.Context, cfg *config.Config, logger *slog.Logger) ([]byte, error) {
	f := &finder{
		http:      &http.Client{Timeout: time.Minute},
		gke:       "https://container.googleapis.com",
		assets:    "https://cloudasset.googleapis.com",
		azure:     "https://management.azure.com",
		retryWait: time.Second,
		logger:    logger,
	}
	return f.kubeconfig(ctx, cfg)
}

func (f *finder) kubeconfig(ctx context.Context, cfg *config.Config) ([]byte, error) {
	if err := cfg.Discovery.Validate(); err != nil {
		return nil, err
	}
	var sources []source
	for i, s := range cfg.Discovery.EKS {
		sources = append(sources, source{fmt.Sprintf("eks[%d]", i), s.AllowEmpty,
			func(ctx context.Context) ([]cluster, error) { return f.findEKS(ctx, s) }})
	}
	for i, s := range cfg.Discovery.GKE {
		sources = append(sources, source{fmt.Sprintf("gke[%d]", i), s.AllowEmpty,
			func(ctx context.Context) ([]cluster, error) { return f.findGKE(ctx, s) }})
	}
	for i, s := range cfg.Discovery.AKS {
		sources = append(sources, source{fmt.Sprintf("aks[%d]", i), s.AllowEmpty,
			func(ctx context.Context) ([]cluster, error) { return f.findAKS(ctx, s) }})
	}

	// All sources run to the end, so that one run reports the problems of every one.
	found := make([][]cluster, len(sources))
	errs := make([]error, len(sources))
	var g errgroup.Group
	for i, s := range sources {
		g.Go(func() error {
			clusters, err := s.find(ctx)
			if err == nil && len(clusters) == 0 && !s.allowEmpty {
				// Some APIs leave out what the identity may not see.
				err = errors.New("no clusters found; check the permissions, or set allowEmpty")
			}
			if err != nil {
				errs[i] = fmt.Errorf("discovery.%s: %w", s.name, err)
			}
			found[i] = clusters
			return nil
		})
	}
	_ = g.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	out := clientcmdapi.NewConfig()
	for i, s := range sources {
		added := 0
		for _, c := range found[i] {
			if !cfg.MatchCluster(c.name) {
				continue
			}
			if _, dup := out.Contexts[c.name]; dup {
				f.logger.Warn("cluster found more than once; using the first source", "context", c.name, "source", s.name)
				continue
			}
			added++
			extensions, err := c.meta.Extension()
			if err != nil {
				return nil, fmt.Errorf("metadata of %s: %w", c.name, err)
			}
			// Clusters with the same identity share a user; the rest is in the metadata.
			user := strings.Join(c.login, " ")
			out.Clusters[c.name] = &clientcmdapi.Cluster{Server: c.server, CertificateAuthorityData: c.ca, Extensions: extensions}
			out.Contexts[c.name] = &clientcmdapi.Context{Cluster: c.name, AuthInfo: user}
			out.AuthInfos[user] = &clientcmdapi.AuthInfo{Exec: &clientcmdapi.ExecConfig{
				APIVersion:         "client.authentication.k8s.io/v1",
				InteractiveMode:    clientcmdapi.NeverExecInteractiveMode,
				Command:            "icekube",
				Args:               append([]string{"token"}, c.login...),
				ProvideClusterInfo: true,
			}}
		}
		f.logger.Info("searched source", "source", s.name, "found", len(found[i]), "added", added)
	}
	if len(out.Contexts) == 0 {
		return nil, errors.New("no clusters left after clusterInclude and clusterExclude")
	}
	return clientcmd.Write(*out)
}

// parallel calls fn for each item and returns the results in the same order.
func parallel[T any](ctx context.Context, items []T, fn func(context.Context, T) ([]cluster, error)) ([]cluster, error) {
	results := make([][]cluster, len(items))
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(maxParallel)
	for i, item := range items {
		g.Go(func() (err error) {
			results[i], err = fn(ctx, item)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	var all []cluster
	for _, r := range results {
		all = append(all, r...)
	}
	return all, nil
}

func decodeCA(name, data string) ([]byte, error) {
	ca, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return nil, fmt.Errorf("certificate authority of %s: %w", name, err)
	}
	return ca, nil
}

// WriteFile atomically replaces a file, or writes to stdout if path is "-".
func WriteFile(path string, kubeconfig []byte) error {
	if path == "-" {
		_, err := os.Stdout.Write(kubeconfig)
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".kubeconfig-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(kubeconfig); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// WriteConfigMap updates the ConfigMap in the cluster this process runs in.
func WriteConfigMap(ctx context.Context, d config.DiscoveryConfig, kubeconfig []byte, logger *slog.Logger) error {
	restCfg, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("writing a ConfigMap (use --output for a file): %w", err)
	}
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return err
	}
	if d.Namespace == "" {
		raw, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
		if err != nil {
			return fmt.Errorf("find namespace of the pod: %w", err)
		}
		d.Namespace = strings.TrimSpace(string(raw))
	}
	return writeConfigMap(ctx, client, d, string(kubeconfig), logger)
}

func writeConfigMap(ctx context.Context, client kubernetes.Interface, d config.DiscoveryConfig, kubeconfig string, logger *slog.Logger) error {
	if len(kubeconfig) > maxConfigMapBytes {
		return fmt.Errorf("the kubeconfig has %d bytes, more than the %d that fit into a ConfigMap; "+
			"split the clusters between several installations", len(kubeconfig), maxConfigMapBytes)
	}
	api := client.CoreV1().ConfigMaps(d.Namespace)
	cm, err := api.Get(ctx, d.ConfigMap, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		_, err = api.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: d.ConfigMap},
			Data:       map[string]string{d.Key: kubeconfig},
		}, metav1.CreateOptions{})
	case err != nil:
	case cm.Data[d.Key] == kubeconfig:
		logger.Info("kubeconfig is unchanged", "configmap", d.ConfigMap)
		return nil
	default:
		if cm.Data == nil {
			cm.Data = make(map[string]string)
		}
		cm.Data[d.Key] = kubeconfig
		_, err = api.Update(ctx, cm, metav1.UpdateOptions{})
	}
	if err != nil {
		return fmt.Errorf("write ConfigMap %s/%s: %w", d.Namespace, d.ConfigMap, err)
	}
	logger.Info("wrote kubeconfig", "configmap", d.ConfigMap, "bytes", len(kubeconfig))
	return nil
}
