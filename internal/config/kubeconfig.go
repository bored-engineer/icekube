package config

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"time"

	"github.com/fsnotify/fsnotify"
	_ "k8s.io/client-go/plugin/pkg/client/auth" // kubeconfig auth-provider plugins (oidc)
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/metrics"
)

// ClusterEntry represents a single cluster resolved from a kubeconfig context.
type ClusterEntry struct {
	Name        string
	ClusterName string
	RawCluster  *clientcmdapi.Cluster
	RestConfig  *rest.Config
	// Fingerprint covers what is needed to connect; a change restarts the cluster.
	Fingerprint string
	// Metadata covers the extensions of the cluster, which are only recorded.
	Metadata string
}

// MatchFunc reports whether to use a context, given its name and those of its cluster.
type MatchFunc func(contextName, clusterName string, cluster *clientcmdapi.Cluster) (bool, error)

// LoadClustersFromKubeconfig parses a kubeconfig file and returns a map of
// context name -> ClusterEntry for all contexts matching the filter function.
// Contexts that cannot be resolved (e.g. an unreadable certificate file) are returned
// in invalid rather than failing the clusters that are usable.
func LoadClustersFromKubeconfig(path string, match MatchFunc) (clusters map[string]ClusterEntry, invalid map[string]error, err error) {
	rawCfg, err := clientcmd.LoadFromFile(path)
	if err != nil {
		return nil, nil, fmt.Errorf("load kubeconfig %s: %w", path, err)
	}
	if len(rawCfg.Contexts) == 0 {
		return nil, nil, fmt.Errorf("kubeconfig %s contains no contexts", path)
	}
	// Like kubectl, resolve relative file paths against the kubeconfig's directory.
	if err := clientcmd.ResolveLocalPaths(rawCfg); err != nil {
		return nil, nil, fmt.Errorf("resolve paths in kubeconfig %s: %w", path, err)
	}

	out := make(map[string]ClusterEntry, len(rawCfg.Contexts))
	invalid = make(map[string]error)
	for ctxName, ctxObj := range rawCfg.Contexts {
		if match != nil && ctxObj != nil {
			cluster := rawCfg.Clusters[ctxObj.Cluster]
			if cluster == nil {
				cluster = &clientcmdapi.Cluster{}
			}
			if selected, err := match(ctxName, ctxObj.Cluster, cluster); err != nil {
				invalid[ctxName] = fmt.Errorf("select context %q: %w", ctxName, err)
				continue
			} else if !selected {
				continue
			}
		}
		overrides := &clientcmd.ConfigOverrides{CurrentContext: ctxName}
		clientCfg := clientcmd.NewDefaultClientConfig(*rawCfg, overrides)
		restCfg, err := clientCfg.ClientConfig()
		if err != nil {
			invalid[ctxName] = fmt.Errorf("build rest.Config for context %q: %w", ctxName, err)
			continue
		}
		// client-go hands out the same object, with the extension of the last cluster, to
		// all contexts that share a user.
		restCfg.ExecProvider = restCfg.ExecProvider.DeepCopy()
		if err := cloudauth.Resolve(restCfg.ExecProvider); err != nil {
			invalid[ctxName] = fmt.Errorf("exec plugin of context %q: %w", ctxName, err)
			continue
		}
		var rawCluster *clientcmdapi.Cluster
		var clusterName string
		if ctxObj != nil {
			clusterName = ctxObj.Cluster
			if c, ok := rawCfg.Clusters[ctxObj.Cluster]; ok && c != nil {
				rawCluster = c.DeepCopy()
			}
		}
		var proxyURL string
		if rawCluster != nil {
			proxyURL = rawCluster.ProxyURL
		}
		fp := fingerprintRestConfig(restCfg, proxyURL)
		wrap, err := cloudauth.WrapTransport(restCfg.ExecProvider)
		if err != nil {
			invalid[ctxName] = fmt.Errorf("exec plugin of context %q: %w", ctxName, err)
			continue
		}
		if wrap != nil {
			restCfg.ExecProvider = nil
			restCfg.Wrap(wrap)
		}
		out[ctxName] = ClusterEntry{
			Name:        ctxName,
			ClusterName: clusterName,
			RawCluster:  rawCluster,
			RestConfig:  restCfg,
			Fingerprint: fp,
			Metadata:    hashExtensions(rawCluster),
		}
	}
	return out, invalid, nil
}

// InCluster returns the cluster that this process runs in, with the ServiceAccount of the
// pod as its user.
func InCluster(name string) (ClusterEntry, error) {
	rc, err := rest.InClusterConfig()
	if err != nil {
		return ClusterEntry{}, fmt.Errorf("no kubeconfig is set, and the cluster of the pod is not available: %w", err)
	}
	return ClusterEntry{
		Name:        name,
		ClusterName: name,
		RawCluster:  &clientcmdapi.Cluster{Server: rc.Host, CertificateAuthority: rc.CAFile},
		RestConfig:  rc,
		Fingerprint: fingerprintRestConfig(rc, ""),
	}, nil
}

func hashExtensions(c *clientcmdapi.Cluster) string {
	if c == nil || len(c.Extensions) == 0 {
		return ""
	}
	b, _ := json.Marshal(c.Extensions)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func fingerprintRestConfig(rc *rest.Config, proxyURL string) string {
	// Hash the connection & auth fields that matter for client lifecycle.
	payload := struct {
		Host            string
		APIPath         string
		Username        string
		Password        string
		BearerToken     string
		BearerTokenFile string
		Impersonate     rest.ImpersonationConfig
		CertFile        string
		KeyFile         string
		CAFile          string
		CertData        []byte
		KeyData         []byte
		CAData          []byte
		ServerName      string
		Insecure        bool
		DisableCompress bool
		ProxyURL        string // rest.Config only exposes it as an opaque func
		ExecProvider    *clientcmdapi.ExecConfig
		ExecMetadata    any // not part of the JSON of ExecProvider
		AuthProvider    *clientcmdapi.AuthProviderConfig
	}{
		Host:            rc.Host,
		APIPath:         rc.APIPath,
		Username:        rc.Username,
		Password:        rc.Password,
		BearerToken:     rc.BearerToken,
		BearerTokenFile: rc.BearerTokenFile,
		Impersonate:     rc.Impersonate,
		CertFile:        rc.CertFile,
		KeyFile:         rc.KeyFile,
		CAFile:          rc.CAFile,
		CertData:        rc.CertData,
		KeyData:         rc.KeyData,
		CAData:          rc.CAData,
		ServerName:      rc.ServerName,
		Insecure:        rc.Insecure,
		DisableCompress: rc.DisableCompression,
		ProxyURL:        proxyURL,
		ExecProvider:    rc.ExecProvider,
		AuthProvider:    rc.AuthProvider,
	}
	if rc.ExecProvider != nil && rc.ExecProvider.ProvideClusterInfo {
		payload.ExecMetadata = rc.ExecProvider.Config
	}
	if rc.BearerTokenFile != "" {
		// client-go reads it again every minute. Kubernetes rotates such tokens about
		// hourly, which should not restart all streams.
		payload.BearerToken = ""
	}
	b, _ := json.Marshal(payload)
	for _, path := range []string{rc.CAFile, rc.CertFile, rc.KeyFile} {
		if path != "" {
			h, err := fileContentHash(path)
			if err != nil {
				h = "unreadable"
			}
			b = append(b, h...)
		}
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// KubeconfigWatcher watches a kubeconfig file on disk (including Kubernetes Secret
// ..data symlink swaps and atomic renames) and invokes onChange whenever the
// validated cluster map changes.
type KubeconfigWatcher struct {
	Path         string
	Match        MatchFunc
	Debounce     time.Duration
	PollInterval time.Duration
	// RemovalGrace is how long a context that disappeared is still published, in case
	// whatever generates the kubeconfig left it out by mistake.
	RemovalGrace time.Duration
	ReloadCh     <-chan struct{} // Optional external trigger (e.g., SIGHUP)
	Logger       *slog.Logger
}

// Run blocks until ctx is canceled, invoking onChange on validated kubeconfig updates.
// It performs an initial load before entering the watch loop.
func (w *KubeconfigWatcher) Run(ctx context.Context, onChange func(map[string]ClusterEntry)) error {
	return w.RunWithConfigured(ctx, func(entries map[string]ClusterEntry, _ map[string]bool) { onChange(entries) })
}

// RunWithConfigured publishes the runnable entries and the full set of
// matching context names together, including temporarily invalid contexts.
func (w *KubeconfigWatcher) RunWithConfigured(ctx context.Context, onChange func(map[string]ClusterEntry, map[string]bool)) error {
	logger := w.Logger
	if logger == nil {
		logger = slog.Default()
	}
	debounce := w.Debounce
	if debounce <= 0 {
		debounce = 500 * time.Millisecond
	}
	pollInterval := w.PollInterval
	if pollInterval <= 0 {
		pollInterval = 30 * time.Second
	}

	lastHash, err := fileContentHash(w.Path)
	if err != nil {
		return fmt.Errorf("hash initial kubeconfig %s: %w", w.Path, err)
	}

	var generation uint64
	var lastGood map[string]ClusterEntry
	// lastInvalid holds the error of each currently invalid context.
	var lastInvalid map[string]string
	missingSince := make(map[string]time.Time)
	// load resolves the kubeconfig. A context that became invalid keeps its last
	// known-good entry: dropping it would look like the cluster was removed, which
	// tombstones all of its objects.
	load := func() (map[string]ClusterEntry, error) {
		clusters, invalid, err := LoadClustersFromKubeconfig(w.Path, w.Match)
		if err != nil {
			return nil, err
		}
		for name, entry := range clusters {
			entry.Fingerprint = fmt.Sprintf("%s:%d", entry.Fingerprint, generation)
			clusters[name] = entry
		}
		var errs []error
		nowInvalid := make(map[string]string, len(invalid))
		for name, ctxErr := range invalid {
			nowInvalid[name] = ctxErr.Error()
			errs = append(errs, ctxErr)
			prev, known := lastGood[name]

			if known {
				clusters[name] = prev
			}
			if lastInvalid[name] != ctxErr.Error() {
				logger.Error("invalid kubeconfig context", "path", w.Path, "context", name, "keeping_last_known_good", known, "err", ctxErr)
			}
		}
		lastInvalid = nowInvalid
		if len(clusters) == 0 && len(errs) > 0 {
			return nil, errors.Join(errs...)
		}
		for name, prev := range lastGood {
			_, present := clusters[name]
			if present || nowInvalid[name] != "" {
				delete(missingSince, name)
				continue
			}
			since, known := missingSince[name]
			if !known {
				since = time.Now()
				missingSince[name] = since
			}
			if time.Since(since) >= w.RemovalGrace {
				delete(missingSince, name)
				continue
			}
			clusters[name] = prev
			if !known {
				logger.Warn("cluster is missing from the kubeconfig; streaming it until the grace period ends",
					"path", w.Path, "context", name, "removal_grace", w.RemovalGrace)
			}
		}
		lastGood = clusters
		return clusters, nil
	}
	initial, err := load()
	if err != nil {
		return err
	}
	publish := func(entries map[string]ClusterEntry) {
		names := make(map[string]bool, len(entries)+len(lastInvalid))
		for name := range entries {
			names[name] = true
		}
		for name := range lastInvalid {
			names[name] = true
		}
		onChange(entries, names)
	}
	publish(initial)

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf("create fsnotify watcher: %w", err)
	}
	defer watcher.Close()

	// Watch the parent directory so atomic renames and Kubernetes Secret ..data
	// symlink swaps are reliably observed.
	dir := filepath.Dir(w.Path)
	if err := watcher.Add(dir); err != nil {
		return fmt.Errorf("watch kubeconfig dir %s: %w", dir, err)
	}

	reload := func(trigger string) {
		h, err := fileContentHash(w.Path)
		if err != nil {
			metrics.KubeconfigReloadsTotal.WithLabelValues("error").Inc()
			logger.Warn("kubeconfig unreadable during reload; keeping last known-good config",
				"path", w.Path, "trigger", trigger, "err", err)
			return
		}
		changed := h != lastHash
		// Referenced credentials can change without a kubeconfig update.
		if trigger == "sighup" {
			generation++
		}
		prev := lastGood
		clusters, err := load()
		if !changed && (err != nil || sameClusters(prev, clusters)) {
			return
		}
		if err != nil {
			metrics.KubeconfigReloadsTotal.WithLabelValues("error").Inc()
			logger.Error("invalid kubeconfig during reload; keeping last known-good config",
				"path", w.Path, "trigger", trigger, "err", err)
			return
		}
		lastHash = h
		metrics.KubeconfigReloadsTotal.WithLabelValues("ok").Inc()
		logger.Info("reloaded kubeconfig", "path", w.Path, "trigger", trigger, "clusters", len(clusters))
		publish(clusters)
	}

	pollTicker := time.NewTicker(pollInterval)
	defer pollTicker.Stop()

	var debounceTimer *time.Timer
	var debounceCh <-chan time.Time

	for {
		select {
		case <-ctx.Done():
			if debounceTimer != nil {
				debounceTimer.Stop()
			}
			return ctx.Err()

		case ev, ok := <-watcher.Events:
			if !ok {
				return nil
			}
			base := filepath.Base(ev.Name)
			targetBase := filepath.Base(w.Path)
			if base != targetBase && base != "..data" {
				continue
			}
			if debounceTimer == nil {
				debounceTimer = time.NewTimer(debounce)
				debounceCh = debounceTimer.C
			} else {
				debounceTimer.Reset(debounce)
			}

		case err, ok := <-watcher.Errors:
			if !ok {
				return nil
			}
			logger.Warn("fsnotify watcher error", "err", err)

		case <-debounceCh:
			debounceTimer = nil
			debounceCh = nil
			reload("fsnotify")

		case <-pollTicker.C:
			reload("poll")

		case <-w.ReloadCh:
			reload("sighup")
		}
	}
}

func sameClusters(a, b map[string]ClusterEntry) bool {
	return maps.EqualFunc(a, b, func(x, y ClusterEntry) bool { return x.Fingerprint == y.Fingerprint && x.Metadata == y.Metadata })
}

func fileContentHash(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}
