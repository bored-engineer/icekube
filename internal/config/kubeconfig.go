package config

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/fsnotify/fsnotify"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/bored-engineer/icekube/internal/metrics"
)

// ClusterEntry represents a single cluster resolved from a kubeconfig context.
type ClusterEntry struct {
	Name        string
	ClusterName string
	RawCluster  *clientcmdapi.Cluster
	RestConfig  *rest.Config
	Fingerprint string
}

// LoadClustersFromKubeconfig parses a kubeconfig file and returns a map of
// context name -> ClusterEntry for all contexts matching the filter function.
func LoadClustersFromKubeconfig(path string, match func(string) bool) (map[string]ClusterEntry, error) {
	rawCfg, err := clientcmd.LoadFromFile(path)
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig %s: %w", path, err)
	}
	if len(rawCfg.Contexts) == 0 {
		return nil, fmt.Errorf("kubeconfig %s contains no contexts", path)
	}

	out := make(map[string]ClusterEntry, len(rawCfg.Contexts))
	for ctxName, ctxObj := range rawCfg.Contexts {
		if match != nil && !match(ctxName) {
			continue
		}
		overrides := &clientcmd.ConfigOverrides{CurrentContext: ctxName}
		clientCfg := clientcmd.NewDefaultClientConfig(*rawCfg, overrides)
		restCfg, err := clientCfg.ClientConfig()
		if err != nil {
			return nil, fmt.Errorf("build rest.Config for context %q: %w", ctxName, err)
		}
		var rawCluster *clientcmdapi.Cluster
		var clusterName string
		if ctxObj != nil {
			clusterName = ctxObj.Cluster
			if c, ok := rawCfg.Clusters[ctxObj.Cluster]; ok && c != nil {
				rawCluster = c.DeepCopy()
			}
		}
		fp := fingerprintRestConfig(restCfg)
		out[ctxName] = ClusterEntry{
			Name:        ctxName,
			ClusterName: clusterName,
			RawCluster:  rawCluster,
			RestConfig:  restCfg,
			Fingerprint: fp,
		}
	}
	return out, nil
}

func fingerprintRestConfig(rc *rest.Config) string {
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
		ExecProvider    *clientcmdapi.ExecConfig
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
		ExecProvider:    rc.ExecProvider,
		AuthProvider:    rc.AuthProvider,
	}
	b, _ := json.Marshal(payload)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// KubeconfigWatcher watches a kubeconfig file on disk (including Kubernetes Secret
// ..data symlink swaps and atomic renames) and invokes onChange whenever the
// validated cluster map changes.
type KubeconfigWatcher struct {
	Path         string
	Match        func(string) bool
	Debounce     time.Duration
	PollInterval time.Duration
	ReloadCh     <-chan struct{} // Optional external trigger (e.g., SIGHUP)
	Logger       *slog.Logger
}

// Run blocks until ctx is canceled, invoking onChange on validated kubeconfig updates.
// It performs an initial load before entering the watch loop.
func (w *KubeconfigWatcher) Run(ctx context.Context, onChange func(map[string]ClusterEntry)) error {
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
	initial, err := LoadClustersFromKubeconfig(w.Path, w.Match)
	if err != nil {
		return err
	}
	onChange(initial)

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
		if h == lastHash {
			return
		}
		clusters, err := LoadClustersFromKubeconfig(w.Path, w.Match)
		if err != nil {
			metrics.KubeconfigReloadsTotal.WithLabelValues("error").Inc()
			logger.Error("invalid kubeconfig during reload; keeping last known-good config",
				"path", w.Path, "trigger", trigger, "err", err)
			return
		}
		lastHash = h
		metrics.KubeconfigReloadsTotal.WithLabelValues("ok").Inc()
		logger.Info("reloaded kubeconfig", "path", w.Path, "trigger", trigger, "clusters", len(clusters))
		onChange(clusters)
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

func fileContentHash(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}
