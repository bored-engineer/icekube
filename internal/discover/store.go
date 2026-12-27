package discover

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/bored-engineer/icekube/internal/config"
)

// maxConfigMapBytes is the limit of the API server on all data of a ConfigMap.
const maxConfigMapBytes = 1 << 20

// Store holds the kubeconfig. Load returns nothing if there is none yet, and has to be
// called before Save.
type Store interface {
	Load(ctx context.Context) ([]byte, error)
	Save(ctx context.Context, kubeconfig []byte) error
}

// File is the path of a kubeconfig, or "-" to only write it to stdout.
type File string

// Load implements Store.
func (path File) Load(context.Context) ([]byte, error) {
	if path == "-" {
		return nil, nil
	}
	raw, err := os.ReadFile(string(path))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return raw, err
}

// Save implements Store. It replaces the file atomically.
func (path File) Save(_ context.Context, kubeconfig []byte) error {
	if path == "-" {
		_, err := os.Stdout.Write(kubeconfig)
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(string(path)), ".kubeconfig-*")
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
	return os.Rename(tmp.Name(), string(path))
}

type configMap struct {
	client          kubernetes.Interface
	namespace, name string
	key             string
	logger          *slog.Logger

	loaded *corev1.ConfigMap // nil if it does not exist
}

// NewConfigMap returns the configured ConfigMap in the cluster this process runs in.
func NewConfigMap(d config.DiscoveryConfig, logger *slog.Logger) (Store, error) {
	restCfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("writing a ConfigMap (use --output for a file): %w", err)
	}
	restCfg.ContentType = runtime.ContentTypeProtobuf
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, err
	}
	if d.Namespace == "" {
		raw, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
		if err != nil {
			return nil, fmt.Errorf("find namespace of the pod: %w", err)
		}
		d.Namespace = strings.TrimSpace(string(raw))
	}
	return &configMap{client: client, namespace: d.Namespace, name: d.ConfigMap, key: d.Key, logger: logger}, nil
}

func (c *configMap) Load(ctx context.Context) ([]byte, error) {
	cm, err := c.client.CoreV1().ConfigMaps(c.namespace).Get(ctx, c.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	c.loaded = cm
	return []byte(cm.Data[c.key]), nil
}

// Save fails if the ConfigMap changed since Load, as another run may know better.
func (c *configMap) Save(ctx context.Context, kubeconfig []byte) error {
	if len(kubeconfig) > maxConfigMapBytes {
		return fmt.Errorf("the kubeconfig has %d bytes, more than the %d that fit into a ConfigMap; "+
			"split the clusters between several installations", len(kubeconfig), maxConfigMapBytes)
	}
	api := c.client.CoreV1().ConfigMaps(c.namespace)
	var err error
	if c.loaded == nil {
		_, err = api.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: c.name},
			Data:       map[string]string{c.key: string(kubeconfig)},
		}, metav1.CreateOptions{})
	} else {
		if c.loaded.Data[c.key] == string(kubeconfig) {
			c.logger.Info("kubeconfig is unchanged", "configmap", c.name)
			return nil
		}
		cm := c.loaded.DeepCopy()
		if cm.Data == nil {
			cm.Data = make(map[string]string)
		}
		cm.Data[c.key] = string(kubeconfig)
		_, err = api.Update(ctx, cm, metav1.UpdateOptions{})
	}
	if err != nil {
		return fmt.Errorf("write ConfigMap %s/%s: %w", c.namespace, c.name, err)
	}
	c.logger.Info("wrote kubeconfig", "configmap", c.name, "bytes", len(kubeconfig))
	return nil
}
