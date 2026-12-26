package cloudauth

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

// MetadataExtension is the only kubeconfig extension of a cluster that exec plugins get
// to see, if they set provideClusterInfo.
const MetadataExtension = "client.authentication.k8s.io/exec"

// Metadata describes a managed cluster. It is stored in MetadataExtension.
type Metadata struct {
	Provider string `json:"provider"` // eks, gke or aks, as in the arguments of New
	// ID is the ARN (EKS), the path of the resource (GKE) or the resource ID (AKS).
	ID            string `json:"id"`
	Account       string `json:"account"` // account, project or subscription
	ResourceGroup string `json:"resourceGroup,omitempty"`
	Location      string `json:"location"`
	Name          string `json:"name"`
	CreatedAt     string `json:"createdAt,omitempty"`
	// ServerID is only set for AKS clusters that do not use AKSServerID.
	ServerID string `json:"serverID,omitempty"`
	// Tags are the tags or, for GKE, the resource labels.
	Tags map[string]string `json:"tags,omitempty"`
}

// Extension returns the extensions of a kubeconfig cluster with this metadata.
func (m Metadata) Extension() (map[string]runtime.Object, error) {
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	return map[string]runtime.Object{MetadataExtension: &runtime.Unknown{Raw: raw, ContentType: runtime.ContentTypeJSON}}, nil
}

// MetadataOf returns the metadata of a kubeconfig cluster, which is empty if it has none.
func MetadataOf(c *clientcmdapi.Cluster) (Metadata, error) {
	if c == nil {
		return Metadata{}, nil
	}
	raw, err := json.Marshal(c.Extensions[MetadataExtension])
	if err != nil {
		return Metadata{}, err
	}
	// The extension may belong to another exec plugin.
	var kind struct{ Provider string }
	if json.Unmarshal(raw, &kind) != nil || kind.Provider == "" {
		return Metadata{}, nil
	}
	var m Metadata
	if err := json.Unmarshal(raw, &m); err != nil {
		return Metadata{}, fmt.Errorf("parse extension %s: %w", MetadataExtension, err)
	}
	return m, nil
}

// withMetadata adds what the metadata says about the cluster to the arguments of New.
// It comes first, so that flags that are already there take precedence.
func withMetadata(args []string, raw []byte) ([]string, error) {
	if len(args) == 0 || len(raw) == 0 {
		return args, nil
	}
	// Anything else, such as a tag that YAML took for a boolean, must not prevent logins.
	var m struct{ Provider, ID, Name, Location, ServerID string }
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("parse cluster metadata in extension %s: %w", MetadataExtension, err)
	}
	if m.Provider != args[0] {
		return args, nil
	}
	if !slices.Contains(args, "--local-account") {
		m.ID = "" // Other logins do not depend on it.
	}
	out := []string{args[0]}
	for _, flag := range []struct{ provider, name, value string }{
		{"eks", "--cluster", m.Name},
		{"eks", "--region", m.Location},
		{"aks", "--server-id", m.ServerID},
		// Azure is not consistent about the case, but any change restarts the streams.
		{"aks", "--resource-id", strings.ToLower(m.ID)},
	} {
		if flag.provider == m.Provider && flag.value != "" {
			out = append(out, flag.name, flag.value)
		}
	}
	return append(out, args[1:]...), nil
}

// MetadataFromExecInfo returns the metadata in KUBERNETES_EXEC_INFO, if any.
func MetadataFromExecInfo(execInfo string) ([]byte, error) {
	if execInfo == "" {
		return nil, nil
	}
	var info struct {
		Spec struct {
			Cluster struct{ Config json.RawMessage }
		}
	}
	if err := json.Unmarshal([]byte(execInfo), &info); err != nil {
		return nil, fmt.Errorf("parse KUBERNETES_EXEC_INFO: %w", err)
	}
	return info.Spec.Cluster.Config, nil
}

func isOwn(exec *clientcmdapi.ExecConfig) bool {
	return exec != nil && filepath.Base(exec.Command) == "icekube" && len(exec.Args) > 0 && exec.Args[0] == "token"
}

// Resolve replaces the metadata given to an "icekube token" plugin with the arguments
// that follow from it, so that only what matters for the login is left. Other plugins
// are not changed.
func Resolve(exec *clientcmdapi.ExecConfig) error {
	if !isOwn(exec) || !exec.ProvideClusterInfo || exec.Config == nil {
		return nil
	}
	raw, err := json.Marshal(exec.Config)
	if err != nil {
		return err
	}
	args, err := withMetadata(exec.Args[1:], raw)
	if err != nil {
		return err
	}
	exec.Args = append([]string{"token"}, args...)
	exec.ProvideClusterInfo, exec.Config = false, nil
	return nil
}
