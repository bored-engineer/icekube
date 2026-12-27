package cloudauth

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	// DefaultTokenDir is where the chart mounts tokens that Kubernetes issues for the
	// ServiceAccount of the pod, as files named after the cloud that accepts them.
	DefaultTokenDir = "/var/run/secrets/icekube/tokens"

	tokenDirEnv = "ICEKUBE_TOKEN_DIR"
)

// Config says who to become in each cloud with the tokens issued by Kubernetes. It only
// applies to clouds whose own way to identify a pod is not set up.
type Config struct {
	// TokenDir has the files "aws" and "azure"; see DefaultTokenDir.
	TokenDir string `yaml:"tokenDir"`
	AWS      struct {
		// RoleARN is the role of the pod. Without it, the first role of each cluster or
		// discovery source is assumed directly with the token.
		RoleARN string `yaml:"roleARN"`
	} `yaml:"aws"`
	GCP struct {
		// CredentialsFile is a Workload Identity Federation configuration, as written by
		// "gcloud iam workload-identity-pools create-cred-config".
		CredentialsFile string `yaml:"credentialsFile"`
	} `yaml:"gcp"`
	Azure struct {
		ClientID string `yaml:"clientID"`
		TenantID string `yaml:"tenantID"`
	} `yaml:"azure"`
}

// Setup selects how to authenticate to each cloud: with what the cloud set up for the
// pod if there is anything, or else with the tokens issued by Kubernetes. The identity of
// the node is only used if neither exists. The choice is made through the environment
// variables of the SDKs, so that it also applies to the Iceberg catalog and storage. It
// must be called before anything else uses them.
func Setup(ctx context.Context, cfg Config, logger *slog.Logger) error {
	dir := cfg.TokenDir
	if dir == "" {
		dir = tokenDir()
	}
	set := map[string]string{tokenDirEnv: dir} // also for "icekube token" run as a plugin

	aws := "default"
	if source := nativeAWS(); source != "" {
		aws = source
	} else if token, err := existing(filepath.Join(dir, "aws")); err != nil {
		return err
	} else if token != "" {
		aws = "Kubernetes token for the first role of each cluster"
		if cfg.AWS.RoleARN != "" {
			aws = "Kubernetes token"
			set["AWS_WEB_IDENTITY_TOKEN_FILE"], set["AWS_ROLE_ARN"] = token, cfg.AWS.RoleARN
		}
	}

	google := "default"
	if os.Getenv("GOOGLE_APPLICATION_CREDENTIALS") != "" {
		google = "GOOGLE_APPLICATION_CREDENTIALS"
	} else if cfg.GCP.CredentialsFile != "" {
		if onGKEWithWorkloadIdentity(ctx) {
			google = "GKE Workload Identity"
		} else {
			google = "Kubernetes token"
			set["GOOGLE_APPLICATION_CREDENTIALS"] = cfg.GCP.CredentialsFile
		}
	}

	azure := "default"
	if source := firstSet("AZURE_FEDERATED_TOKEN_FILE", "AZURE_CLIENT_SECRET", "AZURE_CLIENT_CERTIFICATE_PATH"); source != "" {
		azure = source
	} else if token, err := existing(filepath.Join(dir, "azure")); err != nil {
		return err
	} else if token != "" {
		azure = "Kubernetes token"
		set["AZURE_FEDERATED_TOKEN_FILE"] = token
		if cfg.Azure.ClientID != "" {
			set["AZURE_CLIENT_ID"] = cfg.Azure.ClientID
		}
		if cfg.Azure.TenantID != "" {
			set["AZURE_TENANT_ID"] = cfg.Azure.TenantID
		}
	}

	for name, value := range set {
		if err := os.Setenv(name, value); err != nil {
			return fmt.Errorf("set %s: %w", name, err)
		}
	}
	logger.Info("selected cloud credentials", "aws", aws, "gcp", google, "azure", azure)
	return nil
}

func tokenDir() string {
	if dir := os.Getenv(tokenDirEnv); dir != "" {
		return dir
	}
	return DefaultTokenDir
}

// existing returns path if there is such a file, or else nothing.
func existing(path string) (string, error) {
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		return "", nil
	} else if err != nil {
		return "", err
	}
	return path, nil
}

func firstSet(names ...string) string {
	for _, name := range names {
		if os.Getenv(name) != "" {
			return name
		}
	}
	return ""
}

// nativeAWS returns the variable that gives this process AWS credentials: static keys, a
// profile, IRSA, or EKS Pod Identity. The role of an EC2 node does not count, as it
// belongs to all pods on the node.
func nativeAWS() string {
	return firstSet("AWS_ACCESS_KEY_ID", "AWS_PROFILE", "AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE",
		"AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
}

// awsToken returns the token to assume the first role of a cluster with, if this process
// has no AWS credentials of its own that can do that. Its own identity is preferred, but
// cannot assume roles of another partition.
func awsToken(role string) (string, error) {
	if own, other := ownPartition(), rolePartition(role); nativeAWS() != "" && (own == "" || other == "" || own == other) {
		return "", nil
	}
	return existing(filepath.Join(tokenDir(), "aws"))
}

// ownPartition returns the partition of the identity of this process, or nothing if
// unknown.
func ownPartition() string {
	if partition := rolePartition(os.Getenv("AWS_ROLE_ARN")); partition != "" {
		return partition
	}
	if region := cmp.Or(os.Getenv("AWS_REGION"), os.Getenv("AWS_DEFAULT_REGION")); region != "" {
		return AWSPartition(region)
	}
	return ""
}

// onGKEWithWorkloadIdentity reports whether the metadata server is the one of GKE, which
// identifies pods, and not that of the VM, which identifies the node.
func onGKEWithWorkloadIdentity(ctx context.Context) bool {
	host := os.Getenv("GCE_METADATA_HOST")
	if host == "" {
		host = "169.254.169.254"
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+host+"/computeMetadata/v1/", nil)
	if err != nil {
		return false
	}
	req.Header.Set("Metadata-Flavor", "Google")
	client := &http.Client{Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.Header.Get("Metadata-Flavor") == "Google" && strings.Contains(resp.Header.Get("Server"), "GKE")
}
