package config

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// DiscoveryConfig configures "icekube discover", which writes a kubeconfig with the
// clusters found in every source. Each list may have any number of entries, with
// different identities, to cover several organizations.
type DiscoveryConfig struct {
	// ConfigMap receives the kubeconfig under Key. Namespace defaults to that of the pod.
	ConfigMap string `yaml:"configMap"`
	Namespace string `yaml:"namespace"`
	Key       string `yaml:"key"`

	EKS []EKSSource `yaml:"eks"`
	GKE []GKESource `yaml:"gke"`
	AKS []AKSSource `yaml:"aks"`
}

// EKSSource finds the EKS clusters of one AWS account or organization.
type EKSSource struct {
	// RoleARN is assumed first, with ExternalID if set. Empty uses the pod's identity.
	RoleARN    string   `yaml:"roleARN"`
	ExternalID string   `yaml:"externalID"`
	Regions    []string `yaml:"regions"`
	// AccountRole is the name of a role to assume in each of Accounts or, if there are
	// none, in each active account of the organization except ExcludeAccounts. Without
	// it, only the account of the identity itself is searched.
	AccountRole     string   `yaml:"accountRole"`
	Accounts        []string `yaml:"accounts"`
	ExcludeAccounts []string `yaml:"excludeAccounts"`
	// AllowEmpty accepts finding no clusters, which is otherwise an error.
	AllowEmpty bool `yaml:"allowEmpty"`
}

// GKESource finds the GKE clusters of projects, folders and organizations.
type GKESource struct {
	// ImpersonateServiceAccount is used instead of the pod's own identity.
	ImpersonateServiceAccount string   `yaml:"impersonateServiceAccount"`
	Projects                  []string `yaml:"projects"`
	// Scopes are "organizations/NUMBER" or "folders/NUMBER", searched through the Cloud
	// Asset API.
	Scopes []string `yaml:"scopes"`
	// Endpoint is "ip" (default) or "dns".
	Endpoint   string `yaml:"endpoint"`
	AllowEmpty bool   `yaml:"allowEmpty"`
}

// AKSSource finds the AKS clusters of one Azure tenant.
type AKSSource struct {
	// TenantID defaults to the tenant of the pod's identity.
	TenantID string `yaml:"tenantID"`
	// Subscriptions defaults to all that the identity can see.
	Subscriptions []string `yaml:"subscriptions"`
	AllowEmpty    bool     `yaml:"allowEmpty"`
}

var (
	awsAccountID = regexp.MustCompile(`^[0-9]{12}$`)
	gkeScope     = regexp.MustCompile(`^(organizations|folders)/[0-9]+$`)
)

func (d *DiscoveryConfig) applyDefaults() error {
	if d.ConfigMap == "" {
		d.ConfigMap = "icekube-clusters"
	}
	if d.Key == "" {
		d.Key = "kubeconfig"
	}
	for i, s := range d.EKS {
		fail := func(msg string) error { return fmt.Errorf("discovery.eks[%d]: %s", i, msg) }
		if len(s.Regions) == 0 {
			return fail("regions are required")
		}
		if s.ExternalID != "" && s.RoleARN == "" {
			return fail("externalID needs roleARN")
		}
		if strings.Contains(s.AccountRole, ":") {
			return fail("accountRole must be the name of a role, not an ARN")
		}
		if s.AccountRole == "" && len(s.Accounts)+len(s.ExcludeAccounts) > 0 {
			return fail("accounts and excludeAccounts need accountRole")
		}
		if len(s.Accounts) > 0 && len(s.ExcludeAccounts) > 0 {
			return fail("accounts and excludeAccounts are mutually exclusive")
		}
		for _, account := range append(append([]string(nil), s.Accounts...), s.ExcludeAccounts...) {
			if !awsAccountID.MatchString(account) {
				return fail(fmt.Sprintf("invalid account %q: must be a quoted string of 12 digits", account))
			}
		}
	}
	for i := range d.GKE {
		s := &d.GKE[i]
		if len(s.Projects)+len(s.Scopes) == 0 {
			return fmt.Errorf("discovery.gke[%d]: projects or scopes are required", i)
		}
		for _, scope := range s.Scopes {
			if !gkeScope.MatchString(scope) {
				return fmt.Errorf("discovery.gke[%d]: invalid scope %q: must be organizations/NUMBER or folders/NUMBER", i, scope)
			}
		}
		if s.Endpoint == "" {
			s.Endpoint = "ip"
		}
		if s.Endpoint != "ip" && s.Endpoint != "dns" {
			return fmt.Errorf("discovery.gke[%d]: invalid endpoint %q: must be ip or dns", i, s.Endpoint)
		}
	}
	return nil
}

// Validate reports whether there is anything to discover.
func (d *DiscoveryConfig) Validate() error {
	if len(d.EKS)+len(d.GKE)+len(d.AKS) == 0 {
		return errors.New("no sources in discovery.eks, discovery.gke or discovery.aks")
	}
	return nil
}
