package config

import (
	"errors"
	"fmt"
	"github.com/aws/aws-sdk-go-v2/aws/arn"
	"regexp"
	"strings"
	"time"

	"github.com/bored-engineer/icekube/internal/filter"
)

const (
	DefaultSearchTimeout         = 2 * time.Minute
	DefaultMaxConcurrentAccounts = 32
	DefaultMaxConcurrentRequests = 8
)

// DiscoveryConfig configures "icekube discover", which writes a kubeconfig with the
// clusters found in every source. Each list may have any number of entries, with
// different identities, to cover several organizations.
type DiscoveryConfig struct {
	// ConfigMap receives the kubeconfig under Key. Namespace defaults to that of the pod.
	ConfigMap string `yaml:"configMap"`
	Namespace string `yaml:"namespace"`
	Key       string `yaml:"key"`

	// Timeout ends the search. What has not been searched by then counts as failed.
	Timeout time.Duration `yaml:"timeout"`
	// SearchTimeout is for each single account, region, project or cluster, so that one
	// that does not respond cannot use up the time of all others.
	SearchTimeout time.Duration `yaml:"searchTimeout"`
	// MaxConcurrentAccounts limits simultaneous searches per source in different accounts,
	// regions or projects, each of which has its own rate limits. MaxConcurrentRequests is
	// for requests that share one.
	MaxConcurrentAccounts int `yaml:"maxConcurrentAccounts"`
	MaxConcurrentRequests int `yaml:"maxConcurrentRequests"`

	EKS []EKSSource `yaml:"eks"`
	GKE []GKESource `yaml:"gke"`
	AKS []AKSSource `yaml:"aks"`
}

// EKSSource finds the EKS clusters of one AWS account or organization.
type EKSSource struct {
	// RoleARN is assumed first, with ExternalID if set. Empty uses the pod's identity.
	RoleARN    string `yaml:"roleARN"`
	ExternalID string `yaml:"externalID"`
	// Clusters are ARNs. They are read directly, instead of searching accounts and regions.
	Clusters []string `yaml:"clusters"`
	// Regions defaults to those that are enabled in each account and RegionFilter selects.
	Regions      []string        `yaml:"regions"`
	RegionFilter *filter.Regions `yaml:"regionFilter"`
	// AccountRole is the name of a role to assume in the accounts of Clusters, in each of
	// Accounts or, if there are none, in each active account of the organization that AccountFilter selects. Without
	// it, only the account of the identity itself is searched.
	AccountRole string   `yaml:"accountRole"`
	Accounts    []string `yaml:"accounts"`
	// LoginRoleARN is one role to log in to all clusters with, and LoginRole the name of
	// a role to do so with in the account of each cluster. Without either, icekube logs
	// in with the roles that found the cluster.
	LoginRoleARN  string           `yaml:"loginRoleARN"`
	LoginRole     string           `yaml:"loginRole"`
	AccountFilter *filter.Accounts `yaml:"accountFilter"`
	// AllowEmpty accepts finding no clusters, which otherwise counts as a failure.
	AllowEmpty bool `yaml:"allowEmpty"`
}

// GKESource finds the GKE clusters of projects, folders and organizations. Without
// Clusters, Projects and Scopes, it searches all projects that the identity can see.
type GKESource struct {
	// ImpersonateServiceAccount is used instead of the pod's own identity.
	ImpersonateServiceAccount string `yaml:"impersonateServiceAccount"`
	// Clusters are "projects/ID/locations/LOCATION/clusters/NAME". They are read directly,
	// instead of searching Projects and Scopes.
	Clusters []string `yaml:"clusters"`
	Projects []string `yaml:"projects"`
	// Scopes are "organizations/NUMBER" or "folders/NUMBER", searched through the Cloud
	// Asset API.
	Scopes []string `yaml:"scopes"`
	// AccountFilter selects from the projects that are not listed in Projects.
	AccountFilter *filter.Accounts `yaml:"accountFilter"`
	// Endpoint is "dns", "ip", or "auto" (default) for DNS if the cluster allows it, or else IP.
	Endpoint   string `yaml:"endpoint"`
	AllowEmpty bool   `yaml:"allowEmpty"`
}

// AKSSource finds the AKS clusters of one Azure tenant.
type AKSSource struct {
	// TenantID defaults to the tenant of the pod's identity.
	TenantID string `yaml:"tenantID"`
	// Cloud is the Azure cloud of the tenant: "public" (default), "china" or "government".
	Cloud string `yaml:"cloud"`
	// ClientID is an application that trusts the tokens of the pod's ServiceAccount, to use
	// instead of the pod's own identity. It needs TenantID.
	ClientID string `yaml:"clientID"`
	// Clusters are resource IDs. They are read directly, instead of searching subscriptions.
	Clusters []string `yaml:"clusters"`
	// Subscriptions defaults to all that the identity can see and AccountFilter selects.
	Subscriptions []string         `yaml:"subscriptions"`
	AccountFilter *filter.Accounts `yaml:"accountFilter"`
	AllowEmpty    bool             `yaml:"allowEmpty"`
	// LocalAccounts also uses clusters without Microsoft Entra ID, by means of a client
	// certificate that has full access to them.
	LocalAccounts bool `yaml:"localAccounts"`
}

var (
	awsAccountID = regexp.MustCompile(`^[0-9]{12}$`)
	gkeScope     = regexp.MustCompile(`^(organizations|folders)/[0-9]+$`)

	eksCluster = regexp.MustCompile(`^arn:aws[a-z-]*:eks:[a-z0-9-]+:([0-9]{12}):cluster/[0-9A-Za-z_-]+$`)
	gkeCluster = regexp.MustCompile(`^projects/[a-z][a-z0-9.:-]*/locations/[a-z0-9-]+/clusters/[a-z0-9-]+$`)
	aksCluster = regexp.MustCompile(`(?i)^/subscriptions/[0-9a-z-]+/resourceGroups/[\w.()-]+/providers/Microsoft\.ContainerService/managedClusters/[\w-]+$`)
)

func (d *DiscoveryConfig) applyDefaults() error {
	if d.ConfigMap == "" {
		d.ConfigMap = "icekube-clusters"
	}
	if d.Timeout <= 0 {
		d.Timeout = DefaultDiscoveryTimeout
	}
	if d.SearchTimeout <= 0 {
		d.SearchTimeout = DefaultSearchTimeout
	}
	if d.MaxConcurrentAccounts <= 0 {
		d.MaxConcurrentAccounts = DefaultMaxConcurrentAccounts
	}
	if d.MaxConcurrentRequests <= 0 {
		d.MaxConcurrentRequests = DefaultMaxConcurrentRequests
	}
	if d.Key == "" {
		d.Key = "kubeconfig"
	}
	for i, s := range d.EKS {
		fail := func(msg string) error { return fmt.Errorf("discovery.eks[%d]: %s", i, msg) }
		if len(s.Clusters) > 0 && (len(s.Accounts)+len(s.Regions) > 0 || s.AccountFilter != nil || s.RegionFilter != nil) {
			return fail("clusters cannot be combined with accounts, regions and their filters; use another entry for those")
		}
		for _, id := range s.Clusters {
			m := eksCluster.FindStringSubmatch(id)
			if m == nil {
				return fail(fmt.Sprintf("invalid cluster %q: must be an ARN like arn:aws:eks:REGION:ACCOUNT:cluster/NAME", id))
			}
			if s.AccountRole == "" && s.RoleARN != "" && !strings.Contains(s.RoleARN, "::"+m[1]+":") {
				return fail(fmt.Sprintf("cluster %q is not in the account of roleARN; set accountRole to a role in its account", id))
			}
		}
		if len(s.Regions) > 0 && s.RegionFilter != nil {
			return fail("regions and regionFilter are mutually exclusive")
		}
		if s.ExternalID != "" && s.RoleARN == "" {
			return fail("externalID needs roleARN")
		}
		if strings.Contains(s.AccountRole, ":") {
			return fail("accountRole must be the name of a role, not an ARN")
		}
		if s.LoginRole != "" && s.LoginRoleARN != "" {
			return fail("loginRole and loginRoleARN are mutually exclusive")
		}
		if strings.Contains(s.LoginRole, ":") {
			return fail("loginRole must be the name of a role, not an ARN")
		}
		if s.LoginRoleARN != "" {
			role, err := arn.Parse(s.LoginRoleARN)
			if err != nil || role.Service != "iam" || !strings.HasPrefix(role.Resource, "role/") {
				return fail("loginRoleARN must be the ARN of an IAM role")
			}
		}
		if s.AccountRole == "" && (len(s.Accounts) > 0 || s.AccountFilter != nil) {
			return fail("accounts and accountFilter need accountRole")
		}
		if len(s.Accounts) > 0 && s.AccountFilter != nil {
			return fail("accounts and accountFilter are mutually exclusive")
		}
		for _, account := range s.Accounts {
			if !awsAccountID.MatchString(account) {
				return fail(fmt.Sprintf("invalid account %q: must be a quoted string of 12 digits", account))
			}
		}
	}
	for i, s := range d.AKS {
		if len(s.Clusters) > 0 && (len(s.Subscriptions) > 0 || s.AccountFilter != nil) {
			return fmt.Errorf("discovery.aks[%d]: clusters cannot be combined with subscriptions and accountFilter; use another entry for those", i)
		}
		for _, id := range s.Clusters {
			if !aksCluster.MatchString(id) {
				return fmt.Errorf("discovery.aks[%d]: invalid cluster %q: must be a resource ID like "+
					"/subscriptions/ID/resourceGroups/GROUP/providers/Microsoft.ContainerService/managedClusters/NAME", i, id)
			}
		}
		if len(s.Subscriptions) > 0 && s.AccountFilter != nil {
			return fmt.Errorf("discovery.aks[%d]: subscriptions and accountFilter are mutually exclusive", i)
		}
		switch s.Cloud {
		case "", "public", "china", "government":
		default:
			return fmt.Errorf("discovery.aks[%d]: invalid cloud %q: must be public, china or government", i, s.Cloud)
		}
		if s.ClientID != "" && s.TenantID == "" {
			return fmt.Errorf("discovery.aks[%d]: clientID needs tenantID", i)
		}
	}
	for i := range d.GKE {
		s := &d.GKE[i]
		if len(s.Clusters) > 0 && (len(s.Projects)+len(s.Scopes) > 0 || s.AccountFilter != nil) {
			return fmt.Errorf("discovery.gke[%d]: clusters cannot be combined with projects, scopes and accountFilter; use another entry for those", i)
		}
		for _, id := range s.Clusters {
			if !gkeCluster.MatchString(id) {
				return fmt.Errorf("discovery.gke[%d]: invalid cluster %q: must be projects/ID/locations/LOCATION/clusters/NAME", i, id)
			}
		}
		if s.AccountFilter != nil && len(s.Projects) > 0 && len(s.Scopes) == 0 {
			return fmt.Errorf("discovery.gke[%d]: projects and accountFilter are mutually exclusive without scopes", i)
		}
		for _, scope := range s.Scopes {
			if !gkeScope.MatchString(scope) {
				return fmt.Errorf("discovery.gke[%d]: invalid scope %q: must be organizations/NUMBER or folders/NUMBER", i, scope)
			}
		}
		if s.Endpoint == "" {
			s.Endpoint = "auto"
		}
		if s.Endpoint != "auto" && s.Endpoint != "dns" && s.Endpoint != "ip" {
			return fmt.Errorf("discovery.gke[%d]: invalid endpoint %q: must be auto, dns or ip", i, s.Endpoint)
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
