// Package cloudauth obtains Kubernetes API tokens from the identity of the running
// process for managed clusters, like the helper binaries that the kubeconfigs of the
// cloud providers normally run, none of which are in the icekube image.
package cloudauth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	"google.golang.org/api/impersonate"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientauthv1 "k8s.io/client-go/pkg/apis/clientauthentication/v1"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/client-go/transport"
)

const (
	// Usage describes the arguments of New.
	Usage = `usage:
  icekube token eks --cluster NAME --region REGION [--role-arn ARN]... [--external-id ID]
  icekube token gke [--impersonate-service-account EMAIL]
  icekube token aks [--tenant-id ID] [--server-id ID]
--cluster, --region and --server-id default to the metadata from "icekube discover", if
the kubeconfig sets provideClusterInfo. Several --role-arn are assumed one after the other; --external-id is for the first.`

	// AKSServerID is the application ID of the API servers of all AKS clusters.
	AKSServerID = "6dae42f8-4368-4678-94ff-3960e28e3630"

	// EKS accepts tokens for 15 minutes.
	eksTokenLifetime = 14 * time.Minute

	requestTimeout = 15 * time.Second
)

type tokenFunc func(context.Context) (*oauth2.Token, error)

func (f tokenFunc) Token() (*oauth2.Token, error) {
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	return f(ctx)
}

// New returns the source of tokens described by the arguments of "icekube token" and the
// metadata of the cluster, if any. It
// only validates them; credentials are first looked up when a token is requested.
func New(args []string, metadata []byte) (oauth2.TokenSource, error) {
	args, err := withMetadata(args, metadata)
	if err != nil {
		return nil, err
	}
	if len(args) == 0 {
		return nil, errors.New("missing provider: want eks, gke or aks")
	}
	provider := args[0]
	fs := flag.NewFlagSet("token "+provider, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var source tokenFunc
	validate := func() error { return nil }
	switch provider {
	case "eks":
		cluster := fs.String("cluster", "", "")
		region := fs.String("region", "", "")
		externalID := fs.String("external-id", "", "")
		var roles []string
		fs.Func("role-arn", "", func(role string) error {
			roles = append(roles, role)
			return nil
		})
		validate = func() error {
			if *cluster == "" || *region == "" {
				return errors.New("token eks: --cluster and --region are required")
			}
			return nil
		}
		source = func(ctx context.Context) (*oauth2.Token, error) {
			return eksToken(ctx, *cluster, *region, *externalID, roles)
		}
	case "gke":
		account := fs.String("impersonate-service-account", "", "")
		source = func(context.Context) (*oauth2.Token, error) { return gkeToken(*account) }
	case "aks":
		serverID := fs.String("server-id", AKSServerID, "")
		tenantID := fs.String("tenant-id", "", "")
		source = func(ctx context.Context) (*oauth2.Token, error) { return aksToken(ctx, *tenantID, *serverID) }
	default:
		return nil, fmt.Errorf("unknown provider %q: want eks, gke or aks", provider)
	}
	if err := fs.Parse(args[1:]); err != nil {
		return nil, fmt.Errorf("token %s: %w", provider, err)
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("token %s: unexpected arguments %q", provider, fs.Args())
	}
	if err := validate(); err != nil {
		return nil, err
	}
	return source, nil
}

// WrapTransport returns a transport wrapper that authenticates like the exec plugin
// does, or nil if it is not "icekube token". Running the command would start a process
// per cluster, all at the same time after a restart. Call Resolve first.
func WrapTransport(exec *clientcmdapi.ExecConfig) (transport.WrapperFunc, error) {
	if !isOwn(exec) {
		return nil, nil
	}
	if len(exec.Env) > 0 {
		return nil, nil // Only a process of its own can have another environment.
	}
	source, err := New(exec.Args[1:], nil)
	if err != nil {
		return nil, err
	}
	return transport.ResettableTokenSourceWrapTransport(transport.NewCachedTokenSource(source)), nil
}

// WriteExecCredential writes a token in the format expected from exec plugins.
// execInfo is the value of KUBERNETES_EXEC_INFO, if any.
func WriteExecCredential(w io.Writer, source oauth2.TokenSource, execInfo string) error {
	apiVersion := clientauthv1.SchemeGroupVersion.String()
	if execInfo != "" {
		var info metav1.TypeMeta
		if err := json.Unmarshal([]byte(execInfo), &info); err != nil {
			return fmt.Errorf("parse KUBERNETES_EXEC_INFO: %w", err)
		}
		// The fields used here are the same in v1beta1.
		if info.APIVersion == clientauthv1.GroupName+"/v1beta1" {
			apiVersion = info.APIVersion
		}
	}
	token, err := source.Token()
	if err != nil {
		return err
	}
	expiry := metav1.NewTime(token.Expiry)
	return json.NewEncoder(w).Encode(clientauthv1.ExecCredential{
		TypeMeta: metav1.TypeMeta{APIVersion: apiVersion, Kind: "ExecCredential"},
		Status:   &clientauthv1.ExecCredentialStatus{Token: token.AccessToken, ExpirationTimestamp: &expiry},
	})
}

// cache shares credentials between clusters, as each performs its own requests.
type cache[T any] struct {
	mu     sync.Mutex
	values map[string]T
}

func (c *cache[T]) get(key string, create func() (T, error)) (T, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.values[key]; ok {
		return v, nil
	}
	v, err := create()
	if err != nil {
		return v, err
	}
	if c.values == nil {
		c.values = make(map[string]T)
	}
	c.values[key] = v
	return v, nil
}

var (
	awsConfigs   cache[aws.Config]
	googleTokens cache[oauth2.TokenSource]
	azureCreds   cache[azcore.TokenCredential]
)

// AWSConfig returns the config for a region with the default credentials of the process,
// or those of the last role after assuming all of them in order. An external ID applies
// to the first role, the one that another organization would grant.
func AWSConfig(ctx context.Context, region, externalID string, roles ...string) (aws.Config, error) {
	key := strings.Join(append([]string{region, externalID}, roles...), " ")
	return awsConfigs.get(key, func() (aws.Config, error) {
		cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
		if err != nil {
			return cfg, err
		}
		for i, role := range roles {
			provider := stscreds.NewAssumeRoleProvider(sts.NewFromConfig(cfg), role, func(o *stscreds.AssumeRoleOptions) {
				if i == 0 && externalID != "" {
					o.ExternalID = aws.String(externalID)
				}
			})
			cfg = cfg.Copy()
			cfg.Credentials = aws.NewCredentialsCache(provider)
		}
		return cfg, nil
	})
}

// eksToken returns a presigned STS request, which EKS sends to learn who signed it.
func eksToken(ctx context.Context, cluster, region, externalID string, roles []string) (*oauth2.Token, error) {
	cfg, err := AWSConfig(ctx, region, externalID, roles...)
	if err != nil {
		return nil, fmt.Errorf("load AWS config: %w", err)
	}
	now := time.Now()
	req, err := sts.NewPresignClient(sts.NewFromConfig(cfg)).PresignGetCallerIdentity(ctx, &sts.GetCallerIdentityInput{},
		func(o *sts.PresignOptions) {
			o.ClientOptions = append(o.ClientOptions, func(o *sts.Options) {
				o.APIOptions = append(o.APIOptions,
					smithyhttp.SetHeaderValue("x-k8s-aws-id", cluster),
					smithyhttp.SetHeaderValue("X-Amz-Expires", "60"),
				)
			})
		})
	if err != nil {
		return nil, fmt.Errorf("presign EKS token for %s: %w", cluster, err)
	}
	if req.Method != http.MethodGet {
		return nil, fmt.Errorf("presigned EKS token uses %s", req.Method)
	}
	return &oauth2.Token{
		AccessToken: "k8s-aws-v1." + base64.RawURLEncoding.EncodeToString([]byte(req.URL)),
		Expiry:      now.Add(eksTokenLifetime),
	}, nil
}

// GoogleTokenSource returns the default credentials of the process, or those of the
// service account to impersonate if it is not empty.
func GoogleTokenSource(impersonated string) (oauth2.TokenSource, error) {
	return googleTokens.get(impersonated, func() (oauth2.TokenSource, error) {
		// The context is kept for later refreshes, so it must not expire.
		ctx := context.WithValue(context.Background(), oauth2.HTTPClient, &http.Client{Timeout: requestTimeout})
		scopes := []string{"https://www.googleapis.com/auth/cloud-platform", "https://www.googleapis.com/auth/userinfo.email"}
		if impersonated != "" {
			return impersonate.CredentialsTokenSource(ctx, impersonate.CredentialsConfig{TargetPrincipal: impersonated, Scopes: scopes})
		}
		creds, err := google.FindDefaultCredentials(ctx, scopes...)
		if err != nil {
			return nil, err
		}
		return creds.TokenSource, nil
	})
}

func gkeToken(impersonated string) (*oauth2.Token, error) {
	source, err := GoogleTokenSource(impersonated)
	if err != nil {
		return nil, fmt.Errorf("find Google credentials: %w", err)
	}
	return source.Token()
}

// AzureCredential returns the default credentials of the process, in the given tenant if
// it is not empty.
func AzureCredential(tenantID string) (azcore.TokenCredential, error) {
	return azureCreds.get(tenantID, func() (azcore.TokenCredential, error) {
		return azidentity.NewDefaultAzureCredential(&azidentity.DefaultAzureCredentialOptions{TenantID: tenantID})
	})
}

func aksToken(ctx context.Context, tenantID, serverID string) (*oauth2.Token, error) {
	cred, err := AzureCredential(tenantID)
	if err != nil {
		return nil, fmt.Errorf("find Azure credentials: %w", err)
	}
	token, err := cred.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{serverID + "/.default"}})
	if err != nil {
		return nil, err
	}
	return &oauth2.Token{AccessToken: token.Token, Expiry: token.ExpiresOn}, nil
}
