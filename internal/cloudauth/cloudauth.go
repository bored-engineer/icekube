// Package cloudauth obtains Kubernetes API tokens from the identity of the running
// process for managed clusters, like the helper binaries that the kubeconfigs of the
// cloud providers normally run, none of which are in the icekube image.
package cloudauth

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/arn"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	"google.golang.org/api/impersonate"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientauthv1 "k8s.io/client-go/pkg/apis/clientauthentication/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"
)

const (
	// Usage describes the arguments of New.
	Usage = `usage:
  icekube token eks --cluster NAME --region REGION [--role-arn ARN]... [--external-id ID]
  icekube token gke [--impersonate-service-account EMAIL]
  icekube token aks [--tenant-id ID] [--client-id ID] [--server-id ID]
  icekube token aks --local-account --resource-id ID [--tenant-id ID] [--client-id ID]
--local-account gets the client certificate of a cluster without Microsoft Entra ID.
--cluster, --region, --server-id and --resource-id default to the metadata from "icekube discover", if
the kubeconfig sets provideClusterInfo. Several --role-arn are assumed one after the other; --external-id is for the first.`

	// AKSServerID is the application ID of the API servers of all AKS clusters.
	AKSServerID = "6dae42f8-4368-4678-94ff-3960e28e3630"

	// EKS accepts tokens for 15 minutes.
	eksTokenLifetime = 14 * time.Minute

	// credentialsWindow is how long before they expire AWS credentials are replaced. The
	// tokens that they sign expire with them, and should not do so within seconds.
	credentialsWindow = 5 * time.Minute

	// expiryLeeway makes up for the time that a request takes: client-go uses a token
	// until the very moment that it expires.
	expiryLeeway = 10 * time.Second

	requestTimeout = 15 * time.Second
)

type tokenFunc func(context.Context) (*oauth2.Token, error)

func (f tokenFunc) Token() (*oauth2.Token, error) {
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	token, err := f(ctx)
	if err != nil {
		return nil, err
	}
	if token.Expiry.IsZero() {
		return token, nil
	}
	return &oauth2.Token{AccessToken: token.AccessToken, Expiry: token.Expiry.Add(-expiryLeeway)}, nil
}

// Login is a way to authenticate to a cluster, either with tokens or with a certificate.
type Login struct {
	tokenFunc
	certificate func(context.Context) (*keyPair, error) // instead of tokens, if not nil
}

// New returns the login described by the arguments of "icekube token" and the
// metadata of the cluster, if any. It only validates them; credentials are first looked up when it is used.
func New(args []string, metadata []byte) (*Login, error) {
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
	login := &Login{}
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
		login.tokenFunc = func(ctx context.Context) (*oauth2.Token, error) {
			return eksToken(ctx, *cluster, *region, *externalID, roles)
		}
	case "gke":
		account := fs.String("impersonate-service-account", "", "")
		login.tokenFunc = func(context.Context) (*oauth2.Token, error) { return gkeToken(*account) }
	case "aks":
		serverID := fs.String("server-id", AKSServerID, "")
		tenantID := fs.String("tenant-id", "", "")
		clientID := fs.String("client-id", "", "")
		cloudName := fs.String("cloud", "", "")
		login.tokenFunc = func(ctx context.Context) (*oauth2.Token, error) {
			return aksToken(ctx, *cloudName, *tenantID, *clientID, *serverID)
		}
		local := fs.Bool("local-account", false, "")
		resourceID := fs.String("resource-id", "", "")
		validate = func() error {
			if err := CheckAzureCloud(*cloudName); err != nil {
				return fmt.Errorf("token aks: %w", err)
			}
			if !*local {
				if *resourceID != "" {
					return errors.New("token aks: --resource-id needs --local-account")
				}
				return nil
			}
			if !strings.HasPrefix(*resourceID, "/subscriptions/") {
				return errors.New("token aks: --local-account needs the --resource-id of the cluster")
			}
			login.tokenFunc = nil
			login.certificate = func(ctx context.Context) (*keyPair, error) {
				return aksCertificate(ctx, *cloudName, *tenantID, *clientID, *resourceID)
			}
			return nil
		}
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
	return login, nil
}

// Authenticate makes a client log in like its exec plugin does, if that is "icekube token".
// Running the command would start a process per cluster, all at the same time after a
// restart. Call Resolve first.
func Authenticate(rc *rest.Config) error {
	exec := rc.ExecProvider
	if !isOwn(exec) || len(exec.Env) > 0 { // Only a process of its own can have another environment.
		return nil
	}
	login, err := New(exec.Args[1:], nil)
	if err != nil {
		return err
	}
	rc.ExecProvider = nil
	if login.certificate != nil {
		return useCertificates(rc, login.certificate)
	}
	rc.Wrap(transport.ResettableTokenSourceWrapTransport(transport.NewCachedTokenSource(login)))
	return nil
}

// WriteExecCredential writes a token or certificate in the format expected from exec plugins.
// execInfo is the value of KUBERNETES_EXEC_INFO, if any.
func WriteExecCredential(w io.Writer, login *Login, execInfo string) error {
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
	status, err := login.status()
	if err != nil {
		return err
	}
	return json.NewEncoder(w).Encode(clientauthv1.ExecCredential{
		TypeMeta: metav1.TypeMeta{APIVersion: apiVersion, Kind: "ExecCredential"},
		Status:   status,
	})
}

func (l *Login) status() (*clientauthv1.ExecCredentialStatus, error) {
	if l.certificate != nil {
		ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
		defer cancel()
		pair, err := l.certificate(ctx)
		if err != nil {
			return nil, err
		}
		expiry := metav1.NewTime(pair.Leaf.NotAfter)
		return &clientauthv1.ExecCredentialStatus{ClientCertificateData: string(pair.certPEM), ClientKeyData: string(pair.keyPEM), ExpirationTimestamp: &expiry}, nil
	}
	token, err := l.Token()
	if err != nil {
		return nil, err
	}
	expiry := metav1.NewTime(token.Expiry)
	return &clientauthv1.ExecCredentialStatus{Token: token.AccessToken, ExpirationTimestamp: &expiry}, nil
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

// AWSConfig returns the configuration for a region, or for the one from AWSLoginRegion if
// it is empty, with the default credentials of the process or those of the last role after
// assuming all of them in order. Without own credentials, the first role is assumed with
// the token issued by Kubernetes. The external ID is for the first role, the one that
// another organization would grant. All regions share the same login.
func AWSConfig(ctx context.Context, region, externalID string, roles ...string) (aws.Config, error) {
	login := AWSLoginRegion(region)
	// A role of another partition can only be assumed there.
	if region == "" && len(roles) > 0 {
		if partition := rolePartition(roles[0]); partition != "" && partition != AWSPartition(login) {
			login = partitionRegion(partition)
		}
	}
	if region == "" {
		region = login
	}
	cfg, err := awsConfigs.get(login, func() (aws.Config, error) {
		return awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(login), func(o *awsconfig.LoadOptions) error {
			o.CredentialsCacheOptions = replaceEarly
			if os.Getenv("AWS_MAX_ATTEMPTS") == "" {
				o.RetryMaxAttempts = 5 // instead of 3, as many clusters share the rate limits
			}
			return nil
		})
	})
	// Chains share the logins of the roles that they have in common.
	for i := range roles {
		if err != nil {
			break
		}
		previous := cfg
		key := strings.Join(append([]string{login, externalID}, roles[:i+1]...), "\x00")
		cfg, err = awsConfigs.get(key, func() (aws.Config, error) {
			if i == 0 {
				return assumeFirstRole(previous, roles[0], externalID)
			}
			return assumeRole(previous, roles[i], ""), nil
		})
	}
	if err != nil {
		return cfg, err
	}
	cfg = cfg.Copy()
	cfg.Region = region
	return cfg, nil
}

// AWSLoginRegion returns the region to assume roles in for the use in another one. This is
// not the other one itself, because its STS only accepts accounts that enabled the region,
// which the first ones of a chain of roles may not have.
func AWSLoginRegion(region string) string {
	own := cmp.Or(os.Getenv("AWS_REGION"), os.Getenv("AWS_DEFAULT_REGION"))
	if region == "" {
		return cmp.Or(own, "us-east-1")
	}
	partition := AWSPartition(region)
	if own != "" && AWSPartition(own) == partition {
		return own
	}
	return partitionRegion(partition)
}

func partitionRegion(partition string) string {
	switch partition {
	case "aws-cn":
		return "cn-north-1"
	case "aws-us-gov":
		return "us-gov-west-1"
	}
	return "us-east-1"
}

// rolePartition returns the partition of a role ARN, or nothing if it is not one.
func rolePartition(role string) string {
	parsed, err := arn.Parse(role)
	if err != nil {
		return ""
	}
	return parsed.Partition
}

// AWSPartition returns the partition of a region, as used in ARNs.
func AWSPartition(region string) string {
	switch {
	case strings.HasPrefix(region, "cn-"):
		return "aws-cn"
	case strings.HasPrefix(region, "us-gov-"):
		return "aws-us-gov"
	}
	return "aws"
}

func replaceEarly(o *aws.CredentialsCacheOptions) { o.ExpiryWindow = credentialsWindow }

func assumeFirstRole(cfg aws.Config, role, externalID string) (aws.Config, error) {
	token, err := awsToken(role)
	if err != nil {
		return cfg, err
	}
	if token == "" {
		return assumeRole(cfg, role, externalID), nil
	}
	if externalID != "" {
		return cfg, fmt.Errorf("an external ID cannot be used to assume %s with a Kubernetes token; "+
			"set cloudAuth.aws.roleARN to a role that may assume it", role)
	}
	web := stscreds.NewWebIdentityRoleProvider(sts.NewFromConfig(cfg), role, stscreds.IdentityTokenFile(token))
	cfg = cfg.Copy()
	cfg.Credentials = aws.NewCredentialsCache(web, replaceEarly)
	return cfg, nil
}

func assumeRole(cfg aws.Config, role, externalID string) aws.Config {
	provider := stscreds.NewAssumeRoleProvider(sts.NewFromConfig(cfg), role, func(o *stscreds.AssumeRoleOptions) {
		if externalID != "" {
			o.ExternalID = aws.String(externalID)
		}
	})
	cfg = cfg.Copy()
	cfg.Credentials = aws.NewCredentialsCache(provider, replaceEarly)
	return cfg
}

// eksToken returns a presigned STS request, which EKS sends to learn who signed it.
func eksToken(ctx context.Context, cluster, region, externalID string, roles []string) (*oauth2.Token, error) {
	cfg, err := AWSConfig(ctx, region, externalID, roles...)
	if err != nil {
		return nil, fmt.Errorf("load AWS config: %w", err)
	}
	expiry := time.Now().Add(eksTokenLifetime)
	creds, err := cfg.Credentials.Retrieve(ctx)
	if err != nil {
		return nil, fmt.Errorf("get AWS credentials for %s: %w", cluster, err)
	}
	if creds.CanExpire && creds.Expires.Before(expiry) {
		expiry = creds.Expires
	}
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
		Expiry:      expiry,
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
// it is not empty. With a client ID, it returns those of that application, which has to
// trust the token issued by Kubernetes. cloudName is the Azure cloud of the tenant, or
// empty for the public one. Only an application works in another cloud than that of the
// process.
func AzureCredential(cloudName, tenantID, clientID string) (azcore.TokenCredential, error) {
	cloudName = cmp.Or(cloudName, AzurePublic)
	return azureCreds.get(cloudName+"\x00"+tenantID+"\x00"+clientID, func() (azcore.TokenCredential, error) {
		own := ownAzureCloud()
		if clientID != "" {
			options := &azidentity.WorkloadIdentityCredentialOptions{TenantID: tenantID, ClientID: clientID}
			target := azureClouds[cloudName]
			if cloudName != own {
				options.Cloud = target.config
				options.TokenFilePath = filepath.Join(tokenDir(), target.tokenFile)
			} else if os.Getenv("AZURE_FEDERATED_TOKEN_FILE") == "" {
				options.TokenFilePath = filepath.Join(tokenDir(), target.tokenFile)
			}
			return azidentity.NewWorkloadIdentityCredential(options)
		}
		if cloudName != own {
			return nil, fmt.Errorf("the Azure %s cloud needs a clientID, as the identity of this process is in the %s cloud", cloudName, own)
		}
		// The SDK would silently sign in to the tenant of the secret instead.
		if tenantID != "" && !strings.EqualFold(tenantID, os.Getenv("AZURE_TENANT_ID")) &&
			firstSet("AZURE_CLIENT_SECRET", "AZURE_CLIENT_CERTIFICATE_PATH", "AZURE_PASSWORD") != "" {
			return nil, fmt.Errorf("the client secret or certificate in AZURE_* variables cannot sign in to tenant %s; set clientID", tenantID)
		}
		return azidentity.NewDefaultAzureCredential(&azidentity.DefaultAzureCredentialOptions{TenantID: tenantID})
	})
}

func aksToken(ctx context.Context, cloudName, tenantID, clientID, serverID string) (*oauth2.Token, error) {
	cred, err := AzureCredential(cloudName, tenantID, clientID)
	if err != nil {
		return nil, fmt.Errorf("find Azure credentials: %w", err)
	}
	token, err := cred.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{serverID + "/.default"}})
	if err != nil {
		return nil, err
	}
	return &oauth2.Token{AccessToken: token.Token, Expiry: token.ExpiresOn}, nil
}
