package cloudauth

import (
	"encoding/base64"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/aws/aws-sdk-go-v2/aws"
	"golang.org/x/oauth2"
)

// cleanEnv removes all cloud credentials, and has no metadata server.
func cleanEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE", "AWS_CONFIG_FILE",
		"AWS_SHARED_CREDENTIALS_FILE", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_CONTAINER_CREDENTIALS_FULL_URI",
		"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "GOOGLE_APPLICATION_CREDENTIALS", "AZURE_FEDERATED_TOKEN_FILE",
		"AZURE_CLIENT_SECRET", "AZURE_CLIENT_CERTIFICATE_PATH", "AZURE_CLIENT_ID", "AZURE_TENANT_ID", tokenDirEnv} {
		t.Setenv(name, "") // restored after the test
		os.Unsetenv(name)
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1") // a mistake must not reach the real clouds
	t.Setenv("GCE_METADATA_HOST", "127.0.0.1:1")
	awsConfigs, googleTokens, azureCreds = cache[aws.Config]{}, cache[oauth2.TokenSource]{}, cache[azcore.TokenCredential]{}
}

func tokens(t *testing.T, names ...string) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name+"-token"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func setup(t *testing.T, cfg Config) {
	t.Helper()
	if err := Setup(t.Context(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
}

func metadataServer(t *testing.T, server string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Metadata-Flavor", "Google")
		w.Header().Set("Server", server)
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://")
}

func TestSetupPrefersNativeCredentials(t *testing.T) {
	const awsVar, googleVar, azureVar = "AWS_WEB_IDENTITY_TOKEN_FILE", "GOOGLE_APPLICATION_CREDENTIALS", "AZURE_FEDERATED_TOKEN_FILE"
	gke, vm := metadataServer(t, "GKE Metadata Server"), metadataServer(t, "Metadata Server for VM")
	for name, tc := range map[string]struct {
		env              map[string]string
		noTokens         bool
		aws, gcp, azure  bool // whether the token issued by Kubernetes is used
		keepsAzureClient string
	}{
		"nothing native":       {aws: true, gcp: true, azure: true, keepsAzureClient: "app"},
		"EKS Pod Identity":     {env: map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": "http://169.254.170.23/v1/credentials"}, gcp: true, azure: true, keepsAzureClient: "app"},
		"IRSA":                 {env: map[string]string{awsVar: "/irsa", "AWS_ROLE_ARN": "irsa"}, gcp: true, azure: true, keepsAzureClient: "app"},
		"GKE":                  {env: map[string]string{"GCE_METADATA_HOST": gke}, aws: true, azure: true, keepsAzureClient: "app"},
		"node of Google Cloud": {env: map[string]string{"GCE_METADATA_HOST": vm}, aws: true, gcp: true, azure: true, keepsAzureClient: "app"},
		"AKS":                  {env: map[string]string{azureVar: "/aks", "AZURE_CLIENT_ID": "aks"}, aws: true, gcp: true, keepsAzureClient: "aks"},
		"no tokens mounted":    {noTokens: true, gcp: true},
	} {
		t.Run(name, func(t *testing.T) {
			cleanEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			var cfg Config
			cfg.TokenDir = tokens(t, "aws", "azure")
			if tc.noTokens {
				cfg.TokenDir = t.TempDir()
			}
			cfg.AWS.RoleARN, cfg.GCP.CredentialsFile, cfg.Azure.ClientID, cfg.Azure.TenantID = "role", "/gcp.json", "app", "tenant"
			setup(t, cfg)
			for variable, want := range map[string]struct {
				used bool
				path string
			}{awsVar: {tc.aws, filepath.Join(cfg.TokenDir, "aws")}, googleVar: {tc.gcp, "/gcp.json"}, azureVar: {tc.azure, filepath.Join(cfg.TokenDir, "azure")}} {
				path := want.path
				if !want.used {
					path = tc.env[variable]
				}
				if got := os.Getenv(variable); got != path {
					t.Errorf("%s = %q, want %q", variable, got, path)
				}
			}
			if got := os.Getenv("AZURE_CLIENT_ID"); got != tc.keepsAzureClient {
				t.Errorf("AZURE_CLIENT_ID = %q, want %q", got, tc.keepsAzureClient)
			}
		})
	}
}

// fakeSTS knows who assumed which role with what.
func fakeSTS(t *testing.T) *[]string {
	return fakeSTSFor(t, time.Hour)
}

func fakeSTSFor(t *testing.T, lifetime time.Duration) *[]string {
	t.Helper()
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		action, role := r.Form.Get("Action"), r.Form.Get("RoleArn")
		caller := r.Form.Get("WebIdentityToken")
		if action == "AssumeRole" {
			_, scope, _ := strings.Cut(r.Header.Get("Authorization"), "Credential=")
			caller, _, _ = strings.Cut(scope, "/")
		}
		calls = append(calls, strings.TrimSpace(caller+" -> "+role+" "+r.Form.Get("ExternalId")))
		fmt.Fprintf(w, `<%[1]sResponse><%[1]sResult><Credentials><AccessKeyId>as-%[2]s</AccessKeyId><SecretAccessKey>x</SecretAccessKey><SessionToken>x</SessionToken><Expiration>%[3]s</Expiration></Credentials></%[1]sResult></%[1]sResponse>`,
			action, role, time.Now().Add(lifetime).UTC().Format(time.RFC3339))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ENDPOINT_URL", srv.URL)
	t.Setenv("AWS_ENDPOINT_URL_STS", srv.URL)
	return &calls
}

func TestAWSTokenAssumesRoles(t *testing.T) {
	for name, tc := range map[string]struct {
		base, args, signer string
		calls              []string
		err                string
	}{
		"each organization trusts the token": {args: "--role-arn org --role-arn account", signer: "as-account",
			calls: []string{"aws-token -> org", "as-org -> account"}},
		"own role first": {base: "pod", args: "--role-arn org --external-id ext --role-arn account", signer: "as-account",
			calls: []string{"aws-token -> pod", "as-pod -> org ext", "as-org -> account"}},
		"own role only":              {base: "pod", signer: "as-pod", calls: []string{"aws-token -> pod"}},
		"external ID needs own role": {args: "--role-arn org --external-id ext", err: "cloudAuth.aws.roleARN"},
	} {
		t.Run(name, func(t *testing.T) {
			cleanEnv(t)
			calls := fakeSTS(t)
			var cfg Config
			cfg.TokenDir, cfg.AWS.RoleARN = tokens(t, "aws"), tc.base
			setup(t, cfg)
			source, err := New(append([]string{"eks", "--cluster", "c", "--region", "us-east-1"}, strings.Fields(tc.args)...), nil)
			if err != nil {
				t.Fatal(err)
			}
			token, err := source.Token()
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("err = %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(token.AccessToken, "k8s-aws-v1."))
			if !strings.Contains(string(raw), "X-Amz-Credential="+tc.signer+"%2F") {
				t.Errorf("not signed by %s: %s", tc.signer, raw)
			}
			if got, want := strings.Join(*calls, "; "), strings.Join(tc.calls, "; "); got != want {
				t.Errorf("calls %q, want %q", got, want)
			}
		})
	}
}

// A token is worthless once the credentials that signed it expired, however long EKS would
// accept it otherwise.
func TestEKSTokenExpiresWithCredentials(t *testing.T) {
	for _, base := range []string{"", "pod"} {
		cleanEnv(t)
		lifetime := 12 * time.Minute // less than EKS accepts tokens for
		calls := fakeSTSFor(t, lifetime)
		var cfg Config
		cfg.TokenDir, cfg.AWS.RoleARN = tokens(t, "aws"), base
		setup(t, cfg)
		args := []string{"eks", "--cluster", "c", "--region", "us-east-1"}
		if base == "" {
			args = append(args, "--role-arn", "org")
		}
		source, err := New(args, nil)
		if err != nil {
			t.Fatal(err)
		}
		token, err := source.Token()
		if err != nil {
			t.Fatal(err)
		}
		if left := time.Until(token.Expiry); left < credentialsWindow || left > lifetime {
			t.Errorf("base %q: token expires in %v, credentials in %v", base, left, lifetime)
		}
		if _, err := source.Token(); err != nil || len(*calls) != 1 {
			t.Errorf("base %q: calls %q, err %v", base, *calls, err)
		}
	}
}

// New credentials are requested early, so that tokens never last just seconds.
func TestEKSCredentialsAreReplacedEarly(t *testing.T) {
	cleanEnv(t)
	calls := fakeSTSFor(t, credentialsWindow-time.Minute)
	var cfg Config
	cfg.TokenDir = tokens(t, "aws")
	setup(t, cfg)
	source, err := New([]string{"eks", "--cluster", "c", "--region", "us-east-1", "--role-arn", "org"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		before := len(*calls)
		if _, err := source.Token(); err != nil || len(*calls) == before {
			t.Fatalf("%d calls before and %d after, err %v", before, len(*calls), err)
		}
	}
}

func TestGoogleFederation(t *testing.T) {
	cleanEnv(t)
	dir := tokens(t, "gcp")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.Form.Get("subject_token") != "gcp-token" || r.Form.Get("audience") != "//iam.googleapis.com/provider" {
			http.Error(w, "denied", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"access_token":"federated","issued_token_type":"urn:ietf:params:oauth:token-type:access_token","token_type":"Bearer","expires_in":3600}`)
	}))
	defer srv.Close()
	var cfg Config
	cfg.TokenDir, cfg.GCP.CredentialsFile = dir, filepath.Join(dir, "gcp-credentials.json")
	// The same as in the chart, except for the URL.
	if err := os.WriteFile(cfg.GCP.CredentialsFile, fmt.Appendf(nil, `{"type":"external_account","audience":"//iam.googleapis.com/provider",
		"subject_token_type":"urn:ietf:params:oauth:token-type:jwt","token_url":%q,"credential_source":{"file":%q}}`, srv.URL, filepath.Join(dir, "gcp")), 0o600); err != nil {
		t.Fatal(err)
	}
	setup(t, cfg)
	source, err := New([]string{"gke"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token, err := source.Token(); err != nil || token.AccessToken != "federated" {
		t.Fatalf("token=%+v err=%v", token, err)
	}
}

func TestAzureApplicationUsesToken(t *testing.T) {
	cleanEnv(t)
	setup(t, Config{TokenDir: tokens(t, "azure")})
	if _, err := AzureCredential("", "tenant", "app"); err != nil {
		t.Fatal(err)
	}
	if _, err := AzureCredential("", "", "app"); err == nil {
		t.Fatal("application without a tenant accepted")
	}
}
