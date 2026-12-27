package cloudauth

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/aws/aws-sdk-go-v2/aws"
	"golang.org/x/oauth2"
	"k8s.io/client-go/rest"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

func TestNewRejectsMistakes(t *testing.T) {
	for args, want := range map[string]string{
		"":                             "missing provider",
		"eck":                          "unknown provider",
		"eks --cluster a":              "required",
		"eks --cluster a --region b c": "unexpected",
		"gke --cluster a":              "not defined",
		"eks --cluster a --region b --role-arn r": "",
		"gke":                 "",
		"aks":                 "",
		"aks --help me":       "help",
		"aks --local-account": "--resource-id",
		"aks --local-account --resource-id https://x":        "--resource-id",
		"aks --resource-id /subscriptions/s":                 "--local-account",
		"aks --local-account --resource-id /subscriptions/s": "",
	} {
		_, err := New(strings.Fields(args), nil)
		if (want == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), want) {
			t.Errorf("%q: err=%v, want %q", args, err, want)
		}
	}
}

func fakeAWS(t *testing.T) {
	t.Helper()
	awsConfigs = cache[aws.Config]{}
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "example")
	t.Setenv("AWS_SESSION_TOKEN", "session")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))
}

// EKS only accepts a presigned GetCallerIdentity request that signs the name of the
// cluster and is short-lived.
func TestEKSToken(t *testing.T) {
	fakeAWS(t)
	source, err := New([]string{"eks", "--cluster", "prod", "--region", "eu-west-1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	token, err := source.Token()
	if err != nil {
		t.Fatal(err)
	}
	encoded, ok := strings.CutPrefix(token.AccessToken, "k8s-aws-v1.")
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if !ok || err != nil {
		t.Fatalf("token %q: %v", token.AccessToken, err)
	}
	u, err := url.Parse(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	if u.Scheme != "https" || u.Host != "sts.eu-west-1.amazonaws.com" || q.Get("Action") != "GetCallerIdentity" ||
		q.Get("X-Amz-Expires") != "60" || q.Get("X-Amz-SignedHeaders") != "host;x-k8s-aws-id" ||
		q.Get("X-Amz-Security-Token") != "session" || q.Get("X-Amz-Signature") == "" {
		t.Fatalf("unexpected request %s", u)
	}
	if left := time.Until(token.Expiry); left < 13*time.Minute || left > 15*time.Minute {
		t.Fatalf("expires in %v", left)
	}
}

func TestGKEToken(t *testing.T) {
	googleTokens = cache[oauth2.TokenSource]{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"google","token_type":"Bearer","expires_in":3600}`))
	}))
	defer srv.Close()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	account, _ := json.Marshal(map[string]string{
		"type": "service_account", "client_email": "a@example.com", "token_uri": srv.URL,
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})),
	})
	path := filepath.Join(t.TempDir(), "account.json")
	if err := os.WriteFile(path, account, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", path)
	source, err := New([]string{"gke"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token, err := source.Token(); err != nil || token.AccessToken != "google" || time.Until(token.Expiry) < 50*time.Minute {
		t.Fatalf("token=%+v err=%v", token, err)
	}
}

type fakeAzure struct{ scopes []string }

func (f *fakeAzure) GetToken(_ context.Context, o policy.TokenRequestOptions) (azcore.AccessToken, error) {
	f.scopes = o.Scopes
	return azcore.AccessToken{Token: "azure", ExpiresOn: time.Now().Add(time.Hour)}, nil
}

func TestAKSToken(t *testing.T) {
	fake := &fakeAzure{}
	azureCreds = cache[azcore.TokenCredential]{values: map[string]azcore.TokenCredential{"public\x00\x00": fake, "public\x00tenant\x00": fake}}
	defer func() { azureCreds = cache[azcore.TokenCredential]{} }()
	for args, want := range map[string]string{"aks": AKSServerID + "/.default", "aks --tenant-id tenant": AKSServerID + "/.default", "aks --server-id custom": "custom/.default"} {
		source, err := New(strings.Fields(args), nil)
		if err != nil {
			t.Fatal(err)
		}
		if token, err := source.Token(); err != nil || token.AccessToken != "azure" || len(fake.scopes) != 1 || fake.scopes[0] != want {
			t.Fatalf("%s: scopes=%v err=%v", args, fake.scopes, err)
		}
	}
}

func TestWriteExecCredential(t *testing.T) {
	source := &Login{tokenFunc: func(context.Context) (*oauth2.Token, error) {
		return &oauth2.Token{AccessToken: "tok", Expiry: time.Now().Add(time.Hour)}, nil
	}}
	for info, version := range map[string]string{
		"": "v1",
		`{"apiVersion":"client.authentication.k8s.io/v1"}`:      "v1",
		`{"apiVersion":"client.authentication.k8s.io/v1beta1"}`: "v1beta1",
	} {
		var out bytes.Buffer
		if err := WriteExecCredential(&out, source, info); err != nil {
			t.Fatal(err)
		}
		var got struct {
			APIVersion, Kind string
			Status           struct {
				Token               string
				ExpirationTimestamp time.Time
			}
		}
		if err := json.Unmarshal(out.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got.APIVersion != "client.authentication.k8s.io/"+version || got.Kind != "ExecCredential" || got.Status.Token != "tok" || got.Status.ExpirationTimestamp.IsZero() {
			t.Errorf("%s: %s", info, out.String())
		}
	}
}

func TestAuthenticateOnlyReplacesOwnCommand(t *testing.T) {
	args := []string{"token", "gke"}
	for name, tc := range map[string]struct {
		exec      *clientcmdapi.ExecConfig
		wrap, bad bool
	}{
		"none":        {},
		"own":         {exec: &clientcmdapi.ExecConfig{Command: "icekube", Args: args}, wrap: true},
		"own path":    {exec: &clientcmdapi.ExecConfig{Command: "/usr/local/bin/icekube", Args: args}, wrap: true},
		"other":       {exec: &clientcmdapi.ExecConfig{Command: "aws", Args: args}},
		"environment": {exec: &clientcmdapi.ExecConfig{Command: "icekube", Args: args, Env: []clientcmdapi.ExecEnvVar{{Name: "AWS_PROFILE", Value: "x"}}}},
		"mistake":     {exec: &clientcmdapi.ExecConfig{Command: "icekube", Args: []string{"token", "eks"}}, bad: true},
	} {
		rc := &rest.Config{ExecProvider: tc.exec}
		err := Authenticate(rc)
		if (rc.WrapTransport != nil) != tc.wrap || (rc.ExecProvider == nil) != (tc.wrap || tc.exec == nil) || (err != nil) != tc.bad {
			t.Errorf("%s: %+v err=%v", name, rc, err)
		}
	}
}

func TestMetadata(t *testing.T) {
	const eks = `{"provider":"eks","name":"prod","location":"eu-west-1","tags":{"a":"b"}}`
	for _, tc := range []struct{ args, metadata, want string }{
		{"eks", eks, "eks --cluster prod --region eu-west-1"},
		{"eks --region x --role-arn r", eks, "eks --cluster prod --region eu-west-1 --region x --role-arn r"},
		{"gke", eks, "gke"}, // of another provider
		{"aks --tenant-id t", `{"provider":"aks","serverID":"s"}`, "aks --server-id s --tenant-id t"},
		{"aks --local-account", `{"provider":"aks","id":"/subscriptions/S/x"}`, "aks --resource-id /subscriptions/s/x --local-account"},
		{"aks", `{"provider":"aks","id":"/subscriptions/S/x"}`, "aks"},
		{"aks", `{"provider":"aks","name":"n","location":"l"}`, "aks"},
		{"eks --cluster a", `{"audience":"of another plugin"}`, "eks --cluster a"},
		{"eks", "null", "eks"},
		{"eks", "", "eks"},
	} {
		got, err := withMetadata(strings.Fields(tc.args), []byte(tc.metadata))
		if err != nil || strings.Join(got, " ") != tc.want {
			t.Errorf("%s with %s: %q, %v", tc.args, tc.metadata, got, err)
		}
	}
	raw, err := MetadataFromExecInfo(`{"apiVersion":"client.authentication.k8s.io/v1","kind":"ExecCredential","spec":{"interactive":false,"cluster":{"server":"x","config":` + eks + `}}}`)
	if err != nil || string(raw) != eks {
		t.Fatalf("metadata %s, %v", raw, err)
	}
	if _, err := New([]string{"eks"}, raw); err != nil {
		t.Errorf("metadata was not enough: %v", err)
	}
	for _, info := range []string{"", `{"spec":{"interactive":false}}`} {
		if raw, err := MetadataFromExecInfo(info); err != nil || len(raw) != 0 {
			t.Errorf("%q: %s, %v", info, raw, err)
		}
	}
}

func TestAWSLoginRegion(t *testing.T) {
	for _, tc := range []struct{ own, region, want string }{
		{"", "", "us-east-1"},
		{"eu-west-1", "", "eu-west-1"},
		{"eu-west-1", "ap-east-1", "eu-west-1"}, // an opt-in region
		{"", "ap-east-1", "us-east-1"},
		{"eu-west-1", "us-gov-east-1", "us-gov-west-1"},
		{"us-gov-east-1", "us-gov-west-1", "us-gov-east-1"},
		{"eu-west-1", "cn-northwest-1", "cn-north-1"},
	} {
		t.Setenv("AWS_REGION", tc.own)
		t.Setenv("AWS_DEFAULT_REGION", "")
		if got := AWSLoginRegion(tc.region); got != tc.want {
			t.Errorf("%+v: got %s", tc, got)
		}
	}
}

// The identity of the pod is preferred, but cannot assume roles of another partition.
func TestAWSTokenForRole(t *testing.T) {
	dir := t.TempDir()
	token := filepath.Join(dir, "aws")
	if err := os.WriteFile(token, []byte("kubernetes-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(tokenDirEnv, dir)
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", token)
	for _, c := range []struct{ own, role, want string }{
		{"arn:aws:iam::111111111111:role/hub", "arn:aws:iam::222222222222:role/org", ""},
		{"arn:aws:iam::111111111111:role/hub", "arn:aws-cn:iam::222222222222:role/org", token},
		{"", "arn:aws-cn:iam::222222222222:role/org", ""}, // own partition unknown
	} {
		t.Setenv("AWS_ROLE_ARN", c.own)
		if got, err := awsToken(c.role); err != nil || got != c.want {
			t.Errorf("own %q, role %q: token %q, %v", c.own, c.role, got, err)
		}
	}
}
