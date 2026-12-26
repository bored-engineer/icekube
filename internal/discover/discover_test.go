package discover

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/config"
)

var ca = base64.StdEncoding.EncodeToString([]byte("ca"))

// run discovers the clusters of a config in which SRV is the address of the handler.
func run(t *testing.T, discovery string, handler http.HandlerFunc) (*clientcmdapi.Config, error) {
	t.Helper()
	srv := httptest.NewTLSServer(handler)
	t.Cleanup(srv.Close)
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("resources: [{version: v1, resource: pods}]\n"+discovery), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	f := &finder{http: srv.Client(), gke: srv.URL, assets: srv.URL, azure: srv.URL,
		retryWait: time.Millisecond, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	raw, err := f.kubeconfig(t.Context(), cfg)
	if err != nil {
		if raw != nil {
			t.Error("kubeconfig returned despite an error")
		}
		return nil, err
	}
	out, err := clientcmd.Load(raw)
	if err != nil {
		t.Fatal(err)
	}
	// Every login must be one that icekube accepts.
	for name := range out.Contexts {
		if wrap, err := cloudauth.WrapTransport(login(t, out, name)); err != nil || wrap == nil {
			t.Errorf("%s: login not usable: %v", name, err)
		}
	}
	return out, nil
}

// login returns the login of a context, combined with the metadata of its cluster.
func login(t *testing.T, cfg *clientcmdapi.Config, name string) *clientcmdapi.ExecConfig {
	t.Helper()
	ctx := cfg.Contexts[name]
	exec := cfg.AuthInfos[ctx.AuthInfo].Exec.DeepCopy()
	exec.Config = cfg.Clusters[ctx.Cluster].Extensions[cloudauth.MetadataExtension]
	if err := cloudauth.Resolve(exec); err != nil {
		t.Fatal(err)
	}
	return exec
}

func checkMetadata(t *testing.T, cfg *clientcmdapi.Config, name, want string) {
	t.Helper()
	got, err := json.Marshal(cfg.Clusters[name].Extensions[cloudauth.MetadataExtension])
	if err != nil {
		t.Fatal(err)
	}
	var a, b any
	if json.Unmarshal(got, &a) != nil || json.Unmarshal([]byte(want), &b) != nil || !reflect.DeepEqual(a, b) {
		t.Errorf("%s: metadata %s, want %s", name, got, want)
	}
}

func check(t *testing.T, got *clientcmdapi.Config, err error, want map[string]string) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	for name, wantLogin := range want {
		ctx := got.Contexts[name]
		if ctx == nil {
			t.Errorf("missing %s", name)
			continue
		}
		if args := strings.Join(login(t, got, name).Args, " "); args != "token "+wantLogin {
			t.Errorf("%s: login %q, want %q", name, args, wantLogin)
		}
	}
	if len(got.Contexts) != len(want) {
		t.Errorf("got %d contexts, want %d: %v", len(got.Contexts), len(want), got.Contexts)
	}
}

// fakeAWS has an organization per role "orgN", reached through STS like the real one:
// the access key of a request tells which role signed it.
func fakeAWS(t *testing.T, fail string) {
	t.Helper()
	none := filepath.Join(t.TempDir(), "none")
	for k, v := range map[string]string{"AWS_ACCESS_KEY_ID": "pod", "AWS_SECRET_ACCESS_KEY": "x", "AWS_SESSION_TOKEN": "",
		"AWS_CONFIG_FILE": none, "AWS_SHARED_CREDENTIALS_FILE": none, "AWS_MAX_ATTEMPTS": "1", "AWS_PROFILE": ""} {
		t.Setenv(k, v)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		_, scope, _ := strings.Cut(r.Header.Get("Authorization"), "Credential=")
		parts := strings.Split(scope, "/")
		caller, region := parts[0], parts[2]
		reply := func(v any) { _ = json.NewEncoder(w).Encode(v) }
		denied := func() {
			w.Header().Set("X-Amzn-ErrorType", "AccessDeniedException")
			w.WriteHeader(http.StatusForbidden)
			reply(map[string]string{"message": "denied " + caller})
		}
		switch {
		case r.Form.Get("Action") == "AssumeRole":
			role := r.Form.Get("RoleArn")
			account := strings.Split(role, ":")[4]
			// Only the first role may be assumed by the pod, and only it has the external ID.
			first := strings.HasPrefix(account, "9")
			if first != (caller == "pod") || first != (r.Form.Get("ExternalId") == "ext") {
				denied()
				return
			}
			fmt.Fprintf(w, `<AssumeRoleResponse><AssumeRoleResult><Credentials><AccessKeyId>%s</AccessKeyId><SecretAccessKey>x</SecretAccessKey><SessionToken>x</SessionToken><Expiration>%s</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>`,
				account, time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
		case strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".ListAccounts"):
			body, _ := io.ReadAll(r.Body)
			n := caller[11:] // the management account 90000000000N
			if !strings.Contains(string(body), "NextToken") {
				reply(map[string]any{"NextToken": "2", "Accounts": []any{
					map[string]string{"Id": caller, "State": "ACTIVE"}, map[string]string{"Id": "11111111111" + n, "State": "ACTIVE"}}})
				return
			}
			reply(map[string]any{"Accounts": []any{
				map[string]string{"Id": "22222222222" + n, "State": "ACTIVE"}, map[string]string{"Id": "333333333333", "State": "SUSPENDED"}}})
		case caller+"/"+region == fail:
			denied()
		case r.URL.Path == "/clusters":
			reply(map[string]any{"clusters": []string{"main", "creating", "gone"}})
		case r.URL.Path == "/clusters/gone":
			w.Header().Set("X-Amzn-ErrorType", "ResourceNotFoundException")
			w.WriteHeader(http.StatusNotFound)
			reply(map[string]string{"message": "gone"})
		case r.URL.Path == "/clusters/creating":
			reply(map[string]any{"cluster": map[string]string{"name": "creating"}})
		default:
			if caller == "pod" {
				caller = "444444444444"
			}
			reply(map[string]any{"cluster": map[string]any{"name": "main", "endpoint": "https://" + caller + ".example.com",
				"arn": "arn:aws:eks:" + region + ":" + caller + ":cluster/main", "certificateAuthority": map[string]string{"data": ca},
				"createdAt": 1700000000, "tags": map[string]string{"env": "prod", "a": "y", "b": "1e3", "c": "null", "d": "a: b\n#"}}})
		}
	}))
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ENDPOINT_URL", srv.URL)
}

const twoOrganizations = `
discovery:
  eks:
    - {roleARN: "arn:aws:iam::900000000001:role/a", externalID: ext, accountRole: view, excludeAccounts: ["900000000001"], regions: [REGION-1, REGION-2]}
    - {roleARN: "arn:aws:iam::900000000002:role/b", externalID: ext, accountRole: view, accounts: ["222222222222"], regions: [REGION-1]}
    - {regions: [REGION-1]}
`

func TestEKSOrganizations(t *testing.T) {
	fakeAWS(t, "")
	// AWS configs are cached for the process, so each test has its own regions.
	got, err := run(t, strings.ReplaceAll(twoOrganizations, "REGION", "ok"), nil)
	login := func(region, org, account string) string {
		return "eks --cluster main --region " + region + " --role-arn " + org + " --role-arn arn:aws:iam::" + account + ":role/view --external-id ext"
	}
	const a, b = "arn:aws:iam::900000000001:role/a", "arn:aws:iam::900000000002:role/b"
	check(t, got, err, map[string]string{
		"aws/111111111111/ok-1/main": login("ok-1", a, "111111111111"),
		"aws/111111111111/ok-2/main": login("ok-2", a, "111111111111"),
		"aws/222222222221/ok-1/main": login("ok-1", a, "222222222221"),
		"aws/222222222221/ok-2/main": login("ok-2", a, "222222222221"),
		"aws/222222222222/ok-1/main": login("ok-1", b, "222222222222"),
		"aws/444444444444/ok-1/main": "eks --cluster main --region ok-1",
	})
	c := got.Clusters["aws/222222222222/ok-1/main"]
	if c.Server != "https://222222222222.example.com" || string(c.CertificateAuthorityData) != "ca" {
		t.Errorf("wrong cluster: %+v", c)
	}
	checkMetadata(t, got, "aws/222222222222/ok-1/main", `{"provider":"eks","id":"arn:aws:eks:ok-1:222222222222:cluster/main",
		"account":"222222222222","location":"ok-1","name":"main","createdAt":"2023-11-14T22:13:20Z","tags":{"env":"prod","a":"y","b":"1e3","c":"null","d":"a: b\u000a#"}}`)
	// Two accounts of the first organization, one of the second, and the pod's own.
	if len(got.AuthInfos) != 4 {
		t.Errorf("%d users, want one per identity", len(got.AuthInfos))
	}
}

// Leaving out a single account would delete its clusters from the tables.
func TestEKSFailureFailsAll(t *testing.T) {
	fakeAWS(t, "222222222221/bad-2")
	_, err := run(t, strings.ReplaceAll(twoOrganizations, "REGION", "bad"), nil)
	if err == nil || !strings.Contains(err.Error(), "discovery.eks[0]") || !strings.Contains(err.Error(), "bad-2") {
		t.Fatalf("err = %v", err)
	}
}

func googleCredentials(t *testing.T) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"google","token_type":"Bearer","expires_in":3600}`))
	}))
	t.Cleanup(srv.Close)
	path := filepath.Join(t.TempDir(), "creds.json")
	creds := fmt.Sprintf(`{"type":"authorized_user","client_id":"a","client_secret":"b","refresh_token":"c","token_uri":%q}`, srv.URL)
	if err := os.WriteFile(path, []byte(creds), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", path)
}

func TestGKE(t *testing.T) {
	// The credentials are cached for the process, and all cases share them.
	googleCredentials(t)
	if _, err := cloudauth.GoogleTokenSource(""); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	missing := ""
	handler := func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
			http.Error(w, "no token", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v1/organizations/1:searchAllResources":
			if r.URL.Query().Get("pageToken") == "" {
				fmt.Fprint(w, `{"nextPageToken":"2","results":[{"name":"//container.googleapis.com/projects/one/locations/us/clusters/x"}]}`)
			} else {
				fmt.Fprint(w, `{"results":[{"name":"//container.googleapis.com/projects/two/zones/us-a/clusters/x"}]}`)
			}
		case "/v1/folders/2:searchAllResources":
			fmt.Fprint(w, `{"results":[{"name":"//container.googleapis.com/projects/three/locations/us/clusters/x"}]}`)
		case "/v1/projects/denied/locations/-/clusters":
			calls.Add(1)
			http.Error(w, "denied", http.StatusForbidden)
		case "/v1/projects/empty/locations/-/clusters":
			fmt.Fprint(w, `{}`)
		default:
			if calls.Add(1) == 1 {
				http.Error(w, "try again", http.StatusServiceUnavailable)
				return
			}
			project := strings.Split(r.URL.Path, "/")[3]
			if project == "123" {
				project = "one" // selected by its number
			}
			fmt.Fprintf(w, `{"missingZones":[%s],"clusters":[{"name":"creating"},{"name":"main","location":"us","endpoint":"10.0.0.1","createTime":"2024-01-02T03:04:05+00:00","resourceLabels":{"env":"prod"},
				"selfLink":"https://container.googleapis.com/v1/projects/%s/locations/us/clusters/main","masterAuth":{"clusterCaCertificate":%q},
				"controlPlaneEndpointsConfig":{"dnsEndpointConfig":{"endpoint":"gke-x.us.gke.goog"}}}]}`, missing, project, ca)
		}
	}
	got, err := run(t, `
clusterExclude: ["/three/"]
discovery:
  gke:
    - {scopes: [organizations/1], projects: ["123"]}
    - {scopes: [folders/2]}
    - {projects: [four], endpoint: dns}
    - {projects: [empty], allowEmpty: true}
`, handler)
	check(t, got, err, map[string]string{"gcp/one/us/main": "gke", "gcp/two/us/main": "gke", "gcp/four/us/main": "gke"})
	if c := got.Clusters["gcp/one/us/main"]; c.Server != "https://10.0.0.1" || string(c.CertificateAuthorityData) != "ca" {
		t.Errorf("wrong cluster: %+v", c)
	}
	checkMetadata(t, got, "gcp/one/us/main", `{"provider":"gke","id":"projects/one/locations/us/clusters/main","account":"one",
		"location":"us","name":"main","createdAt":"2024-01-02T03:04:05+00:00","tags":{"env":"prod"}}`)
	// The DNS endpoint has a public certificate.
	if c := got.Clusters["gcp/four/us/main"]; c.Server != "https://gke-x.us.gke.goog" || len(c.CertificateAuthorityData) != 0 {
		t.Errorf("wrong DNS cluster: %+v", c)
	}

	calls.Store(1)
	if _, err := run(t, "discovery: {gke: [{projects: [one]}, {projects: [denied]}]}", handler); err == nil || !strings.Contains(err.Error(), "gke[1]") || calls.Load() != 3 {
		t.Errorf("denied project: err=%v after %d calls", err, calls.Load())
	}
	if _, err := run(t, "discovery: {gke: [{projects: [one]}, {projects: [empty]}]}", handler); err == nil || !strings.Contains(err.Error(), "allowEmpty") {
		t.Errorf("empty source: err=%v", err)
	}
	missing = `"us-b"`
	if _, err := run(t, "discovery: {gke: [{projects: [one]}]}", handler); err == nil || !strings.Contains(err.Error(), "us-b") {
		t.Errorf("incomplete response: err=%v", err)
	}
}

type tenantToken string

func (f tenantToken) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: "tenant-" + string(f), ExpiresOn: time.Now().Add(time.Hour)}, nil
}

func TestAKSTenants(t *testing.T) {
	defer func() { azureCredential = cloudauth.AzureCredential }()
	azureCredential = func(tenant string) (azcore.TokenCredential, error) { return tenantToken(tenant), nil }
	denied := false
	handler := func(w http.ResponseWriter, r *http.Request) {
		tenant := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer tenant-")
		w.Header().Set("Content-Type", "application/json")
		id := func(sub, name string) string {
			return "/subscriptions/" + sub + "/resourcegroups/RG/providers/Microsoft.ContainerService/managedClusters/" + name
		}
		switch {
		case r.URL.Path == "/subscriptions" && r.URL.Query().Get("page") == "":
			fmt.Fprintf(w, `{"value":[{"subscriptionId":"S1","state":"Enabled"},{"subscriptionId":"off","state":"Disabled"}],"nextLink":"https://%s/subscriptions?page=2"}`, r.Host)
		case r.URL.Path == "/subscriptions":
			fmt.Fprint(w, `{"value":[{"subscriptionId":"S2","state":"Enabled"}]}`)
		case strings.HasSuffix(r.URL.Path, "/managedClusters"):
			sub := strings.Split(r.URL.Path, "/")[2]
			if (sub == "S3") != (tenant == "b") || sub == "off" || denied && sub == "S2" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			fmt.Fprintf(w, `{"value":[{"id":%q,"name":"Main","location":"westeurope","tags":{"env":"prod"},"systemData":{"createdAt":"2024-01-02T03:04:05Z"},
				"properties":{"provisioningState":"Succeeded","aadProfile":{"serverAppID":"custom"}}},
				{"id":%q,"properties":{"provisioningState":"Succeeded"}},{"id":%q,"properties":{"provisioningState":"Creating","aadProfile":{}}}]}`,
				id(sub, "Main"), id(sub, "local"), id(sub, "new"))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/Main/listClusterUserCredential"):
			kc := fmt.Sprintf("clusters: [{name: x, cluster: {server: 'https://%s.example.com', certificate-authority-data: %s}}]\nusers: [{name: u, user: {exec: {command: kubelogin}}}]",
				strings.Split(r.URL.Path, "/")[2], ca)
			fmt.Fprintf(w, `{"kubeconfigs":[{"name":"clusterUser","value":%q}]}`, base64.StdEncoding.EncodeToString([]byte(kc)))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}
	const tenants = "discovery: {aks: [{tenantID: a}, {tenantID: b, subscriptions: [S3]}]}"
	got, err := run(t, tenants, handler)
	check(t, got, err, map[string]string{
		"azure/s1/rg/main": "aks --server-id custom --tenant-id a",
		"azure/s2/rg/main": "aks --server-id custom --tenant-id a",
		"azure/s3/rg/main": "aks --server-id custom --tenant-id b",
	})
	if c := got.Clusters["azure/s3/rg/main"]; c.Server != "https://S3.example.com" || string(c.CertificateAuthorityData) != "ca" {
		t.Errorf("wrong cluster: %+v", c)
	}
	checkMetadata(t, got, "azure/s3/rg/main", `{"provider":"aks","id":"/subscriptions/S3/resourcegroups/RG/providers/Microsoft.ContainerService/managedClusters/Main",
		"account":"s3","resourceGroup":"rg","location":"westeurope","name":"Main","createdAt":"2024-01-02T03:04:05Z","serverID":"custom","tags":{"env":"prod"}}`)
	denied = true
	if _, err := run(t, tenants, handler); err == nil || !strings.Contains(err.Error(), "aks[0]") {
		t.Errorf("denied subscription: err=%v", err)
	}
}

func TestNoSources(t *testing.T) {
	if _, err := run(t, "", nil); err == nil {
		t.Error("no sources accepted")
	}
}

func TestWriteConfigMap(t *testing.T) {
	d := config.DiscoveryConfig{ConfigMap: "clusters", Namespace: "ns", Key: "kubeconfig"}
	for name, existing := range map[string]*corev1.ConfigMap{
		"absent": nil,
		"empty":  {ObjectMeta: metav1.ObjectMeta{Name: "clusters", Namespace: "ns"}},
		"filled": {ObjectMeta: metav1.ObjectMeta{Name: "clusters", Namespace: "ns"}, Data: map[string]string{"kubeconfig": "old", "other": "kept"}},
	} {
		client := fake.NewClientset()
		if existing != nil {
			client = fake.NewClientset(existing)
		}
		for range 2 {
			if err := writeConfigMap(t.Context(), client, d, "new", slog.Default()); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		}
		cm, err := client.CoreV1().ConfigMaps("ns").Get(t.Context(), "clusters", metav1.GetOptions{})
		if err != nil || cm.Data["kubeconfig"] != "new" || existing != nil && cm.Data["other"] != existing.Data["other"] {
			t.Errorf("%s: %v %v", name, cm, err)
		}
		var writes []string
		for _, a := range client.Actions() {
			if a.GetVerb() != "get" {
				writes = append(writes, a.GetVerb())
			}
		}
		if len(writes) != 1 {
			t.Errorf("%s: an unchanged kubeconfig was written again: %v", name, writes)
		}
		if err := writeConfigMap(t.Context(), client, d, strings.Repeat("x", maxConfigMapBytes+1), slog.Default()); err == nil {
			t.Errorf("%s: oversized kubeconfig accepted", name)
		}
	}
}

func TestWriteFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kubeconfig")
	for _, content := range []string{"a", "b"} {
		if err := WriteFile(path, []byte(content)); err != nil {
			t.Fatal(err)
		}
		if got, _ := os.ReadFile(path); !slices.Equal(got, []byte(content)) {
			t.Fatalf("got %q", got)
		}
	}
	if left, _ := os.ReadDir(filepath.Dir(path)); len(left) != 1 {
		t.Fatalf("temporary files left: %v", left)
	}
}
