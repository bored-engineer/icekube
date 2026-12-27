package discover

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/config"
)

var ca = base64.StdEncoding.EncodeToString([]byte("ca"))

// run discovers clusters without a previous kubeconfig.
func run(t *testing.T, discovery string, handler http.HandlerFunc) (*clientcmdapi.Config, error) {
	t.Helper()
	return rerun(t, filepath.Join(t.TempDir(), "kubeconfig"), discovery, handler)
}

// rerun updates a kubeconfig, and returns nil if there is none afterwards.
func rerun(t *testing.T, kubeconfig, discovery string, handler http.HandlerFunc) (*clientcmdapi.Config, error) {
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
	f := &finder{http: srv.Client(), gke: srv.URL, assets: srv.URL, projects: srv.URL, azure: srv.URL,
		retryWait: time.Millisecond, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	runErr := f.run(t.Context(), cfg, File(kubeconfig))
	raw, err := os.ReadFile(kubeconfig)
	if err != nil {
		return nil, runErr
	}
	out, err := clientcmd.Load(raw)
	if err != nil {
		t.Fatal(err)
	}
	// Every login must be one that icekube accepts.
	for name := range out.Contexts {
		rc := &rest.Config{Host: "https://example.com", ExecProvider: login(t, out, name)}
		if err := cloudauth.Authenticate(rc); err != nil || rc.ExecProvider != nil {
			t.Errorf("%s: login not usable: %v", name, err)
		}
	}
	return out, runErr
}

func names(cfg *clientcmdapi.Config) string {
	if cfg == nil {
		return ""
	}
	return strings.Join(slices.Sorted(maps.Keys(cfg.Contexts)), " ")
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

// awsFaults has regular expressions for "account/region/cluster" of requests, where the
// cluster is only set to describe one.
type awsFaults struct {
	denied, deleted, hangs string
	status                 string // of clusters, instead of ACTIVE
}

func (f *awsFaults) hit(pattern, request string) bool {
	return pattern != "" && regexp.MustCompile("^(?:"+pattern+")$").MatchString(request)
}

var (
	currentFaults atomic.Pointer[awsFaults]
	assumedRoles  atomic.Int32
)

// awsServer is shared by all tests, as AWS logins are cached for the process.
var awsServer = sync.OnceValue(func() string {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		faults := currentFaults.Load()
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
			assumedRoles.Add(1)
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
		case r.Form.Get("Action") == "GetCallerIdentity":
			fmt.Fprint(w, `<GetCallerIdentityResponse><GetCallerIdentityResult><Account>444444444444</Account></GetCallerIdentityResult></GetCallerIdentityResponse>`)
		case strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".ListAccounts"):
			if faults.hit(faults.denied, caller+"/organization") {
				denied()
				return
			}
			body, _ := io.ReadAll(r.Body)
			n := caller[11:] // the management account 90000000000N
			if !strings.Contains(string(body), "NextToken") {
				reply(map[string]any{"NextToken": "2", "Accounts": []any{
					map[string]string{"Id": caller, "State": "ACTIVE"}, map[string]string{"Id": "11111111111" + n, "State": "ACTIVE"}}})
				return
			}
			reply(map[string]any{"Accounts": []any{
				map[string]string{"Id": "22222222222" + n, "State": "ACTIVE"}, map[string]string{"Id": "333333333333", "State": "SUSPENDED"}}})
		case strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".ListTagsForResource"):
			var req struct{ ResourceId, NextToken string }
			_ = json.NewDecoder(r.Body).Decode(&req)
			if faults.hit(faults.denied, caller+"/tags/"+req.ResourceId) {
				denied()
				return
			}
			if req.NextToken == "" {
				reply(map[string]any{"NextToken": "2", "Tags": []any{map[string]string{"Key": "a", "Value": "b"}}})
				return
			}
			env := map[bool]string{true: "prod", false: "dev"}[strings.HasPrefix(req.ResourceId, "1")]
			reply(map[string]any{"Tags": []any{map[string]string{"Key": "env", "Value": env}}})
		case faults.hit(faults.denied, caller+"/"+region+strings.TrimPrefix(r.URL.Path, "/clusters")):
			denied()
		case faults.hit(faults.hangs, caller+"/"+region+strings.TrimPrefix(r.URL.Path, "/clusters")):
			<-r.Context().Done()
		case r.URL.Path == "/listRegions":
			var req struct {
				NextToken               string
				RegionOptStatusContains []string
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			region := func(name string) any { return map[string]string{"RegionName": name, "RegionOptStatus": "ENABLED"} }
			switch {
			case !slices.Equal(req.RegionOptStatusContains, []string{"ENABLED", "ENABLED_BY_DEFAULT"}):
				w.WriteHeader(http.StatusBadRequest)
			case req.NextToken == "":
				reply(map[string]any{"NextToken": "2", "Regions": []any{region("auto-1")}})
			case caller == "111111111111": // enabled more than the others
				reply(map[string]any{"Regions": []any{region("auto-2"), region("auto-3")}})
			default:
				reply(map[string]any{"Regions": []any{region("auto-2")}})
			}
		case faults.hit(faults.deleted, caller+"/"+region):
			reply(map[string]any{"clusters": []string{}})
		case r.URL.Path == "/clusters":
			reply(map[string]any{"clusters": []string{"main", "creating", "gone"}})
		case r.URL.Path == "/clusters/gone":
			w.Header().Set("X-Amzn-ErrorType", "ResourceNotFoundException")
			w.WriteHeader(http.StatusNotFound)
			reply(map[string]string{"message": "gone"})
		case r.URL.Path == "/clusters/creating":
			reply(map[string]any{"cluster": map[string]string{"name": "creating", "status": "CREATING",
				"arn": "arn:aws:eks:" + region + ":444444444444:cluster/creating"}})
		default:
			if caller == "pod" {
				caller = "444444444444"
			}
			reply(map[string]any{"cluster": map[string]any{"name": "main", "status": cmp.Or(faults.status, "ACTIVE"), "endpoint": "https://" + caller + ".example.com",
				"arn": "arn:aws:eks:" + region + ":" + caller + ":cluster/main", "certificateAuthority": map[string]string{"data": ca},
				"createdAt": 1700000000, "tags": map[string]string{"env": "prod", "a": "y", "b": "1e3", "c": "null", "d": "a: b\n#"}}})
		}
	}))
	return srv.URL
})

// fakeAWS has an organization per role "orgN", reached through STS like the real one:
// the access key of a request tells which role signed it.
func fakeAWS(t *testing.T) *awsFaults {
	t.Helper()
	faults := &awsFaults{}
	none := filepath.Join(t.TempDir(), "none")
	for k, v := range map[string]string{"AWS_ACCESS_KEY_ID": "pod", "AWS_SECRET_ACCESS_KEY": "x", "AWS_SESSION_TOKEN": "",
		"AWS_CONFIG_FILE": none, "AWS_SHARED_CREDENTIALS_FILE": none, "AWS_MAX_ATTEMPTS": "1", "AWS_PROFILE": "",
		"AWS_REGION": "", "AWS_DEFAULT_REGION": ""} {
		t.Setenv(k, v)
	}
	currentFaults.Store(faults)
	t.Setenv("AWS_ENDPOINT_URL", awsServer())
	return faults
}

const twoOrganizations = `
discovery:
  eks:
    - {roleARN: "arn:aws:iam::900000000001:role/a", externalID: ext, accountRole: view, accountFilter: 'account.id != "900000000001"', regions: [REGION-1, REGION-2]}
    - {roleARN: "arn:aws:iam::900000000002:role/b", externalID: ext, accountRole: view, accounts: ["222222222222"], regions: [REGION-1]}
    - {regions: [REGION-1]}
`

func TestEKSOrganizations(t *testing.T) {
	fakeAWS(t)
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

// Dropping clusters because of a failure would delete all of their rows.
func TestEKSFailuresAreIsolated(t *testing.T) {
	// The first organization has two accounts with two regions each.
	const all = "aws/111111111111/R-1/main aws/111111111111/R-2/main aws/222222222221/R-1/main aws/222222222221/R-2/main aws/222222222222/R-1/main aws/444444444444/R-1/main"
	const without444, without111 = "aws/111111111111/R-1/main aws/111111111111/R-2/main aws/222222222221/R-1/main aws/222222222221/R-2/main aws/222222222222/R-1/main",
		"aws/111111111111/R-2/main aws/222222222221/R-1/main aws/222222222221/R-2/main aws/222222222222/R-1/main aws/444444444444/R-1/main"
	for i, tc := range []struct {
		name, first, second string
		faults              awsFaults
		failures            string
	}{
		{"region denied", "aws/111111111111/R-1/main aws/111111111111/R-2/main aws/222222222221/R-1/main aws/222222222222/R-1/main aws/444444444444/R-1/main",
			all, awsFaults{denied: "222222222221/R-2"}, "1 searches"},
		{"cluster denied", "aws/111111111111/R-1/main aws/111111111111/R-2/main aws/222222222221/R-1/main aws/222222222222/R-1/main aws/444444444444/R-1/main",
			all, awsFaults{denied: "222222222221/R-2/main"}, "1 searches"},
		{"region hangs", "aws/111111111111/R-1/main aws/111111111111/R-2/main aws/222222222221/R-1/main aws/222222222222/R-1/main aws/444444444444/R-1/main",
			all, awsFaults{hangs: "222222222221/R-2"}, "1 searches"},
		{"organization denied", "aws/222222222222/R-1/main aws/444444444444/R-1/main", all, awsFaults{denied: "900000000001/organization"}, "1 searches"},
		{"account of the pod denied", without444, all, awsFaults{denied: "pod/R-1"}, "1 searches"},
		{"deleted next to a failure", "aws/111111111111/R-2/main aws/222222222221/R-1/main aws/222222222222/R-1/main aws/444444444444/R-1/main",
			without111, awsFaults{denied: "222222222221/R-2", deleted: "111111111111/R-1"}, "1 searches"},
		{"everything denied", "", all, awsFaults{denied: ".*"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			faults := fakeAWS(t)
			region := func(s string) string { return strings.ReplaceAll(s, "R-", fmt.Sprintf("iso%d-", i)) }
			sources := strings.ReplaceAll(twoOrganizations, "REGION", fmt.Sprintf("iso%d", i))
			path := filepath.Join(t.TempDir(), "kubeconfig")
			if got, err := rerun(t, path, sources, nil); err != nil || names(got) != region(all) {
				t.Fatalf("healthy: %s, %v", names(got), err)
			}
			before, _ := os.ReadFile(path)
			*faults = awsFaults{denied: region(tc.faults.denied), deleted: region(tc.faults.deleted), hangs: region(tc.faults.hangs)}
			if tc.faults.hangs != "" {
				sources = strings.Replace(sources, "discovery:\n", "discovery:\n  searchTimeout: 1s\n", 1)
			}
			got, err := run(t, sources, nil)
			if err == nil || !strings.Contains(err.Error(), tc.failures) || names(got) != region(tc.first) {
				t.Errorf("without previous kubeconfig: %s, %v", names(got), err)
			}
			got, err = rerun(t, path, sources, nil)
			if err == nil || !strings.Contains(err.Error(), tc.failures) || names(got) != region(tc.second) {
				t.Errorf("with previous kubeconfig: %s, %v", names(got), err)
			}
			if after, _ := os.ReadFile(path); tc.second == all && string(after) != string(before) {
				t.Error("kept clusters changed, which would restart their streams")
			}
			*faults = awsFaults{}
			if got, err := rerun(t, path, sources, nil); err != nil || names(got) != region(all) {
				t.Errorf("recovered: %s, %v", names(got), err)
			}
		})
	}
}

// A source that suddenly finds nothing probably lost a permission.
func TestEmptySourceKeepsClusters(t *testing.T) {
	faults := fakeAWS(t)
	path := filepath.Join(t.TempDir(), "kubeconfig")
	const source = "discovery: {eks: [{regions: [empty-1]}]}"
	const want = "aws/444444444444/empty-1/main"
	if got, err := rerun(t, path, source, nil); err != nil || names(got) != want {
		t.Fatalf("%s, %v", names(got), err)
	}
	faults.deleted = "pod/empty-1"
	if got, err := rerun(t, path, source, nil); err == nil || names(got) != want {
		t.Errorf("%s, %v", names(got), err)
	}
}

func TestEKSAccountTags(t *testing.T) {
	faults := fakeAWS(t)
	const source = `discovery: {eks: [{roleARN: "arn:aws:iam::900000000001:role/a", externalID: ext, accountRole: view, regions: [tags-1],
		accountFilter: 'account.id.startsWith("9") ? false : account.tags["env"] == "ENV"'}]}`
	prod, dev := strings.Replace(source, "ENV", "prod", 1), strings.Replace(source, "ENV", "dev", 1)
	path := filepath.Join(t.TempDir(), "kubeconfig")
	if got, err := run(t, dev, nil); err != nil || names(got) != "aws/222222222221/tags-1/main" {
		t.Errorf("dev: %s, %v", names(got), err)
	}
	const want = "aws/111111111111/tags-1/main"
	if got, err := rerun(t, path, prod, nil); err != nil || names(got) != want {
		t.Fatalf("prod: %s, %v", names(got), err)
	}
	// Without its tags, nobody knows whether the account is still selected.
	faults.denied = "900000000001/tags/111111111111"
	if got, err := rerun(t, path, prod, nil); err == nil || names(got) != want {
		t.Errorf("tags denied: %s, %v", names(got), err)
	}
	// Tags are only requested if the filter needs them.
	faults.denied = ".*/tags/.*"
	if got, err := run(t, strings.Replace(source, `account.tags["env"] == "ENV"`, "true", 1), nil); err != nil || len(got.Contexts) != 2 {
		t.Errorf("without tags: %s, %v", names(got), err)
	}
}

func TestEKSRegions(t *testing.T) {
	faults := fakeAWS(t)
	// Logins are cached for the process, so counting them takes roles that are new.
	source := `discovery: {eks: [{roleARN: "arn:aws:iam::900000000001:role/UNIQUE", externalID: ext, accountRole: UNIQUE,
		accountFilter: '!account.id.startsWith("9")'FILTER}]}`
	source = strings.ReplaceAll(source, "UNIQUE", fmt.Sprintf("r%d", time.Now().UnixNano()))
	all, two := strings.Replace(source, "FILTER", "", 1), strings.Replace(source, "FILTER", `, regionFilter: 'region.name != "auto-2"'`, 1)
	const wantAll = "aws/111111111111/auto-1/main aws/111111111111/auto-2/main aws/111111111111/auto-3/main aws/222222222221/auto-1/main aws/222222222221/auto-2/main"
	path := filepath.Join(t.TempDir(), "kubeconfig")
	before := assumedRoles.Load()
	if got, err := rerun(t, path, all, nil); err != nil || names(got) != wantAll {
		t.Fatalf("all: %s, %v", names(got), err)
	}
	if n := assumedRoles.Load() - before; n != 3 {
		t.Errorf("assumed %d roles, want one login per account and one for the organization", n)
	}
	if got, err := run(t, two, nil); err != nil || names(got) != "aws/111111111111/auto-1/main aws/111111111111/auto-3/main aws/222222222221/auto-1/main" {
		t.Errorf("filtered: %s, %v", names(got), err)
	}
	// One account does not say what its regions are.
	faults.denied = "111111111111/.*listRegions"
	if got, err := run(t, all, nil); err == nil || names(got) != "aws/222222222221/auto-1/main aws/222222222221/auto-2/main" {
		t.Errorf("denied: %s, %v", names(got), err)
	}
	if got, err := rerun(t, path, all, nil); err == nil || names(got) != wantAll {
		t.Errorf("denied with previous kubeconfig: %s, %v", names(got), err)
	}
	// Given regions do not need that permission.
	faults.denied = ".*listRegions"
	if got, err := run(t, "discovery: {eks: [{regions: [auto-1]}]}", nil); err != nil || names(got) != "aws/444444444444/auto-1/main" {
		t.Errorf("given region: %s, %v", names(got), err)
	}
	faults.denied = ""
	if got, err := run(t, "discovery: {eks: [{}]}", nil); err != nil || names(got) != "aws/444444444444/auto-1/main aws/444444444444/auto-2/main" {
		t.Errorf("own account: %s, %v", names(got), err)
	}
}

func TestEKSListedClusters(t *testing.T) {
	faults := fakeAWS(t)
	const source = `discovery: {eks: [
		{roleARN: "arn:aws:iam::900000000001:role/a", externalID: ext, accountRole: view, clusters: ["arn:aws:eks:list-1:111111111111:cluster/main", "arn:aws:eks:list-2:222222222221:cluster/main"]},
		{clusters: ["arn:aws:eks:list-1:444444444444:cluster/main", "arn:aws:eks:list-1:444444444444:cluster/gone"]}]}`
	const want = "aws/111111111111/list-1/main aws/222222222221/list-2/main aws/444444444444/list-1/main"
	path := filepath.Join(t.TempDir(), "kubeconfig")
	// No permission to list anything is needed.
	faults.denied = ".*/organization|.*/listRegions|[^/]*/[^/]*"
	if got, err := rerun(t, path, source, nil); err != nil || names(got) != want {
		t.Fatalf("%s, %v", names(got), err)
	}
	faults.denied = "111111111111/list-1/main"
	if got, err := run(t, source, nil); err == nil || names(got) != "aws/222222222221/list-2/main aws/444444444444/list-1/main" {
		t.Errorf("denied: %s, %v", names(got), err)
	}
	if got, err := rerun(t, path, source, nil); err == nil || names(got) != want {
		t.Errorf("denied with previous kubeconfig: %s, %v", names(got), err)
	}
	// In the wrong account, a cluster does not exist or, worse, is another one.
	faults.denied = ""
	for _, name := range []string{"main", "gone"} {
		own := `discovery: {eks: [{regions: [list-1]}, {clusters: ["arn:aws:eks:list-1:555555555555:cluster/` + name + `"]}]}`
		if got, err := run(t, own, nil); err == nil || names(got) != "aws/444444444444/list-1/main" {
			t.Errorf("wrong account, %s: %s, %v", name, names(got), err)
		}
	}
}

// Clusters are found with one identity and logged in to with another.
func TestEKSLoginRoles(t *testing.T) {
	fakeAWS(t)
	got, err := run(t, `discovery: {eks: [
		{roleARN: "arn:aws:iam::900000000001:role/a", externalID: ext, accountRole: view, accounts: ["111111111111"], regions: [hub-1], loginRoleARN: "arn:aws:iam::900000000009:role/hub"},
		{roleARN: "arn:aws:iam::900000000002:role/b", externalID: ext, accountRole: view, accounts: ["222222222222"], regions: [own-1], loginRole: read}]}`, nil)
	check(t, got, err, map[string]string{
		"aws/111111111111/hub-1/main": "eks --cluster main --region hub-1 --role-arn arn:aws:iam::900000000009:role/hub",
		"aws/222222222222/own-1/main": "eks --cluster main --region own-1 --role-arn arn:aws:iam::900000000002:role/b --role-arn arn:aws:iam::222222222222:role/read --external-id ext",
	})
}

func TestClusterFilter(t *testing.T) {
	faults := fakeAWS(t)
	path := filepath.Join(t.TempDir(), "kubeconfig")
	const both = "aws/444444444444/filter-1/main aws/444444444444/filter-2/main"
	discover := func(filter string) (string, error) {
		got, err := rerun(t, path, "clusterFilter: '"+filter+"'\ndiscovery: {eks: [{regions: [filter-1, filter-2]}]}", nil)
		return names(got), err
	}
	if got, err := discover(`cluster.tags["env"] == "prod"`); err != nil || got != both {
		t.Fatalf("by tag: %s, %v", got, err)
	}
	// It is unknown whether these are selected, so nothing changes.
	if got, err := discover(`int(cluster.tags["env"]) > 1`); err == nil || got != both {
		t.Errorf("evaluation error: %s, %v", got, err)
	}
	if _, err := discover(`cluster.tags["env"] == "dev"`); err == nil {
		t.Error("filter without any match not reported")
	}
	// Deselected clusters go away even if their region cannot be searched.
	faults.denied = "pod/filter-2"
	if got, err := discover(`cluster.location != "filter-2"`); err == nil || got != "aws/444444444444/filter-1/main" {
		t.Errorf("deselected: %s, %v", got, err)
	}
}

func TestStoppedRunWritesNothing(t *testing.T) {
	fakeAWS(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cfg := &config.Config{Discovery: config.DiscoveryConfig{Timeout: time.Minute, EKS: []config.EKSSource{{Regions: []string{"stop-1"}}}}}
	path := filepath.Join(t.TempDir(), "kubeconfig")
	f := &finder{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := f.run(ctx, cfg, File(path)); err == nil {
		t.Error("no error")
	}
	if _, err := os.Stat(path); err == nil {
		t.Error("a stopped run wrote a kubeconfig")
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
	var once sync.Once
	var labelRequests atomic.Int32
	missing, location, flaky := "", "us", 0
	handler := func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
			http.Error(w, "no token", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v1/organizations/1:searchAllResources":
			if r.URL.Query().Get("pageToken") == "" {
				fmt.Fprint(w, `{"nextPageToken":"2","results":[{"name":"//container.googleapis.com/projects/one/locations/us/clusters/x","folders":["folders/7"],"organization":"organizations/1"}]}`)
			} else {
				fmt.Fprint(w, `{"results":[{"name":"//container.googleapis.com/projects/two/zones/us-a/clusters/x"}]}`)
			}
		case "/v1/folders/2:searchAllResources":
			fmt.Fprint(w, `{"results":[{"name":"//container.googleapis.com/projects/three/locations/us/clusters/x"}]}`)
		case "/v3/projects/one", "/v3/projects/two":
			labelRequests.Add(1)
			name := strings.TrimPrefix(r.URL.Path, "/v3/projects/")
			if name == "two" && flaky != 0 {
				w.WriteHeader(flaky)
				return
			}
			fmt.Fprintf(w, `{"projectId":%q,"displayName":"The %s","labels":{"n":%q}}`, name, name, name)
		case "/v1/projects/one/locations/us/clusters/main", "/v1/projects/two/locations/us/clusters/main":
			if strings.Contains(r.URL.Path, "/two/") && flaky != 0 {
				w.WriteHeader(flaky)
				return
			}
			fmt.Fprintf(w, `{"name":"main","location":"us","endpoint":"10.0.0.1","masterAuth":{"clusterCaCertificate":%q}}`, ca)
		case "/v1/projects/one/locations/us/clusters/gone":
			w.WriteHeader(http.StatusNotFound)
		case "/v1/projects/empty/locations/-/clusters":
			fmt.Fprint(w, `{}`)
		default:
			interrupted := false
			once.Do(func() { interrupted = true })
			if interrupted {
				http.Error(w, "try again", http.StatusServiceUnavailable)
				return
			}
			project := strings.Split(r.URL.Path, "/")[3]
			if project == "flaky" && flaky != 0 {
				calls.Add(1)
				w.WriteHeader(flaky)
				return
			}
			if project == "123" {
				project = "one" // selected by its number
			}
			fmt.Fprintf(w, `{"missingZones":[%s],"clusters":[{"name":"creating","status":"PROVISIONING"},{"name":"main","location":%q,"endpoint":"10.0.0.1","createTime":"2024-01-02T03:04:05+00:00","resourceLabels":{"env":"prod"},
				"selfLink":"https://container.googleapis.com/v1/projects/%s/locations/us/clusters/main","masterAuth":{"clusterCaCertificate":%q},
				"controlPlaneEndpointsConfig":{"dnsEndpointConfig":{"endpoint":"gke-x.us.gke.goog","allowExternalTraffic":%t}}}]}`, missing, location, project, ca, project == "four")
		}
	}
	got, err := run(t, `
clusterFilter: 'cluster.account != "three"'
discovery:
  gke:
    - {scopes: [organizations/1], projects: ["123"]}
    - {scopes: [folders/2]}
    - {projects: [four]}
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

	filterPath := filepath.Join(t.TempDir(), "kubeconfig")
	for _, tc := range []struct {
		filter, want string
		lookups      int32 // only for what the filter needs
	}{
		{`true`, "gcp/one/us/main gcp/two/us/main", 0},
		{`account.id == "one"`, "gcp/one/us/main", 0},
		{`account.tags["n"] == "one"`, "gcp/one/us/main", 2},
		{`account.name == "The two"`, "gcp/two/us/main", 2},
		{`"folders/7" in account.paths && "organizations/1" in account.paths`, "gcp/one/us/main", 0},
	} {
		labelRequests.Store(0)
		source := "discovery: {gke: [{scopes: [organizations/1], accountFilter: '" + tc.filter + "'}]}"
		if got, err := rerun(t, filterPath, source, handler); err != nil || names(got) != tc.want {
			t.Errorf("%s: %s, %v", tc.filter, names(got), err)
		}
		if n := labelRequests.Load(); n != tc.lookups {
			t.Errorf("%s: %d requests for project details, want %d", tc.filter, n, tc.lookups)
		}
	}

	listedPath := filepath.Join(t.TempDir(), "kubeconfig")
	const listed = "discovery: {gke: [{clusters: [projects/one/locations/us/clusters/main, projects/two/locations/us/clusters/main, projects/one/locations/us/clusters/gone]}]}"
	for _, tc := range []struct {
		status int
		want   string
	}{{0, "gcp/one/us/main gcp/two/us/main"}, {http.StatusForbidden, "gcp/one/us/main gcp/two/us/main"}, {http.StatusNotFound, "gcp/one/us/main"}} {
		flaky = tc.status
		if got, err := rerun(t, listedPath, listed, handler); (err != nil) != (tc.status == http.StatusForbidden) || names(got) != tc.want {
			t.Errorf("listed clusters, status %d: %s, %v", tc.status, names(got), err)
		}
	}
	flaky = 0

	path := filepath.Join(t.TempDir(), "kubeconfig")
	const three = "discovery: {gke: [{projects: [one, two]}, {projects: [flaky]}]}"
	const wantThree = "gcp/flaky/us/main gcp/one/us/main gcp/two/us/main"
	if got, err := rerun(t, path, three, handler); err != nil || names(got) != wantThree {
		t.Fatalf("%s, %v", names(got), err)
	}
	flaky = http.StatusForbidden
	calls.Store(0)
	if got, err := rerun(t, path, three, handler); err == nil || names(got) != wantThree {
		t.Errorf("denied project: %s, %v", names(got), err)
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("%d requests, but permissions do not come back by retrying", n)
	}
	flaky = http.StatusServiceUnavailable
	calls.Store(0)
	if got, err := rerun(t, path, three, handler); err == nil || names(got) != wantThree || calls.Load() != 5 {
		t.Errorf("unavailable project: %s, %v after %d requests", names(got), err, calls.Load())
	}
	flaky = 0
	if _, err := run(t, "discovery: {gke: [{projects: [one]}, {projects: [empty]}]}", handler); err == nil {
		t.Error("empty source not reported")
	}
	// Clusters in a zone that did not respond, or its region, may still exist.
	missing, location = `"us-b"`, "eu"
	if got, err := rerun(t, path, three, handler); err == nil || names(got) != "gcp/flaky/eu/main gcp/flaky/us/main gcp/one/eu/main gcp/one/us/main gcp/two/eu/main gcp/two/us/main" {
		t.Errorf("missing zone: %s, %v", names(got), err)
	}
	missing = `"asia-b"`
	if got, err := rerun(t, path, three, handler); err == nil || strings.Contains(names(got), "/us/") {
		t.Errorf("missing zone elsewhere: %s, %v", names(got), err)
	}
}

func TestGKEVisibleProjects(t *testing.T) {
	googleCredentials(t)
	if _, err := cloudauth.GoogleTokenSource(""); err != nil {
		t.Fatal(err)
	}
	var ancestry, listed atomic.Int32
	disabledIn, denied, hidden := "projects/3", "", ""
	handler := func(w http.ResponseWriter, r *http.Request) {
		fail := func(details string) {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprintf(w, `{"error":{"code":403,"status":"PERMISSION_DENIED","details":[%s]}}`, details)
		}
		project := func(number int, name, parent, state string) string {
			if name == hidden {
				state = "DELETE_REQUESTED"
			}
			return fmt.Sprintf(`{"name":"projects/%d","projectId":%q,"displayName":"The %s","parent":%q,"state":%q,"labels":{"n":%q}}`, number, name, name, parent, state, name)
		}
		switch {
		case r.URL.Path == "/v3/projects:search" && denied == "search":
			fail("")
		case r.URL.Path == "/v3/projects:search" && r.URL.Query().Get("pageToken") == "":
			fmt.Fprintf(w, `{"nextPageToken":"2","projects":[%s,%s]}`, project(1, "one", "folders/7", "ACTIVE"), project(2, "two", "folders/7", "ACTIVE"))
		case r.URL.Path == "/v3/projects:search":
			fmt.Fprintf(w, `{"projects":[%s,%s,%s]}`, project(3, "off", "organizations/1", "ACTIVE"), project(4, "deleted", "folders/7", "DELETE_REQUESTED"),
				project(5, "alone", "", "ACTIVE"))
		case strings.HasSuffix(r.URL.Path, ":getAncestry"):
			ancestry.Add(1)
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			folders := `{"resourceId":{"type":"folder","id":"7"}},{"resourceId":{"type":"folder","id":"6"}},`
			if strings.Contains(r.URL.Path, "/off:") {
				folders = ""
			}
			fmt.Fprintf(w, `{"ancestor":[{"resourceId":{"type":"project","id":"x"}},%s{"resourceId":{"type":"organization","id":"1"}}]}`, folders)
		default:
			listed.Add(1)
			name := strings.Split(r.URL.Path, "/")[3]
			switch {
			case name == "off":
				fail(`{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"SERVICE_DISABLED","domain":"googleapis.com","metadata":{"consumer":"` + disabledIn + `","service":"container.googleapis.com"}}`)
			case name == denied:
				fail("")
			case name == "deleted":
				t.Error("searched a deleted project")
			default:
				fmt.Fprintf(w, `{"clusters":[{"name":"main","location":"us","endpoint":"10.0.0.1","selfLink":"https://container.googleapis.com/v1/projects/%s/locations/us/clusters/main","masterAuth":{"clusterCaCertificate":%q}}]}`, name, ca)
			}
		}
	}
	const all = "gcp/alone/us/main gcp/one/us/main gcp/two/us/main"
	path := filepath.Join(t.TempDir(), "kubeconfig")
	if got, err := rerun(t, path, "discovery: {gke: [{}]}", handler); err != nil || names(got) != all {
		t.Fatalf("%s, %v", names(got), err)
	}
	if ancestry.Load() != 0 {
		t.Error("requested ancestors that no filter needs")
	}
	for _, tc := range []struct {
		filter, want       string
		ancestry, searched int32
	}{
		{`account.tags["n"] == "one"`, "gcp/one/us/main", 0, 1},
		{`account.name != "The one" && account.id != "off"`, "gcp/alone/us/main gcp/two/us/main", 0, 2},
		{`"folders/6" in account.paths`, "gcp/one/us/main gcp/two/us/main", 2, 2}, // a request per parent
		{`"organizations/1" in account.paths`, "gcp/one/us/main gcp/two/us/main", 2, 3},
		{`size(account.paths) == 0`, "gcp/alone/us/main", 2, 1},
	} {
		ancestry.Store(0)
		listed.Store(0)
		got, err := run(t, "discovery: {gke: [{accountFilter: '"+tc.filter+"'}]}", handler)
		if err != nil || names(got) != tc.want || ancestry.Load() != tc.ancestry || listed.Load() != tc.searched {
			t.Errorf("%s: %s, %v, %d ancestry requests, %d projects searched", tc.filter, names(got), err, ancestry.Load(), listed.Load())
		}
	}
	for _, name := range []string{"two", "search"} {
		denied = name
		if got, err := rerun(t, path, "discovery: {gke: [{}]}", handler); err == nil || names(got) != all {
			t.Errorf("%s denied: %s, %v", name, names(got), err)
		}
	}
	denied = ""
	// The API can also be disabled for the credentials rather than the project.
	disabledIn = "projects/999"
	if got, err := rerun(t, path, "discovery: {gke: [{}]}", handler); err == nil || names(got) != all {
		t.Errorf("disabled for the credentials: %s, %v", names(got), err)
	}
	disabledIn = "projects/3"
	// A listed project is supposed to have clusters.
	if _, err := run(t, "discovery: {gke: [{projects: [one, off]}]}", handler); err == nil {
		t.Error("disabled API of a listed project not reported")
	}
	hidden = "two"
	if got, err := rerun(t, path, "discovery: {gke: [{}]}", handler); err != nil || names(got) != "gcp/alone/us/main gcp/one/us/main" {
		t.Errorf("deleted project: %s, %v", names(got), err)
	}
}

func TestGKEEndpoints(t *testing.T) {
	const (
		ip      = `"endpoint":"10.0.0.1"`
		dnsOff  = `"dnsEndpointConfig":{"endpoint":"x.gke.goog"}`
		dnsOn   = `"dnsEndpointConfig":{"endpoint":"x.gke.goog","allowExternalTraffic":true}`
		noIP    = `"ipEndpointsConfig":{"enabled":false}`
		viaIP   = "https://10.0.0.1"
		viaDNS  = "https://x.gke.goog"
		running = `"status":"RUNNING"`
	)
	config := func(parts ...string) string {
		return `"controlPlaneEndpointsConfig":{` + strings.Join(parts, ",") + `}`
	}
	for name, tc := range map[string]struct {
		cluster       []string
		auto, dns, ip string // the server, or an error if empty
	}{
		"both":           {[]string{running, ip, config(dnsOn)}, viaDNS, viaDNS, viaIP},
		"DNS turned off": {[]string{running, ip, config(dnsOff)}, viaIP, "", viaIP},
		"before DNS":     {[]string{running, ip}, viaIP, "", viaIP},
		"only DNS":       {[]string{running, config(dnsOn, noIP)}, viaDNS, viaDNS, ""},
		"IP turned off":  {[]string{running, ip, config(dnsOn, noIP)}, viaDNS, viaDNS, ""},
		"name as IP":     {[]string{running, `"endpoint":"x.gke.goog"`, config(dnsOn)}, viaDNS, viaDNS, ""},
		"none":           {[]string{running, config(dnsOff, noIP)}, "", "", ""},
	} {
		handler := func(w http.ResponseWriter, r *http.Request) {
			other := fmt.Sprintf(`{"name":"other","location":"us","status":"RUNNING",%s,%s,"masterAuth":{"clusterCaCertificate":%q}}`, ip, config(dnsOn), ca)
			main := fmt.Sprintf(`{"name":"main","location":"us",%s,"masterAuth":{"clusterCaCertificate":%q}}`, strings.Join(tc.cluster, ","), ca)
			if strings.HasSuffix(r.URL.Path, "/clusters/main") {
				fmt.Fprint(w, main)
				return
			}
			fmt.Fprintf(w, `{"clusters":[%s,%s]}`, main, other)
		}
		for endpoint, want := range map[string]string{"": tc.auto, "auto": tc.auto, "dns": tc.dns, "ip": tc.ip} {
			for _, source := range []string{"projects: [p]", "clusters: [projects/p/locations/us/clusters/main]"} {
				got, err := run(t, fmt.Sprintf("discovery: {gke: [{%s, endpoint: %q}]}", source, endpoint), handler)
				var server string
				if got != nil && got.Clusters["gcp/p/us/main"] != nil {
					c := got.Clusters["gcp/p/us/main"]
					server = c.Server
					if hasCA := len(c.CertificateAuthorityData) > 0; hasCA != (server == viaIP) {
						t.Errorf("%s, %s, endpoint %q: CA set: %t", name, source, endpoint, hasCA)
					}
				}
				if server != want || (err != nil) != (want == "") {
					t.Errorf("%s, %s, endpoint %q: server %q, want %q, err %v", name, source, endpoint, server, want, err)
				}
				// It must not affect other clusters.
				if source == "projects: [p]" && (got == nil || got.Clusters["gcp/p/us/other"] == nil) {
					t.Errorf("%s, endpoint %q: other cluster is missing", name, endpoint)
				}
			}
		}
	}
}

// Clusters that are being created or deleted are not added, which is no failure. Known ones
// stay until they are gone, as deleting them can take long or fail.
func TestClusterStates(t *testing.T) {
	defer func() { azureCredential = cloudauth.AzureCredential }()
	azureCredential = func(_, tenant, _ string) (azcore.TokenCredential, error) { return tenantToken(tenant), nil }
	faults := fakeAWS(t)
	const aksID = "/subscriptions/s/resourceGroups/g/providers/Microsoft.ContainerService/managedClusters/main"
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		status := faults.status
		gke := fmt.Sprintf(`{"name":"main","location":"us","status":%q,"endpoint":"10.0.0.1","masterAuth":{"clusterCaCertificate":%q}}`, status, ca)
		aks := fmt.Sprintf(`{"id":%q,"name":"main","location":"l","properties":{"provisioningState":%q,"aadProfile":{}}}`, aksID, status)
		switch {
		case r.Method == http.MethodPost && status == "Vanished":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPost && status != "Succeeded" && status != "Failed":
			w.WriteHeader(http.StatusConflict)
		case r.Method == http.MethodPost:
			kc := "clusters: [{name: x, cluster: {server: 'https://x.example.com', certificate-authority-data: " + ca + "}}]"
			fmt.Fprintf(w, `{"kubeconfigs":[{"value":%q}]}`, base64.StdEncoding.EncodeToString([]byte(kc)))
		case strings.HasSuffix(r.URL.Path, "/managedClusters"):
			fmt.Fprintf(w, `{"value":[%s]}`, aks)
		case strings.EqualFold(r.URL.Path, aksID):
			fmt.Fprint(w, aks)
		case strings.HasSuffix(r.URL.Path, "/clusters"):
			fmt.Fprintf(w, `{"clusters":[%s]}`, gke)
		default:
			fmt.Fprint(w, gke)
		}
	}
	for _, tc := range []struct {
		searched, listed, ready string
		used                    []string // like any other
		kept                    []string // only if known before
		ignored                 []string
	}{
		{"eks: [{regions: [states-1]}]", "eks: [{clusters: ['arn:aws:eks:states-1:444444444444:cluster/main']}]", "ACTIVE",
			[]string{"UPDATING"}, []string{"DELETING", "FAILED"}, []string{"CREATING", "PENDING"}},
		{"gke: [{projects: [p]}]", "gke: [{clusters: [projects/p/locations/us/clusters/main]}]", "RUNNING",
			[]string{"RECONCILING", "DEGRADED"}, []string{"STOPPING", "ERROR"}, []string{"PROVISIONING"}},
		{"aks: [{subscriptions: [s]}]", "aks: [{clusters: [" + aksID + "]}]", "Succeeded",
			[]string{"Failed"}, []string{"Deleting"}, []string{"Creating"}},
	} {
		for _, source := range []string{tc.searched, tc.listed} {
			discovery := "discovery: {" + source + "}"
			path := filepath.Join(t.TempDir(), "kubeconfig")
			faults.status = tc.ready
			before, err := rerun(t, path, discovery, handler)
			if err != nil || len(before.Contexts) != 1 {
				t.Fatalf("%s: %s, %v", source, names(before), err)
			}
			known, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			for _, faults.status = range slices.Concat(tc.used, tc.kept) {
				if _, err := rerun(t, path, discovery, handler); err != nil {
					t.Errorf("%s, known and %s: %v", source, faults.status, err)
				}
				if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, known) {
					t.Errorf("%s, known and %s: the kubeconfig changed: %v", source, faults.status, err)
				}
			}
			for _, faults.status = range slices.Concat(tc.kept, tc.ignored) {
				// Not a failed search, but there is nothing to write.
				if _, err := run(t, discovery, handler); err == nil || !strings.Contains(err.Error(), "no clusters found that clusterFilter selects") {
					t.Errorf("%s, new and %s: %v", source, faults.status, err)
				}
			}
		}
	}
	// Deleted between being listed and being read.
	faults.status = "Vanished"
	if _, err := run(t, "discovery: {aks: [{subscriptions: [s], allowEmpty: true}]}", handler); err == nil || strings.Contains(err.Error(), "failed") {
		t.Errorf("vanished AKS cluster: %v", err)
	}
}

type tenantToken string

func (f tenantToken) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: "tenant-" + string(f), ExpiresOn: time.Now().Add(time.Hour)}, nil
}

func TestAKSTenants(t *testing.T) {
	defer func() { azureCredential = cloudauth.AzureCredential }()
	azureCredential = func(_, tenant, _ string) (azcore.TokenCredential, error) { return tenantToken(tenant), nil }
	denied := false
	listed := make(map[string]int) // failures by resource group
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
			fmt.Fprint(w, `{"value":[{"subscriptionId":"S2","state":"Enabled","displayName":"Second","tags":{"env":"prod"}}]}`)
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
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/Main"):
			if parts := strings.Split(r.URL.Path, "/"); listed[parts[4]] != 0 {
				w.WriteHeader(listed[parts[4]])
				return
			}
			fmt.Fprintf(w, `{"id":%q,"name":"Main","location":"westeurope","properties":{"provisioningState":"Succeeded","aadProfile":{}}}`, r.URL.Path)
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
	for _, filter := range []string{`account.tags["env"] == "prod"`, `account.name == "Second"`} {
		if got, err := run(t, "discovery: {aks: [{tenantID: a, accountFilter: '"+filter+"'}]}", handler); err != nil || names(got) != "azure/s2/rg/main" {
			t.Errorf("%s: %s, %v", filter, names(got), err)
		}
	}
	// Azure has clusters with the same name in different resource groups.
	const twoGroups = "discovery: {aks: [{tenantID: a, allowEmpty: true, clusters: [/subscriptions/S1/resourceGroups/x/providers/Microsoft.ContainerService/managedClusters/Main, " +
		"/subscriptions/S1/resourceGroups/y/providers/Microsoft.ContainerService/managedClusters/Main]}]}"
	listedPath := filepath.Join(t.TempDir(), "kubeconfig")
	for _, tc := range []struct {
		x, y int
		want string
	}{
		{0, 0, "azure/s1/x/main azure/s1/y/main"},
		{http.StatusForbidden, 0, "azure/s1/x/main azure/s1/y/main"},
		{http.StatusForbidden, http.StatusNotFound, "azure/s1/x/main"},
	} {
		listed["x"], listed["y"] = tc.x, tc.y
		if got, err := rerun(t, listedPath, twoGroups, handler); (err != nil) != (tc.x != 0) || names(got) != tc.want {
			t.Errorf("listed clusters %+v: %s, %v", tc, names(got), err)
		}
	}
	path := filepath.Join(t.TempDir(), "kubeconfig")
	want := names(got)
	if got, err := rerun(t, path, tenants, handler); err != nil || names(got) != want {
		t.Fatalf("%s, %v", names(got), err)
	}
	denied = true
	if got, err := run(t, tenants, handler); err == nil || names(got) != "azure/s1/rg/main azure/s3/rg/main" {
		t.Errorf("denied subscription: %s, %v", names(got), err)
	}
	if got, err := rerun(t, path, tenants, handler); err == nil || names(got) != want {
		t.Errorf("denied subscription with previous kubeconfig: %s, %v", names(got), err)
	}
}

// The certificate of a local account gives full access, so it must stay out of the ConfigMap.
func TestAKSLocalAccounts(t *testing.T) {
	defer func() { azureCredential = cloudauth.AzureCredential }()
	azureCredential = func(_, tenant, _ string) (azcore.TokenCredential, error) { return tenantToken(tenant), nil }
	const prefix = "/subscriptions/S1/resourcegroups/RG/providers/Microsoft.ContainerService/managedClusters/"
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			kc := "clusters: [{name: x, cluster: {server: 'https://x.example.com', certificate-authority-data: " + ca + "}}]\n" +
				"users: [{name: u, user: {client-certificate-data: c2VjcmV0, client-key-data: c2VjcmV0, token: secret}}]"
			fmt.Fprintf(w, `{"kubeconfigs":[{"value":%q}]}`, base64.StdEncoding.EncodeToString([]byte(kc)))
			return
		}
		cluster := func(name, properties string) string {
			return fmt.Sprintf(`{"id":%q,"name":%q,"location":"westeurope","properties":{%s}}`, prefix+name, name, properties)
		}
		fmt.Fprintf(w, `{"value":[%s,%s,%s,%s]}`, cluster("entra", `"aadProfile":{}`), cluster("local", ""), cluster("local2", ""),
			cluster("none", `"disableLocalAccounts":true`))
	}
	path := filepath.Join(t.TempDir(), "kubeconfig")
	source := func(local bool) string {
		return fmt.Sprintf("discovery: {aks: [{tenantID: a, subscriptions: [S1], localAccounts: %t}]}", local)
	}
	got, err := rerun(t, path, source(true), handler)
	id := strings.ToLower(prefix)
	check(t, got, err, map[string]string{
		"azure/s1/rg/entra":  "aks --tenant-id a",
		"azure/s1/rg/local":  "aks --resource-id " + id + "local --tenant-id a --local-account",
		"azure/s1/rg/local2": "aks --resource-id " + id + "local2 --tenant-id a --local-account",
	})
	if len(got.AuthInfos) != 2 {
		t.Errorf("got %d users, want one per identity and kind of login", len(got.AuthInfos))
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"secret", "c2VjcmV0", "client-key", "client-certificate"} {
		if strings.Contains(string(raw), secret) {
			t.Errorf("kubeconfig contains %q", secret)
		}
	}
	// Turning the option off removes them again.
	got, err = rerun(t, path, source(false), handler)
	check(t, got, err, map[string]string{"azure/s1/rg/entra": "aks --tenant-id a"})
}

func TestNoSources(t *testing.T) {
	if _, err := run(t, "", nil); err == nil {
		t.Error("no sources accepted")
	}
}

func TestConfigMap(t *testing.T) {
	for name, existing := range map[string]*corev1.ConfigMap{
		"absent": nil,
		"empty":  {ObjectMeta: metav1.ObjectMeta{Name: "clusters", Namespace: "ns"}},
		"filled": {ObjectMeta: metav1.ObjectMeta{Name: "clusters", Namespace: "ns"}, Data: map[string]string{"kubeconfig": "old", "other": "kept"}},
	} {
		client := fake.NewClientset()
		if existing != nil {
			client = fake.NewClientset(existing)
		}
		store := func() *configMap {
			return &configMap{client: client, namespace: "ns", name: "clusters", key: "kubeconfig", logger: slog.Default()}
		}
		for i := range 2 {
			s := store()
			old, err := s.Load(t.Context())
			if want := map[bool]string{true: "new", false: map[bool]string{true: "old"}[name == "filled"]}[i == 1]; err != nil || string(old) != want {
				t.Fatalf("%s: loaded %q, %v, want %q", name, old, err, want)
			}
			if err := s.Save(t.Context(), []byte("new")); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if err := s.Save(t.Context(), make([]byte, maxConfigMapBytes+1)); err == nil {
				t.Errorf("%s: oversized kubeconfig accepted", name)
			}
		}
		cm, err := client.CoreV1().ConfigMaps("ns").Get(t.Context(), "clusters", metav1.GetOptions{})
		if err != nil || cm.Data["kubeconfig"] != "new" || existing != nil && cm.Data["other"] != existing.Data["other"] {
			t.Errorf("%s: %v %v", name, cm, err)
		}
		writes := 0
		for _, a := range client.Actions() {
			if a.GetVerb() != "get" {
				writes++
			}
		}
		if writes != 1 {
			t.Errorf("%s: %d writes, want only the first", name, writes)
		}
	}
}

func TestFile(t *testing.T) {
	file := File(filepath.Join(t.TempDir(), "kubeconfig"))
	for _, content := range []string{"", "a", "b"} {
		if content != "" {
			if err := file.Save(t.Context(), []byte(content)); err != nil {
				t.Fatal(err)
			}
		}
		if got, err := file.Load(t.Context()); err != nil || string(got) != content {
			t.Fatalf("got %q, %v", got, err)
		}
	}
	if left, _ := os.ReadDir(filepath.Dir(string(file))); len(left) != 1 {
		t.Fatalf("temporary files left: %v", left)
	}
}
