package filter

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/bored-engineer/icekube/internal/cloudauth"
)

func parse(t *testing.T, target any, source string) error {
	t.Helper()
	raw, err := yaml.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	return yaml.Unmarshal(raw, target)
}

func TestClusters(t *testing.T) {
	eks := Cluster{Context: "aws/1/us-east-1/main", Server: "https://main", Metadata: cloudauth.Metadata{
		Provider: "eks", ID: "arn", Account: "1", Location: "us-east-1", Name: "main", CreatedAt: "2024-01-02T03:04:05+00:00",
		Tags: map[string]string{"env": "prod", "kubernetes.io/team": "a", "empty": "", "size": "5"}}}
	plain := Cluster{Context: "dev", Metadata: cloudauth.Metadata{Name: "dev"}} // no metadata
	for source, want := range map[string][2]bool{
		``:                              {true, true},
		`cluster.tags["env"] == "prod"`: {true, false},
		`cluster.tags.env == "prod"`:    {true, false},
		`cluster.tags["env"] != "prod"`: {false, true}, // a missing tag is empty
		`cluster.tags["kubernetes.io/team"] in ["a", "b"]`:            {true, false},
		`"env" in cluster.tags`:                                       {true, false},
		`"empty" in cluster.tags`:                                     {true, false},
		`!("other" in cluster.tags)`:                                  {true, true},
		`cluster.tags.exists(k, k.startsWith("kubernetes.io/"))`:      {true, false},
		`cluster.tags.all(k, cluster.tags[k] != "x")`:                 {true, true},
		`size(cluster.tags) == 0`:                                     {false, true},
		`cluster.context.matches("^aws/1/")`:                          {true, false},
		`cluster.provider == "eks" && cluster.account == "1"`:         {true, false},
		`cluster.location.startsWith("us-") || cluster.name == "dev"`: {true, true},
		`cluster.name.lowerAscii() == "main" && cluster.server != ""`: {true, false},
		`cluster.createdAt > timestamp("2024-01-01T00:00:00Z")`:       {true, false},
		`cluster.id == "" && cluster.resourceGroup == ""`:             {false, true},
		`"size" in cluster.tags && int(cluster.tags["size"]) >= 5`:    {true, false},
	} {
		var f Clusters
		if err := parse(t, &f, source); err != nil {
			t.Errorf("%s: %v", source, err)
			continue
		}
		for i, c := range []Cluster{eks, plain} {
			if got, err := f.Match(c); err != nil || got != want[i] {
				t.Errorf("%s: %s: %v, %v, want %v", source, c.Context, got, err, want[i])
			}
		}
	}
	var f Clusters
	if err := parse(t, &f, `int(cluster.tags["size"]) >= 5`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Match(plain); err == nil {
		t.Error("evaluation error not reported")
	}
	if ok, err := (*Clusters)(nil).Match(plain); !ok || err != nil {
		t.Errorf("no filter: %v, %v", ok, err)
	}
}

func TestAccounts(t *testing.T) {
	a := Account{Provider: "eks", ID: "1", Name: "Payments", Email: "a@example.com", Paths: []string{"o-1/r-1/ou-prod/"},
		Tags: map[string]string{"env": "prod"}}
	for source, tc := range map[string]struct{ match, tags, name bool }{
		`account.tags["env"] == "prod"`:                               {true, true, false},
		`account.tags.env == "prod"`:                                  {true, true, false},
		`"env" in account.tags`:                                       {true, true, false},
		`account.tags.exists(k, k == "env")`:                          {true, true, false},
		`account.id != "1"`:                                           {false, false, false},
		`account.name.startsWith("Pay")`:                              {true, false, true},
		`account.paths.exists(p, p.contains("/ou-prod/"))`:            {true, false, false},
		`account.provider == "eks" && account.email.endsWith(".com")`: {true, false, false},
	} {
		var f Accounts
		if err := parse(t, &f, source); err != nil {
			t.Errorf("%s: %v", source, err)
			continue
		}
		if got, err := f.Match(a); err != nil || got != tc.match {
			t.Errorf("%s: %v, %v", source, got, err)
		}
		if f.Uses(AccountTags) != tc.tags || f.Uses(AccountName) != tc.name {
			t.Errorf("%s: wrong variables %v", source, f.variables)
		}
		if _, err := f.Match(Account{}); err != nil {
			t.Errorf("%s: empty account: %v", source, err)
		}
	}
}

// Mistakes have to show up when loading the configuration, not as missing clusters.
func TestInvalid(t *testing.T) {
	for source, want := range map[string]string{
		`cluster.tag["env"] == "prod"`: "undeclared",
		`account.id == "1"`:            "undeclared",
		`cluster.name`:                 "not a condition",
		`cluster.name == 1`:            "no matching overload",
		`cluster.name ==`:              "Syntax error",
		`has(cluster.tags.env)`:        "has() is not supported",
	} {
		if err := parse(t, new(Clusters), source); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", source, err, want)
		}
	}
	if err := yaml.Unmarshal([]byte(`["^prod-"]`), new(Clusters)); err == nil {
		t.Error("list accepted")
	}
}

func TestRegions(t *testing.T) {
	var f Regions
	if err := parse(t, &f, `region.name.startsWith("us-") && region.name != "us-west-1"`); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]bool{"us-east-1": true, "us-west-1": false, "eu-west-1": false} {
		if got, err := f.Match(name); err != nil || got != want {
			t.Errorf("%s: %v, %v", name, got, err)
		}
	}
	if err := parse(t, new(Regions), `region == "us-east-1"`); err == nil {
		t.Error("undeclared variable accepted")
	}
}
