package discover

import (
	"testing"

	"github.com/bored-engineer/icekube/internal/cloudauth"
)

// A cluster that was not found is only gone if the smallest search around it succeeded.
func TestMayStillExist(t *testing.T) {
	known := cloudauth.Metadata{Provider: "eks", Account: "1", Location: "us", Name: "main"}
	provider, region, account, cluster := scope{provider: "eks"}, scope{provider: "eks", location: "us"},
		scope{"eks", "1", "us", "", ""}, scope{"eks", "1", "us", "main", ""}
	for name, tc := range map[string]struct {
		cluster          cloudauth.Metadata
		failed, searched []scope
		want             bool
	}{
		"nothing failed":                         {known, nil, []scope{account}, false},
		"not configured anymore":                 {known, nil, nil, false},
		"account failed":                         {known, []scope{account}, nil, true},
		"other account failed":                   {known, []scope{{"eks", "2", "us", "", ""}}, nil, false},
		"other region failed":                    {known, []scope{{"eks", "1", "eu", "", ""}}, []scope{account}, false},
		"other cloud failed":                     {known, []scope{{provider: "gke"}}, nil, false},
		"organization failed":                    {known, []scope{provider}, nil, true},
		"organization failed, account searched":  {known, []scope{provider}, []scope{account}, false},
		"unknown account failed, known searched": {known, []scope{region}, []scope{account}, false},
		"two sources disagree":                   {known, []scope{account}, []scope{account}, false},
		"listed, but not readable":               {known, []scope{cluster}, []scope{account}, true},
		"zone failed in searched project": {cloudauth.Metadata{Provider: "gke", Account: "p", Location: "us-b", Name: "main"},
			[]scope{{"gke", "p", "us-b", "", ""}}, []scope{{provider: "gke", account: "p"}}, true},
		"case of Azure IDs": {cloudauth.Metadata{Provider: "aks", Account: "abc"}, []scope{{provider: "aks", account: "ABC"}}, nil, true},
		"same name in other resource group": {cloudauth.Metadata{Provider: "aks", Account: "a", ResourceGroup: "x", Name: "main"},
			[]scope{{"aks", "a", "", "main", "y"}}, nil, false},
		"no metadata, failure":        {cloudauth.Metadata{}, []scope{account}, []scope{account}, true},
		"no metadata, nothing failed": {cloudauth.Metadata{}, nil, []scope{account}, false},
	} {
		r := result{searched: tc.searched}
		for _, s := range tc.failed {
			r.fail(s, nil)
		}
		if got := r.mayStillExist(tc.cluster); got != tc.want {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}
