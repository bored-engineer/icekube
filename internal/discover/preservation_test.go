package discover

import (
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
)

func TestEmptySourceWithPartialFailure(t *testing.T) {
	googleCredentials(t)
	const cfg = "discovery: {gke: [{projects: [one,two]}]}"
	p := filepath.Join(t.TempDir(), "config")
	for _, partial := range []bool{false, true} {
		got, err := rerun(t, p, cfg, func(w http.ResponseWriter, r *http.Request) {
			if partial {
				if strings.Contains(r.URL.Path, "/one/") {
					fmt.Fprint(w, "{}")
				} else {
					w.WriteHeader(403)
				}
				return
			}
			fmt.Fprint(w, `{"clusters":[{"name":"main","location":"us","status":"RUNNING","endpoint":"10.0.0.1"}]}`)
		})
		if (err != nil) != partial || names(got) != "gcp/one/us/main gcp/two/us/main" {
			t.Errorf("partial=%v contexts=%v err=%v", partial, names(got), err)
		}
	}
}

func TestFilterErrorAfterExactLookup(t *testing.T) {
	googleCredentials(t)
	const cfg = "clusterFilter: 'int(cluster.tags[\"n\"]) > 0'\ndiscovery: {gke: [{clusters: [projects/one/locations/us/clusters/main, projects/two/locations/us/clusters/main]}]}"
	p := filepath.Join(t.TempDir(), "config")
	for _, partial := range []bool{false, true} {
		got, err := rerun(t, p, cfg, func(w http.ResponseWriter, r *http.Request) {
			n := "1"
			if partial && strings.Contains(r.URL.Path, "/one/") {
				n = "bad"
			}
			fmt.Fprintf(w, `{"name":"main","location":"us","status":"RUNNING","endpoint":"10.0.0.1","resourceLabels":{"n":%q}}`, n)
		})
		if (err != nil) != partial || names(got) != "gcp/one/us/main gcp/two/us/main" {
			t.Errorf("partial=%v contexts=%v err=%v", partial, names(got), err)
		}
	}
}
