package discover

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"time"

	"golang.org/x/oauth2"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/config"
)

var projectInName = regexp.MustCompile(`/projects/([^/]+)/`)

func (f *finder) findGKE(ctx context.Context, s config.GKESource) ([]cluster, error) {
	tokens, err := cloudauth.GoogleTokenSource(s.ImpersonateServiceAccount)
	if err != nil {
		return nil, fmt.Errorf("find Google credentials: %w", err)
	}
	projects := slices.Clone(s.Projects)
	for _, scope := range s.Scopes {
		inScope, err := f.projectsWithClusters(ctx, tokens, scope)
		if err != nil {
			return nil, err
		}
		projects = append(projects, inScope...)
	}
	slices.Sort(projects)
	return parallel(ctx, slices.Compact(projects), func(ctx context.Context, project string) ([]cluster, error) {
		return f.projectClusters(ctx, tokens, project, s)
	})
}

// projectsWithClusters avoids asking every project of an organization, most of which do
// not even have the GKE API enabled.
func (f *finder) projectsWithClusters(ctx context.Context, tokens oauth2.TokenSource, scope string) ([]string, error) {
	var projects []string
	query := url.Values{"assetTypes": {"container.googleapis.com/Cluster"}, "pageSize": {"500"}}
	for {
		var page struct {
			Results       []struct{ Name string }
			NextPageToken string
		}
		if err := f.getGoogle(ctx, tokens, f.assets+"/v1/"+scope+":searchAllResources?"+query.Encode(), &page); err != nil {
			return nil, fmt.Errorf("search %s: %w", scope, err)
		}
		for _, r := range page.Results {
			m := projectInName.FindStringSubmatch(r.Name)
			if m == nil {
				return nil, fmt.Errorf("search %s: no project in %q", scope, r.Name)
			}
			projects = append(projects, m[1])
		}
		if page.NextPageToken == "" {
			return projects, nil
		}
		query.Set("pageToken", page.NextPageToken)
	}
}

func (f *finder) projectClusters(ctx context.Context, tokens oauth2.TokenSource, project string, s config.GKESource) ([]cluster, error) {
	var resp struct {
		Clusters []struct {
			Name, Location, SelfLink, Endpoint, CreateTime string

			ResourceLabels              map[string]string
			MasterAuth                  struct{ ClusterCaCertificate string }
			ControlPlaneEndpointsConfig struct {
				DNSEndpointConfig struct{ Endpoint string }
			}
		}
		MissingZones []string
	}
	if err := f.getGoogle(ctx, tokens, f.gke+"/v1/projects/"+url.PathEscape(project)+"/locations/-/clusters", &resp); err != nil {
		return nil, fmt.Errorf("list clusters of project %s: %w", project, err)
	}
	if len(resp.MissingZones) > 0 {
		return nil, fmt.Errorf("list clusters of project %s: incomplete, no response from %v", project, resp.MissingZones)
	}
	var clusters []cluster
	for _, c := range resp.Clusters {
		if c.Endpoint == "" {
			continue // still being created
		}
		// The configuration may have the number of the project instead of its ID.
		if m := projectInName.FindStringSubmatch(c.SelfLink); m != nil {
			project = m[1]
		}
		out := cluster{
			name:   fmt.Sprintf("gcp/%s/%s/%s", project, c.Location, c.Name),
			server: "https://" + c.Endpoint,
			login:  []string{"gke"},
			meta: cloudauth.Metadata{Provider: "gke", Account: project, Location: c.Location, Name: c.Name,
				ID:        fmt.Sprintf("projects/%s/locations/%s/clusters/%s", project, c.Location, c.Name),
				CreatedAt: c.CreateTime, Tags: c.ResourceLabels},
		}
		if s.Endpoint == "dns" {
			host := c.ControlPlaneEndpointsConfig.DNSEndpointConfig.Endpoint
			if host == "" {
				return nil, fmt.Errorf("%s has no DNS endpoint", out.name)
			}
			out.server = "https://" + host
		} else {
			var err error
			if out.ca, err = decodeCA(out.name, c.MasterAuth.ClusterCaCertificate); err != nil {
				return nil, err
			}
		}
		if s.ImpersonateServiceAccount != "" {
			out.login = append(out.login, "--impersonate-service-account", s.ImpersonateServiceAccount)
		}
		clusters = append(clusters, out)
	}
	return clusters, nil
}

// getGoogle retries what may be temporary, as a single failure discards the whole run.
func (f *finder) getGoogle(ctx context.Context, tokens oauth2.TokenSource, target string, out any) error {
	const attempts = 4
	for attempt := 1; ; attempt++ {
		retry, err := f.tryGoogle(ctx, tokens, target, out)
		if err == nil || !retry || attempt == attempts {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(f.retryWait << (attempt - 1)):
		}
	}
}

func (f *finder) tryGoogle(ctx context.Context, tokens oauth2.TokenSource, target string, out any) (retry bool, err error) {
	token, err := tokens.Token()
	if err != nil {
		return false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return false, err
	}
	token.SetAuthHeader(req)
	resp, err := f.http.Do(req)
	if err != nil {
		return true, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return true, err
	}
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500,
			fmt.Errorf("%s: %.500s", resp.Status, body)
	}
	return false, json.Unmarshal(body, out)
}
