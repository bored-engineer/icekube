package discover

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/oauth2"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/config"
	"github.com/bored-engineer/icekube/internal/filter"
)

var errNotFound = errors.New("not found")

var projectInName = regexp.MustCompile(`/projects/([^/]+)/`)

func (f *finder) findGKE(ctx context.Context, s config.GKESource) (out result) {
	tokens, err := cloudauth.GoogleTokenSource(s.ImpersonateServiceAccount)
	if err != nil {
		out.fail(scope{provider: "gke"}, fmt.Errorf("find Google credentials: %w", err))
		return out
	}
	if len(s.Clusters) > 0 {
		return parallel(ctx, f.limits, f.limits.requests, s.Clusters, func(ctx context.Context, id string) result {
			return f.listedGKE(ctx, tokens, id, s)
		})
	}
	if len(s.Projects)+len(s.Scopes) == 0 {
		return f.visibleProjects(ctx, tokens, s)
	}
	projects := slices.Clone(s.Projects)
	found := make(map[string]filter.Account)
	for _, name := range s.Scopes {
		inScope, err := f.projectsWithClusters(ctx, tokens, name)
		if err != nil {
			out.fail(scope{provider: "gke"}, err)
			continue
		}
		for _, project := range inScope {
			found[project.ID] = project
		}
	}
	var lookup func(context.Context, *filter.Account) error
	if s.AccountFilter.Uses(filter.AccountName, filter.AccountTags) {
		lookup = func(ctx context.Context, a *filter.Account) error {
			var project struct {
				DisplayName string
				Labels      map[string]string
			}
			if err := f.getGoogle(ctx, tokens, f.projects+"/v3/projects/"+url.PathEscape(a.ID), &project); err != nil {
				return fmt.Errorf("get project: %w", err)
			}
			a.Name, a.Tags = project.DisplayName, project.Labels
			return nil
		}
	}
	selected, failed := selectAccounts(ctx, f.limits, slices.Collect(maps.Values(found)), s.AccountFilter, lookup)
	out.add(failed)
	projects = append(projects, selected...)
	slices.Sort(projects)
	out.add(parallel(ctx, f.limits, f.limits.accounts, slices.Compact(projects), func(ctx context.Context, project string) result {
		return f.projectClusters(ctx, tokens, project, "", s)
	}))
	return out
}

type googleProject struct {
	Name                                  string // projects/NUMBER
	ProjectID, DisplayName, State, Parent string
	Labels                                map[string]string
}

// visibleProjects searches all projects that the identity can see. There is no cheaper way
// to find those that use GKE, short of the Cloud Asset API: asking whether the GKE API is
// enabled takes a request per project too, while listing clusters tells just as well.
func (f *finder) visibleProjects(ctx context.Context, tokens oauth2.TokenSource, s config.GKESource) (out result) {
	projects, err := f.searchProjects(ctx, tokens)
	if err != nil {
		out.fail(scope{provider: "gke"}, fmt.Errorf("search projects: %w", err))
		return out
	}
	numbers := make(map[string]string)
	parents := make(map[string]string)
	examples := make(map[string]string) // a project for each parent
	accounts := make([]filter.Account, 0, len(projects))
	for _, p := range projects {
		numbers[p.ProjectID], parents[p.ProjectID] = p.Name, p.Parent
		if p.Parent != "" {
			examples[p.Parent] = p.ProjectID
		}
		accounts = append(accounts, filter.Account{Provider: "gke", ID: p.ProjectID, Name: p.DisplayName, Tags: p.Labels})
	}
	var lookup func(context.Context, *filter.Account) error
	if s.AccountFilter.Uses(filter.AccountPaths) {
		type ancestors struct {
			paths []string
			err   error
		}
		above := make(map[string]ancestors)
		names := slices.Sorted(maps.Keys(examples))
		for i, a := range each(ctx, f.limits, f.limits.requests, names, func(ctx context.Context, parent string) ancestors {
			paths, err := f.projectAncestors(ctx, tokens, examples[parent])
			return ancestors{paths, err}
		}) {
			above[names[i]] = a
		}
		lookup = func(_ context.Context, a *filter.Account) error {
			found := above[parents[a.ID]]
			a.Paths = found.paths
			return found.err
		}
	}
	selected, failed := selectAccounts(ctx, f.limits, accounts, s.AccountFilter, lookup)
	out.add(failed)
	out.add(parallel(ctx, f.limits, f.limits.accounts, selected, func(ctx context.Context, project string) result {
		return f.projectClusters(ctx, tokens, project, numbers[project], s)
	}))
	return out
}

func (f *finder) searchProjects(ctx context.Context, tokens oauth2.TokenSource) ([]googleProject, error) {
	ctx, cancel := f.limits.context(ctx)
	defer cancel()
	var projects []googleProject
	query := url.Values{"pageSize": {"500"}}
	for {
		var page struct {
			Projects      []googleProject
			NextPageToken string
		}
		if err := f.getGoogle(ctx, tokens, f.projects+"/v3/projects:search?"+query.Encode(), &page); err != nil {
			return nil, err
		}
		for _, p := range page.Projects {
			if p.State == "ACTIVE" {
				projects = append(projects, p)
			}
		}
		if page.NextPageToken == "" {
			return projects, nil
		}
		query.Set("pageToken", page.NextPageToken)
	}
}

// projectAncestors returns the folders and the organization above a project.
func (f *finder) projectAncestors(ctx context.Context, tokens oauth2.TokenSource, project string) ([]string, error) {
	var resp struct {
		Ancestor []struct{ ResourceID struct{ Type, ID string } }
	}
	if err := f.callGoogle(ctx, tokens, http.MethodPost, f.projects+"/v1/projects/"+url.PathEscape(project)+":getAncestry", &resp); err != nil {
		return nil, fmt.Errorf("get ancestors of project %s: %w", project, err)
	}
	var paths []string
	for _, a := range resp.Ancestor {
		if a.ResourceID.Type != "project" {
			paths = append(paths, a.ResourceID.Type+"s/"+a.ResourceID.ID)
		}
	}
	return paths, nil
}

// projectsWithClusters avoids asking every project of an organization, most of which do
// not even have the GKE API enabled.
func (f *finder) projectsWithClusters(ctx context.Context, tokens oauth2.TokenSource, scope string) ([]filter.Account, error) {
	ctx, cancel := f.limits.context(ctx)
	defer cancel()
	var projects []filter.Account
	query := url.Values{"assetTypes": {"container.googleapis.com/Cluster"}, "pageSize": {"500"}}
	for {
		var page struct {
			Results []struct {
				Name, Organization string
				Folders            []string
			}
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
			paths := slices.Clone(r.Folders)
			if r.Organization != "" {
				paths = append(paths, r.Organization)
			}
			projects = append(projects, filter.Account{Provider: "gke", ID: m[1], Paths: paths})
		}
		if page.NextPageToken == "" {
			return projects, nil
		}
		query.Set("pageToken", page.NextPageToken)
	}
}

type gkeCluster struct {
	Name, Location, SelfLink, Status, Endpoint, CreateTime string

	ResourceLabels              map[string]string
	MasterAuth                  struct{ ClusterCaCertificate string }
	ControlPlaneEndpointsConfig struct {
		DNSEndpointConfig struct {
			Endpoint             string // also present if users may not use it
			AllowExternalTraffic bool
		}
		IPEndpointsConfig struct{ Enabled *bool }
	}
}

func (c gkeCluster) state() state {
	switch c.Status {
	case "PROVISIONING":
		return starting
	case "STOPPING", "ERROR": // Google deletes the latter by itself.
		return ending
	}
	return usable
}

// useDNS chooses between the endpoints that the cluster offers. The one for DNS is on
// Google's frontend, so it does not need a network connection to the cluster. The choice
// only depends on the settings of the cluster, as any change restarts its streams.
func (c gkeCluster) useDNS(want string) (bool, error) {
	endpoints := c.ControlPlaneEndpointsConfig
	dns := endpoints.DNSEndpointConfig.AllowExternalTraffic && endpoints.DNSEndpointConfig.Endpoint != ""
	_, err := netip.ParseAddr(c.Endpoint)
	ip := err == nil && (endpoints.IPEndpointsConfig.Enabled == nil || *endpoints.IPEndpointsConfig.Enabled)
	switch {
	case want != "ip" && dns:
		return true, nil
	case want != "dns" && ip:
		return false, nil
	case want == "auto":
		return false, errors.New("the cluster has neither a DNS endpoint that allows external traffic nor an IP endpoint")
	case want == "dns":
		return false, errors.New("the cluster has no DNS endpoint that allows external traffic")
	}
	return false, errors.New("the cluster has no IP endpoint")
}

// projectClusters accepts that the GKE API is disabled if the number of the project
// ("projects/NUMBER") is given.
func (f *finder) projectClusters(ctx context.Context, tokens oauth2.TokenSource, project, number string, s config.GKESource) (out result) {
	where := scope{provider: "gke", account: project}
	if _, err := strconv.Atoi(project); err == nil {
		where.account = "" // the number of a project, while the metadata has its ID
	}
	var resp struct {
		Clusters     []gkeCluster
		MissingZones []string
	}
	if err := f.getGoogle(ctx, tokens, f.gke+"/v1/projects/"+url.PathEscape(project)+"/locations/-/clusters", &resp); err != nil {
		// It can also be disabled in the project of the credentials, which says nothing.
		var disabled *disabledError
		if number != "" && errors.As(err, &disabled) && disabled.project == number {
			out.searched = append(out.searched, where)
			return out
		}
		out.fail(where, fmt.Errorf("list clusters of project %s: %w", project, err))
		return out
	}
	for _, c := range resp.Clusters {
		if m := projectInName.FindStringSubmatch(c.SelfLink); m != nil {
			where.account = m[1]
		}
	}
	if where.account != "" {
		out.searched = append(out.searched, where)
	}
	for _, zone := range resp.MissingZones {
		// Clusters are either in a zone or in the region around it.
		locations := []string{zone}
		if i := strings.LastIndexByte(zone, '-'); i > 0 {
			locations = append(locations, zone[:i])
		}
		for _, location := range locations {
			failed := where
			failed.location = location
			out.fail(failed, fmt.Errorf("list clusters of project %s: no response from %s", project, zone))
		}
	}
	for _, c := range resp.Clusters {
		entry, err := newGKECluster(c, where.account, s)
		if err != nil {
			out.fail(scope{provider: "gke", account: where.account, location: c.Location, name: c.Name}, err)
			continue
		}
		out.clusters = append(out.clusters, entry)
	}
	return out
}

// listedGKE reads a cluster given by projects/ID/locations/LOCATION/clusters/NAME.
func (f *finder) listedGKE(ctx context.Context, tokens oauth2.TokenSource, id string, s config.GKESource) (out result) {
	parts := strings.Split(id, "/")
	where := scope{provider: "gke", account: parts[1], location: parts[3], name: parts[5]}
	var c gkeCluster
	err := f.getGoogle(ctx, tokens, f.gke+"/v1/"+id, &c)
	if errors.Is(err, errNotFound) {
		f.logger.Warn("listed cluster does not exist", "id", id)
		out.searched = append(out.searched, where)
		return out
	}
	if err != nil {
		out.fail(where, fmt.Errorf("get cluster: %w", err))
		return out
	}
	entry, err := newGKECluster(c, where.account, s)
	if err != nil {
		out.fail(where, err)
		return out
	}
	out.searched = append(out.searched, where)
	out.clusters = append(out.clusters, entry)
	return out
}

func newGKECluster(c gkeCluster, project string, s config.GKESource) (cluster, error) {
	out := cluster{
		name:  fmt.Sprintf("gcp/%s/%s/%s", project, c.Location, c.Name),
		login: []string{"gke"},
		meta: cloudauth.Metadata{Provider: "gke", Account: project, Location: c.Location, Name: c.Name,
			ID:        fmt.Sprintf("projects/%s/locations/%s/clusters/%s", project, c.Location, c.Name),
			CreatedAt: c.CreateTime, Tags: c.ResourceLabels},
	}
	if s.ImpersonateServiceAccount != "" {
		out.login = append(out.login, "--impersonate-service-account", s.ImpersonateServiceAccount)
	}
	if out.state = c.state(); out.state != usable {
		return out, nil
	}
	dns, err := c.useDNS(s.Endpoint)
	if err != nil {
		return out, err
	}
	if dns {
		// Its certificate is publicly trusted.
		out.server = "https://" + c.ControlPlaneEndpointsConfig.DNSEndpointConfig.Endpoint
		return out, nil
	}
	out.server = "https://" + c.Endpoint
	out.ca, err = decodeCA(c.MasterAuth.ClusterCaCertificate)
	return out, err
}

func (f *finder) getGoogle(ctx context.Context, tokens oauth2.TokenSource, target string, out any) error {
	return f.callGoogle(ctx, tokens, http.MethodGet, target, out)
}

// callGoogle retries what may be temporary, for longer if the server asks for that.
func (f *finder) callGoogle(ctx context.Context, tokens oauth2.TokenSource, method, target string, out any) error {
	const attempts = 5
	for attempt := 1; ; attempt++ {
		wait, err := f.tryGoogle(ctx, tokens, method, target, out)
		if err == nil || wait < 0 || attempt == attempts {
			return err
		}
		backoff := f.retryWait << (attempt - 1)
		wait = max(wait, backoff/2+rand.N(backoff))
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last error: %w)", context.Cause(ctx), err)
		case <-time.After(wait):
		}
	}
}

// tryGoogle returns how long to wait at least before trying again, or -1 not to.
func (f *finder) tryGoogle(ctx context.Context, tokens oauth2.TokenSource, method, target string, out any) (time.Duration, error) {
	token, err := tokens.Token()
	if err != nil {
		var refused *oauth2.RetrieveError
		if errors.As(err, &refused) && refused.Response != nil && !temporary(refused.Response.StatusCode) {
			return -1, err
		}
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, method, target, nil)
	if err != nil {
		return -1, err
	}
	token.SetAuthHeader(req)
	resp, err := f.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("%s: %.500s", resp.Status, body)
		if resp.StatusCode == http.StatusNotFound {
			return -1, fmt.Errorf("%w: %.500s", errNotFound, body)
		}
		if project := disabledIn(body); project != "" {
			return -1, &disabledError{project, err}
		}
		if !temporary(resp.StatusCode) {
			return -1, err
		}
		seconds, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
		return time.Duration(max(0, seconds)) * time.Second, err
	}
	if err := json.Unmarshal(body, out); err != nil {
		return -1, err
	}
	return 0, nil
}

// disabledError is returned if the API is not enabled in a project ("projects/NUMBER").
type disabledError struct {
	project string
	error
}

func disabledIn(body []byte) string {
	var resp struct {
		Error struct {
			Details []struct {
				Reason, Domain string
				Metadata       map[string]string
			}
		}
	}
	if json.Unmarshal(body, &resp) != nil {
		return ""
	}
	for _, d := range resp.Error.Details {
		if d.Reason == "SERVICE_DISABLED" && d.Domain == "googleapis.com" {
			return d.Metadata["consumer"]
		}
	}
	return ""
}

func temporary(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500
}
