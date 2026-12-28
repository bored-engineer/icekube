package discover

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/arn"
	"github.com/aws/aws-sdk-go-v2/service/account"
	accounttypes "github.com/aws/aws-sdk-go-v2/service/account/types"
	"github.com/aws/aws-sdk-go-v2/service/eks"
	ekstypes "github.com/aws/aws-sdk-go-v2/service/eks/types"
	"github.com/aws/aws-sdk-go-v2/service/organizations"
	orgtypes "github.com/aws/aws-sdk-go-v2/service/organizations/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/config"
	"github.com/bored-engineer/icekube/internal/filter"
)

func (f *finder) findEKS(ctx context.Context, s config.EKSSource) (out result) {
	var base []string
	if s.RoleARN != "" {
		base = []string{s.RoleARN}
	}
	if len(s.Clusters) > 0 {
		return parallel(ctx, f.limits, f.limits.accounts, s.Clusters, func(ctx context.Context, id string) result {
			return f.listedEKS(ctx, id, s, base)
		})
	}
	region := "" // to log in for
	if len(s.Regions) > 0 {
		region = s.Regions[0]
	}
	chains := [][]string{base} // the roles to assume for each account
	if s.AccountRole != "" {
		accounts := s.Accounts
		if len(accounts) == 0 {
			var err error
			if accounts, out, err = f.organizationAccounts(ctx, s, region, base); err != nil {
				out.fail(scope{provider: "eks"}, err)
				return out
			}
		}
		chains = nil
		partition := cloudauth.AWSPartition(cloudauth.AWSLoginRegion(region))
		if s.RoleARN != "" {
			if parsed, err := arn.Parse(s.RoleARN); err == nil && parsed.Partition != "" {
				partition = parsed.Partition
			}
		}
		for _, id := range accounts {
			chains = append(chains, append(slices.Clone(base), roleIn(partition, id, s.AccountRole)))
		}
	}
	type search struct {
		region string
		roles  []string
	}
	var searches []search
	type regions struct {
		names []string
		err   error
	}
	for i, r := range each(ctx, f.limits, f.limits.accounts, chains, func(ctx context.Context, roles []string) regions {
		if len(s.Regions) > 0 {
			return regions{names: s.Regions}
		}
		names, err := enabledRegions(ctx, s, roles)
		return regions{names, err}
	}) {
		if r.err != nil {
			out.fail(accountScope(chains[i]), fmt.Errorf("list regions: %w", r.err))
		}
		for _, name := range r.names {
			searches = append(searches, search{name, chains[i]})
		}
	}
	out.add(parallel(ctx, f.limits, f.limits.accounts, searches, func(ctx context.Context, q search) result {
		return regionClusters(ctx, q.region, s, q.roles)
	}))
	return out
}

func roleIn(partition, account, name string) string {
	return fmt.Sprintf("arn:%s:iam::%s:role/%s", partition, account, strings.TrimPrefix(name, "/"))
}

// listedEKS reads a cluster given by its ARN.
func (f *finder) listedEKS(ctx context.Context, id string, s config.EKSSource, roles []string) (out result) {
	want, err := arn.Parse(id)
	if err != nil {
		out.fail(scope{provider: "eks"}, err)
		return out
	}
	name := strings.TrimPrefix(want.Resource, "cluster/")
	where := scope{provider: "eks", account: want.AccountID, location: want.Region, name: name}
	if s.AccountRole != "" {
		roles = append(slices.Clone(roles), roleIn(want.Partition, want.AccountID, s.AccountRole))
	}
	cfg, err := cloudauth.AWSConfig(ctx, want.Region, s.ExternalID, roles...)
	if err != nil {
		out.fail(where, err)
		return out
	}
	c, err := describeEKS(ctx, eks.NewFromConfig(cfg), name, want.Region, s, roles)
	account := want.AccountID
	if err == nil && c != nil {
		account = c.meta.Account
	} else if err == nil && len(roles) == 0 {
		// Only the right account can tell that the cluster does not exist.
		var caller *sts.GetCallerIdentityOutput
		if caller, err = sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{}); err == nil {
			account = aws.ToString(caller.Account)
		}
	}
	if err == nil && account != want.AccountID {
		err = fmt.Errorf("the credentials are for account %s; set accountRole to a role in the account of the cluster", account)
	}
	if err != nil {
		out.fail(where, err)
		return out
	}
	out.searched = append(out.searched, where)
	if c == nil {
		f.logger.Warn("listed cluster does not exist", "id", id)
		return out
	}
	out.clusters = append(out.clusters, *c)
	return out
}

// loginRoles returns the roles to assume to log in to a cluster, and the external ID for
// the first one, given those that found it.
func loginRoles(s config.EKSSource, cluster arn.ARN, found []string) ([]string, string) {
	switch {
	case s.LoginRoleARN != "":
		// Assumed by the identity of the pod itself, so the external ID, which is for
		// roleARN, does not apply.
		return []string{s.LoginRoleARN}, ""
	case s.LoginRole != "":
		var roles []string
		if s.RoleARN != "" {
			roles = []string{s.RoleARN}
		}
		return append(roles, roleIn(cluster.Partition, cluster.AccountID, s.LoginRole)), s.ExternalID
	}
	return found, s.ExternalID
}

// accountScope is the account of the last role, or unknown for the pod's identity.
func accountScope(roles []string) scope {
	where := scope{provider: "eks"}
	if len(roles) > 0 {
		if role, err := arn.Parse(roles[len(roles)-1]); err == nil {
			where.account = role.AccountID
		}
	}
	return where
}

// enabledRegions returns the selected regions of the account that the roles lead to.
func enabledRegions(ctx context.Context, s config.EKSSource, roles []string) ([]string, error) {
	cfg, err := cloudauth.AWSConfig(ctx, "", s.ExternalID, roles...)
	if err != nil {
		return nil, err
	}
	var names []string
	pages := account.NewListRegionsPaginator(account.NewFromConfig(cfg), &account.ListRegionsInput{
		RegionOptStatusContains: []accounttypes.RegionOptStatus{accounttypes.RegionOptStatusEnabled, accounttypes.RegionOptStatusEnabledByDefault},
	})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, r := range page.Regions {
			name := aws.ToString(r.RegionName)
			selected, err := s.RegionFilter.Match(name)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			if selected {
				names = append(names, name)
			}
		}
	}
	return names, nil
}

// organizationAccounts returns the selected accounts, and failures of single ones.
func (f *finder) organizationAccounts(ctx context.Context, s config.EKSSource, region string, roles []string) ([]string, result, error) {
	cfg, err := cloudauth.AWSConfig(ctx, region, s.ExternalID, roles...)
	if err != nil {
		return nil, result{}, err
	}
	client := organizations.NewFromConfig(cfg)
	accounts, err := listAccounts(ctx, f.limits, client)
	if err != nil {
		return nil, result{}, fmt.Errorf("list accounts of the organization: %w", err)
	}
	var lookup func(context.Context, *filter.Account) error
	if s.AccountFilter.Uses(filter.AccountTags) {
		lookup = func(ctx context.Context, a *filter.Account) error {
			a.Tags = make(map[string]string)
			pages := organizations.NewListTagsForResourcePaginator(client, &organizations.ListTagsForResourceInput{ResourceId: aws.String(a.ID)})
			for pages.HasMorePages() {
				page, err := pages.NextPage(ctx)
				if err != nil {
					return fmt.Errorf("list tags of the account: %w", err)
				}
				for _, tag := range page.Tags {
					a.Tags[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
				}
			}
			return nil
		}
	}
	ids, failed := selectAccounts(ctx, f.limits, accounts, s.AccountFilter, lookup)
	return ids, failed, nil
}

func listAccounts(ctx context.Context, l limits, client *organizations.Client) ([]filter.Account, error) {
	ctx, cancel := l.context(ctx)
	defer cancel()
	var accounts []filter.Account
	pages := organizations.NewListAccountsPaginator(client, &organizations.ListAccountsInput{})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, a := range page.Accounts {
			// Roles of suspended accounts cannot be assumed.
			if a.State == orgtypes.AccountStateActive {
				accounts = append(accounts, filter.Account{Provider: "eks", ID: aws.ToString(a.Id), Name: aws.ToString(a.Name),
					Email: aws.ToString(a.Email), Paths: a.Paths})
			}
		}
	}
	return accounts, nil
}

func regionClusters(ctx context.Context, region string, s config.EKSSource, roles []string) (out result) {
	where := accountScope(roles)
	where.location = region
	cfg, err := cloudauth.AWSConfig(ctx, region, s.ExternalID, roles...)
	if err != nil {
		out.fail(where, err)
		return out
	}
	client := eks.NewFromConfig(cfg)
	var names []string
	pages := eks.NewListClustersPaginator(client, &eks.ListClustersInput{})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			out.fail(where, err)
			return out
		}
		names = append(names, page.Clusters...)
	}
	if where.account != "" {
		out.searched = append(out.searched, where)
	}
	for _, name := range names {
		c, err := describeEKS(ctx, client, name, region, s, roles)
		if err != nil {
			failed := where
			failed.name = name
			out.fail(failed, err)
		} else if c != nil {
			out.clusters = append(out.clusters, *c)
		}
	}
	return out
}

// describeEKS returns nothing if the cluster does not exist anymore.
func describeEKS(ctx context.Context, client *eks.Client, name, region string, s config.EKSSource, roles []string) (*cluster, error) {
	resp, err := client.DescribeCluster(ctx, &eks.DescribeClusterInput{Name: aws.String(name)})
	var gone *ekstypes.ResourceNotFoundException
	if errors.As(err, &gone) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	c := resp.Cluster
	if c == nil {
		return nil, errors.New("empty response")
	}
	id, err := arn.Parse(aws.ToString(c.Arn))
	if err != nil {
		return nil, err
	}
	out := &cluster{
		name:  fmt.Sprintf("%s/%s/%s/%s", cmp.Or(id.Partition, "aws"), id.AccountID, region, name),
		login: []string{"eks"},
		meta: cloudauth.Metadata{Provider: "eks", ID: id.String(), Account: id.AccountID,
			Location: region, Name: name, Tags: c.Tags},
	}
	if c.CreatedAt != nil {
		out.meta.CreatedAt = c.CreatedAt.UTC().Format(time.RFC3339)
	}
	switch c.Status {
	case ekstypes.ClusterStatusCreating, ekstypes.ClusterStatusPending:
		out.state = starting
		return out, nil
	case ekstypes.ClusterStatusDeleting, ekstypes.ClusterStatusFailed:
		out.state = ending
		return out, nil
	}
	if c.Endpoint == nil || c.CertificateAuthority == nil || c.CertificateAuthority.Data == nil {
		return nil, fmt.Errorf("the cluster is %s but has no endpoint", c.Status)
	}
	out.server = *c.Endpoint
	if out.ca, err = decodeCA(*c.CertificateAuthority.Data); err != nil {
		return nil, err
	}
	roles, externalID := loginRoles(s, id, roles)
	for _, role := range roles {
		out.login = append(out.login, "--role-arn", role)
	}
	if externalID != "" {
		out.login = append(out.login, "--external-id", externalID)
	}
	return out, nil
}
