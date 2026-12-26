package discover

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/arn"
	"github.com/aws/aws-sdk-go-v2/service/eks"
	ekstypes "github.com/aws/aws-sdk-go-v2/service/eks/types"
	"github.com/aws/aws-sdk-go-v2/service/organizations"
	orgtypes "github.com/aws/aws-sdk-go-v2/service/organizations/types"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/config"
)

func (f *finder) findEKS(ctx context.Context, s config.EKSSource) ([]cluster, error) {
	var base []string
	if s.RoleARN != "" {
		base = []string{s.RoleARN}
	}
	chains := [][]string{base} // the roles to assume for each account
	if s.AccountRole != "" {
		accounts := s.Accounts
		if len(accounts) == 0 {
			var err error
			if accounts, err = organizationAccounts(ctx, s, base); err != nil {
				return nil, err
			}
		}
		chains = nil
		for _, account := range accounts {
			role := fmt.Sprintf("arn:%s:iam::%s:role/%s", awsPartition(s.Regions[0]), account, strings.TrimPrefix(s.AccountRole, "/"))
			chains = append(chains, append(slices.Clone(base), role))
		}
	}
	type search struct {
		region string
		roles  []string
	}
	var searches []search
	for _, roles := range chains {
		for _, region := range s.Regions {
			searches = append(searches, search{region, roles})
		}
	}
	return parallel(ctx, searches, func(ctx context.Context, q search) ([]cluster, error) {
		clusters, err := regionClusters(ctx, q.region, s.ExternalID, q.roles)
		if err != nil {
			return nil, fmt.Errorf("region %s, roles %v: %w", q.region, q.roles, err)
		}
		return clusters, nil
	})
}

func organizationAccounts(ctx context.Context, s config.EKSSource, roles []string) ([]string, error) {
	cfg, err := cloudauth.AWSConfig(ctx, s.Regions[0], s.ExternalID, roles...)
	if err != nil {
		return nil, err
	}
	var accounts []string
	pages := organizations.NewListAccountsPaginator(organizations.NewFromConfig(cfg), &organizations.ListAccountsInput{})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list accounts of the organization: %w", err)
		}
		for _, a := range page.Accounts {
			// Roles of suspended accounts cannot be assumed.
			if a.State == orgtypes.AccountStateActive && !slices.Contains(s.ExcludeAccounts, aws.ToString(a.Id)) {
				accounts = append(accounts, aws.ToString(a.Id))
			}
		}
	}
	return accounts, nil
}

func regionClusters(ctx context.Context, region, externalID string, roles []string) ([]cluster, error) {
	cfg, err := cloudauth.AWSConfig(ctx, region, externalID, roles...)
	if err != nil {
		return nil, err
	}
	client := eks.NewFromConfig(cfg)
	var clusters []cluster
	pages := eks.NewListClustersPaginator(client, &eks.ListClustersInput{})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, name := range page.Clusters {
			resp, err := client.DescribeCluster(ctx, &eks.DescribeClusterInput{Name: aws.String(name)})
			var gone *ekstypes.ResourceNotFoundException
			if errors.As(err, &gone) {
				continue // deleted since it was listed
			}
			if err != nil {
				return nil, err
			}
			c := resp.Cluster
			if c == nil || c.Endpoint == nil || c.CertificateAuthority == nil || c.CertificateAuthority.Data == nil {
				continue // still being created
			}
			id, err := arn.Parse(aws.ToString(c.Arn))
			if err != nil {
				return nil, fmt.Errorf("cluster %s: %w", name, err)
			}
			out := cluster{
				name:   fmt.Sprintf("aws/%s/%s/%s", id.AccountID, region, name),
				server: *c.Endpoint,
				login:  []string{"eks"},
				meta: cloudauth.Metadata{Provider: "eks", ID: id.String(), Account: id.AccountID,
					Location: region, Name: name, Tags: c.Tags},
			}
			if c.CreatedAt != nil {
				out.meta.CreatedAt = c.CreatedAt.UTC().Format(time.RFC3339)
			}
			if out.ca, err = decodeCA(out.name, *c.CertificateAuthority.Data); err != nil {
				return nil, err
			}
			for _, role := range roles {
				out.login = append(out.login, "--role-arn", role)
			}
			if externalID != "" {
				out.login = append(out.login, "--external-id", externalID)
			}
			clusters = append(clusters, out)
		}
	}
	return clusters, nil
}

func awsPartition(region string) string {
	switch {
	case strings.HasPrefix(region, "cn-"):
		return "aws-cn"
	case strings.HasPrefix(region, "us-gov-"):
		return "aws-us-gov"
	}
	return "aws"
}
