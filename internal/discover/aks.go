package discover

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/config"
	"github.com/bored-engineer/icekube/internal/filter"
)

const subscriptionsVersion = "2022-12-01"

// azureCredential is replaced by tests.
var azureCredential = cloudauth.AzureCredential

func (f *finder) findAKS(ctx context.Context, s config.AKSSource) (out result) {
	cred, err := azureCredential(s.Cloud, s.TenantID, s.ClientID)
	if err != nil {
		out.fail(scope{provider: "aks"}, fmt.Errorf("find Azure credentials: %w", err))
		return out
	}
	azure := cloudauth.NewAzure(cred, cloudauth.AzureCloudEndpoint(s.Cloud, f.azure), f.http, f.retryWait)

	if len(s.Clusters) > 0 {
		return parallel(ctx, f.limits, f.limits.requests, s.Clusters, func(ctx context.Context, id string) result {
			return f.listedAKS(ctx, azure, id, s)
		})
	}
	subscriptions := s.Subscriptions
	if len(subscriptions) == 0 {
		listCtx, cancel := f.limits.context(ctx)
		defer cancel()
		all, err := listAzure[azureSubscription](listCtx, azure, "/subscriptions?api-version="+subscriptionsVersion)
		if err != nil {
			out.fail(scope{provider: "aks"}, fmt.Errorf("list subscriptions: %w", err))
			return out
		}
		var accounts []filter.Account
		for _, sub := range all {
			if sub.State == "Disabled" || sub.State == "Deleted" {
				f.logger.Warn("skipping inactive Azure subscription", "subscription", sub.SubscriptionID, "state", sub.State)
				continue
			}
			accounts = append(accounts, filter.Account{Provider: "aks", ID: sub.SubscriptionID, Name: sub.DisplayName, Tags: sub.Tags})
		}
		subscriptions, out = selectAccounts(ctx, f.limits, accounts, s.AccountFilter, nil)
	}
	out.add(parallel(ctx, f.limits, f.limits.requests, subscriptions, func(ctx context.Context, subscription string) result {
		return f.subscriptionClusters(ctx, azure, subscription, s)
	}))
	return out
}

type azureSubscription struct {
	SubscriptionID, State, DisplayName string
	Tags                               map[string]string
}

type aksCluster struct {
	ID, Name, Location string
	Tags               map[string]string
	SystemData         struct{ CreatedAt string }
	Properties         struct {
		ProvisioningState string
		// AADProfile is nil without Microsoft Entra ID authentication.
		AADProfile           *struct{ ServerAppID string }
		DisableLocalAccounts bool
	}
}

func (f *finder) subscriptionClusters(ctx context.Context, azure cloudauth.Azure, subscription string, s config.AKSSource) (out result) {
	where := scope{provider: "aks", account: subscription}
	all, err := listAzure[aksCluster](ctx, azure, "/subscriptions/"+url.PathEscape(subscription)+
		"/providers/Microsoft.ContainerService/managedClusters?api-version="+cloudauth.AKSVersion)
	if err != nil {
		out.fail(where, err)
		return out
	}
	out.searched = append(out.searched, where)
	for _, mc := range all {
		f.addAKSCluster(ctx, azure, mc, s, &out)
	}
	return out
}

// listedAKS reads a cluster given by its resource ID.
func (f *finder) listedAKS(ctx context.Context, azure cloudauth.Azure, id string, s config.AKSSource) (out result) {
	where := aksScope(id)
	var mc aksCluster
	err := azure.Call(ctx, http.MethodGet, id+"?api-version="+cloudauth.AKSVersion, &mc)
	var failed *azcore.ResponseError
	if errors.As(err, &failed) && failed.StatusCode == http.StatusNotFound {
		f.logger.Warn("listed cluster does not exist", "id", id)
		out.searched = append(out.searched, where)
		return out
	}
	if err != nil {
		out.fail(where, fmt.Errorf("get cluster: %w", err))
		return out
	}
	out.searched = append(out.searched, where)
	f.addAKSCluster(ctx, azure, mc, s, &out)
	return out
}

// aksScope returns the scope of a cluster from its ID, which looks like
// /subscriptions/ID/resourceGroups/GROUP/providers/Microsoft.ContainerService/managedClusters/NAME
func aksScope(id string) scope {
	parts := strings.Split(id, "/")
	if len(parts) != 9 {
		return scope{provider: "aks"}
	}
	return scope{provider: "aks", account: parts[2], group: parts[4], name: parts[8]}
}

func (f *finder) addAKSCluster(ctx context.Context, azure cloudauth.Azure, mc aksCluster, s config.AKSSource, out *result) {
	if mc.Properties.AADProfile == nil {
		if mc.Properties.DisableLocalAccounts {
			f.logger.Warn("skipping AKS cluster that has neither Microsoft Entra ID authentication nor local accounts", "id", mc.ID)
			return
		}
		if !s.LocalAccounts {
			f.logger.Warn("skipping AKS cluster without Microsoft Entra ID authentication; localAccounts would include it", "id", mc.ID)
			return
		}
	}
	entry, err := f.newAKSCluster(ctx, azure, mc, s)
	var refused *azcore.ResponseError
	if errors.As(err, &refused) && refused.StatusCode == http.StatusNotFound {
		return // deleted since it was listed
	}
	if err != nil {
		failed := aksScope(mc.ID)
		failed.location = mc.Location // smaller than any scope that was searched
		out.fail(failed, err)
		return
	}
	out.clusters = append(out.clusters, entry)
}

func (f *finder) newAKSCluster(ctx context.Context, azure cloudauth.Azure, mc aksCluster, s config.AKSSource) (cluster, error) {
	// Azure is not consistent about the case of IDs.
	parts := strings.Split(strings.ToLower(mc.ID), "/")
	if len(parts) != 9 {
		return cluster{}, fmt.Errorf("unexpected cluster ID %q", mc.ID)
	}
	prefix := "azure"
	if s.Cloud != "" && s.Cloud != "public" {
		prefix = "azure-" + s.Cloud
	}
	out := cluster{
		name:  fmt.Sprintf("%s/%s/%s/%s", prefix, parts[2], parts[4], parts[8]),
		login: []string{"aks"},
		meta: cloudauth.Metadata{Provider: "aks", ID: mc.ID, Account: parts[2], ResourceGroup: parts[4],
			Location: mc.Location, Name: mc.Name, CreatedAt: mc.SystemData.CreatedAt, Tags: mc.Tags},
	}
	// "Failed" can be about the last change to a cluster that otherwise works.
	switch strings.ToLower(mc.Properties.ProvisioningState) {
	case "creating":
		out.state = starting
		return out, nil
	case "deleting":
		out.state = ending
		return out, nil
	}
	// Only the address is of use here. The user is a reference to the kubelogin command or,
	// for a local account, a certificate that must not end up in the ConfigMap.
	kubeconfig, err := azure.AKSKubeconfig(ctx, mc.ID)
	if err != nil {
		return out, err
	}
	for _, c := range kubeconfig.Clusters {
		out.server, out.ca = c.Server, c.CertificateAuthorityData
	}
	if s.TenantID != "" {
		out.login = append(out.login, "--tenant-id", s.TenantID)
	}
	if s.ClientID != "" {
		out.login = append(out.login, "--client-id", s.ClientID)
	}
	if s.Cloud != "" && s.Cloud != cloudauth.AzurePublic {
		out.login = append(out.login, "--cloud", s.Cloud)
	}
	if mc.Properties.AADProfile == nil {
		out.login = append(out.login, "--local-account")
	} else if id := mc.Properties.AADProfile.ServerAppID; id != "" && id != cloudauth.AKSServerID {
		out.meta.ServerID = id
	}
	return out, nil
}

func listAzure[T any](ctx context.Context, azure cloudauth.Azure, target string) ([]T, error) {
	var all []T
	for target != "" {
		var page struct {
			Value    []T
			NextLink string
		}
		if err := azure.Call(ctx, http.MethodGet, target, &page); err != nil {
			return nil, err
		}
		all = append(all, page.Value...)
		target = page.NextLink
	}
	return all, nil
}
