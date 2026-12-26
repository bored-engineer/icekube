package discover

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/config"
	"github.com/bored-engineer/icekube/internal/filter"
)

const (
	subscriptionsVersion = "2022-12-01"
	aksVersion           = "2024-09-01"
)

// azureCredential is replaced by tests.
var azureCredential = cloudauth.AzureCredential

func (f *finder) findAKS(ctx context.Context, s config.AKSSource) (out result) {
	cred, err := azureCredential(s.TenantID, s.ClientID)
	if err != nil {
		out.fail(scope{provider: "aks"}, fmt.Errorf("find Azure credentials: %w", err))
		return out
	}
	pipeline := runtime.NewPipeline("icekube", "", runtime.PipelineOptions{
		PerRetry: []policy.Policy{runtime.NewBearerTokenPolicy(cred, []string{"https://management.azure.com/.default"}, nil)},
	}, &policy.ClientOptions{Transport: f.http, Retry: policy.RetryOptions{MaxRetries: 4, RetryDelay: f.retryWait}})

	if len(s.Clusters) > 0 {
		return parallel(ctx, f.limits, f.limits.requests, s.Clusters, func(ctx context.Context, id string) result {
			return f.listedAKS(ctx, pipeline, id, s)
		})
	}
	subscriptions := s.Subscriptions
	if len(subscriptions) == 0 {
		listCtx, cancel := f.limits.context(ctx)
		defer cancel()
		all, err := listAzure[azureSubscription](listCtx, pipeline, f.azure+"/subscriptions?api-version="+subscriptionsVersion)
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
		return f.subscriptionClusters(ctx, pipeline, subscription, s)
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
		AADProfile        *struct{ ServerAppID string }
	}
}

func (f *finder) subscriptionClusters(ctx context.Context, pipeline runtime.Pipeline, subscription string, s config.AKSSource) (out result) {
	where := scope{provider: "aks", account: subscription}
	all, err := listAzure[aksCluster](ctx, pipeline, f.azure+"/subscriptions/"+url.PathEscape(subscription)+
		"/providers/Microsoft.ContainerService/managedClusters?api-version="+aksVersion)
	if err != nil {
		out.fail(where, err)
		return out
	}
	out.searched = append(out.searched, where)
	for _, mc := range all {
		f.addAKSCluster(ctx, pipeline, mc, s, &out)
	}
	return out
}

// listedAKS reads a cluster given by its resource ID.
func (f *finder) listedAKS(ctx context.Context, pipeline runtime.Pipeline, id string, s config.AKSSource) (out result) {
	where := aksScope(id)
	var mc aksCluster
	err := callAzure(ctx, pipeline, http.MethodGet, f.azure+id+"?api-version="+aksVersion, &mc)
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
	f.addAKSCluster(ctx, pipeline, mc, s, &out)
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

func (f *finder) addAKSCluster(ctx context.Context, pipeline runtime.Pipeline, mc aksCluster, s config.AKSSource, out *result) {
	if mc.Properties.ProvisioningState == "Creating" {
		return
	}
	if mc.Properties.AADProfile == nil {
		f.logger.Warn("skipping AKS cluster without Microsoft Entra ID authentication", "id", mc.ID)
		return
	}
	entry, err := f.newAKSCluster(ctx, pipeline, mc, s)
	if err != nil {
		failed := aksScope(mc.ID)
		failed.location = mc.Location // smaller than any scope that was searched
		out.fail(failed, err)
		return
	}
	out.clusters = append(out.clusters, entry)
}

func (f *finder) newAKSCluster(ctx context.Context, pipeline runtime.Pipeline, mc aksCluster, s config.AKSSource) (cluster, error) {
	// Azure is not consistent about the case of IDs.
	parts := strings.Split(strings.ToLower(mc.ID), "/")
	if len(parts) != 9 {
		return cluster{}, fmt.Errorf("unexpected cluster ID %q", mc.ID)
	}
	out := cluster{
		name:  fmt.Sprintf("azure/%s/%s/%s", parts[2], parts[4], parts[8]),
		login: []string{"aks"},
		meta: cloudauth.Metadata{Provider: "aks", ID: mc.ID, Account: parts[2], ResourceGroup: parts[4],
			Location: mc.Location, Name: mc.Name, CreatedAt: mc.SystemData.CreatedAt, Tags: mc.Tags},
	}
	var creds struct{ Kubeconfigs []struct{ Value []byte } }
	if err := callAzure(ctx, pipeline, http.MethodPost, f.azure+mc.ID+"/listClusterUserCredential?format=exec&api-version="+aksVersion, &creds); err != nil {
		return out, fmt.Errorf("get kubeconfig: %w", err)
	}
	if len(creds.Kubeconfigs) == 0 {
		return out, errors.New("get kubeconfig: none returned")
	}
	// Only the address is of use: the credentials are for the kubelogin command.
	kubeconfig, err := clientcmd.Load(creds.Kubeconfigs[0].Value)
	if err != nil {
		return out, fmt.Errorf("parse kubeconfig: %w", err)
	}
	if len(kubeconfig.Clusters) != 1 {
		return out, fmt.Errorf("kubeconfig has %d clusters", len(kubeconfig.Clusters))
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
	if id := mc.Properties.AADProfile.ServerAppID; id != "" && id != cloudauth.AKSServerID {
		out.meta.ServerID = id
	}
	return out, nil
}

func listAzure[T any](ctx context.Context, pipeline runtime.Pipeline, target string) ([]T, error) {
	var all []T
	for target != "" {
		var page struct {
			Value    []T
			NextLink string
		}
		if err := callAzure(ctx, pipeline, http.MethodGet, target, &page); err != nil {
			return nil, err
		}
		all = append(all, page.Value...)
		target = page.NextLink
	}
	return all, nil
}

func callAzure(ctx context.Context, pipeline runtime.Pipeline, method, target string, out any) error {
	req, err := runtime.NewRequest(ctx, method, target)
	if err != nil {
		return err
	}
	resp, err := pipeline.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if !runtime.HasStatusCode(resp, http.StatusOK) {
		return runtime.NewResponseError(resp)
	}
	return runtime.UnmarshalAsJSON(resp, out)
}
