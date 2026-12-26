package discover

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/config"
)

const (
	subscriptionsVersion = "2022-12-01"
	aksVersion           = "2024-09-01"
)

// azureCredential is replaced by tests.
var azureCredential = cloudauth.AzureCredential

func (f *finder) findAKS(ctx context.Context, s config.AKSSource) ([]cluster, error) {
	cred, err := azureCredential(s.TenantID)
	if err != nil {
		return nil, fmt.Errorf("find Azure credentials: %w", err)
	}
	pipeline := runtime.NewPipeline("icekube", "", runtime.PipelineOptions{
		PerRetry: []policy.Policy{runtime.NewBearerTokenPolicy(cred, []string{"https://management.azure.com/.default"}, nil)},
	}, &policy.ClientOptions{Transport: f.http, Retry: policy.RetryOptions{RetryDelay: f.retryWait}})

	subscriptions := s.Subscriptions
	if len(subscriptions) == 0 {
		all, err := listAzure[struct{ SubscriptionID, State string }](ctx, pipeline, f.azure+"/subscriptions?api-version="+subscriptionsVersion)
		if err != nil {
			return nil, fmt.Errorf("list subscriptions: %w", err)
		}
		for _, sub := range all {
			if sub.State == "Disabled" || sub.State == "Deleted" {
				f.logger.Warn("skipping inactive Azure subscription", "subscription", sub.SubscriptionID, "state", sub.State)
				continue
			}
			subscriptions = append(subscriptions, sub.SubscriptionID)
		}
	}
	return parallel(ctx, subscriptions, func(ctx context.Context, subscription string) ([]cluster, error) {
		clusters, err := f.subscriptionClusters(ctx, pipeline, subscription, s.TenantID)
		if err != nil {
			return nil, fmt.Errorf("subscription %s: %w", subscription, err)
		}
		return clusters, nil
	})
}

func (f *finder) subscriptionClusters(ctx context.Context, pipeline runtime.Pipeline, subscription, tenantID string) ([]cluster, error) {
	type managedCluster struct {
		ID, Name, Location string
		Tags               map[string]string
		SystemData         struct{ CreatedAt string }
		Properties         struct {
			ProvisioningState string
			AADProfile        *struct{ ServerAppID string }
		}
	}
	all, err := listAzure[managedCluster](ctx, pipeline, f.azure+"/subscriptions/"+url.PathEscape(subscription)+
		"/providers/Microsoft.ContainerService/managedClusters?api-version="+aksVersion)
	if err != nil {
		return nil, err
	}
	var clusters []cluster
	for _, mc := range all {
		// /subscriptions/ID/resourceGroups/GROUP/providers/Microsoft.ContainerService/managedClusters/NAME
		// Azure is not consistent about the case of IDs.
		parts := strings.Split(strings.ToLower(mc.ID), "/")
		if len(parts) != 9 {
			return nil, fmt.Errorf("unexpected cluster ID %q", mc.ID)
		}
		name := fmt.Sprintf("azure/%s/%s/%s", parts[2], parts[4], parts[8])
		if mc.Properties.ProvisioningState == "Creating" {
			continue
		}
		if mc.Properties.AADProfile == nil {
			f.logger.Warn("skipping AKS cluster without Microsoft Entra ID authentication", "context", name)
			continue
		}
		var creds struct{ Kubeconfigs []struct{ Value []byte } }
		if err := callAzure(ctx, pipeline, http.MethodPost, f.azure+mc.ID+"/listClusterUserCredential?format=exec&api-version="+aksVersion, &creds); err != nil {
			return nil, fmt.Errorf("get kubeconfig of %s: %w", name, err)
		}
		if len(creds.Kubeconfigs) == 0 {
			return nil, fmt.Errorf("get kubeconfig of %s: none returned", name)
		}
		// Only the address is of use: the credentials are for the kubelogin command.
		kubeconfig, err := clientcmd.Load(creds.Kubeconfigs[0].Value)
		if err != nil {
			return nil, fmt.Errorf("parse kubeconfig of %s: %w", name, err)
		}
		if len(kubeconfig.Clusters) != 1 {
			return nil, fmt.Errorf("kubeconfig of %s has %d clusters", name, len(kubeconfig.Clusters))
		}
		out := cluster{name: name, login: []string{"aks"}, meta: cloudauth.Metadata{Provider: "aks", ID: mc.ID, Account: parts[2],
			ResourceGroup: parts[4], Location: mc.Location, Name: mc.Name, CreatedAt: mc.SystemData.CreatedAt, Tags: mc.Tags}}
		for _, c := range kubeconfig.Clusters {
			out.server, out.ca = c.Server, c.CertificateAuthorityData
		}
		if tenantID != "" {
			out.login = append(out.login, "--tenant-id", tenantID)
		}
		if id := mc.Properties.AADProfile.ServerAppID; id != "" && id != cloudauth.AKSServerID {
			out.meta.ServerID = id
		}
		clusters = append(clusters, out)
	}
	return clusters, nil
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
	if !runtime.HasStatusCode(resp, http.StatusOK) {
		return runtime.NewResponseError(resp)
	}
	return runtime.UnmarshalAsJSON(resp, out)
}
