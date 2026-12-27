package cloudauth

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

const (
	// AzureEndpoint is the address of the Azure Resource Manager API.
	AzureEndpoint = "https://management.azure.com"
	// AKSVersion is the version of the API for AKS clusters.
	AKSVersion = "2024-09-01"
)

// Azure calls the Azure Resource Manager API.
type Azure struct {
	endpoint string
	pipeline runtime.Pipeline
}

// NewAzure returns a client that retries temporary errors, at first after retryWait.
func NewAzure(cred azcore.TokenCredential, endpoint string, client *http.Client, retryWait time.Duration) Azure {
	return Azure{endpoint: endpoint, pipeline: runtime.NewPipeline("icekube", "", runtime.PipelineOptions{
		PerRetry: []policy.Policy{runtime.NewBearerTokenPolicy(cred, []string{azureScope(endpoint)}, nil)},
	}, &policy.ClientOptions{Transport: client, Retry: policy.RetryOptions{MaxRetries: 4, RetryDelay: retryWait}})}
}

// Call sends a request to a path or, for further pages, the URL that the API returned.
func (a Azure) Call(ctx context.Context, method, target string, out any) error {
	if strings.HasPrefix(target, "/") {
		target = a.endpoint + target
	}
	req, err := runtime.NewRequest(ctx, method, target)
	if err != nil {
		return err
	}
	resp, err := a.pipeline.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if !runtime.HasStatusCode(resp, http.StatusOK) {
		return runtime.NewResponseError(resp)
	}
	return runtime.UnmarshalAsJSON(resp, out)
}

// AKSKubeconfig returns what "az aks get-credentials" does. If the cluster uses Microsoft
// Entra ID, its user is only a reference to the kubelogin command.
func (a Azure) AKSKubeconfig(ctx context.Context, id string) (*clientcmdapi.Config, error) {
	var creds struct{ Kubeconfigs []struct{ Value []byte } }
	if err := a.Call(ctx, http.MethodPost, id+"/listClusterUserCredential?format=exec&api-version="+AKSVersion, &creds); err != nil {
		return nil, fmt.Errorf("get kubeconfig: %w", err)
	}
	if len(creds.Kubeconfigs) == 0 {
		return nil, errors.New("get kubeconfig: none returned")
	}
	kubeconfig, err := clientcmd.Load(creds.Kubeconfigs[0].Value)
	if err != nil {
		return nil, fmt.Errorf("parse kubeconfig: %w", err)
	}
	if len(kubeconfig.Clusters) != 1 {
		return nil, fmt.Errorf("kubeconfig has %d clusters", len(kubeconfig.Clusters))
	}
	return kubeconfig, nil
}

// azureEndpoint is replaced by tests.
var azureEndpoint = AzureEndpoint

// aksCertificate returns the client certificate of the local account of an AKS cluster.
func aksCertificate(ctx context.Context, cloudName, tenantID, clientID, id string) (*keyPair, error) {
	cred, err := AzureCredential(cloudName, tenantID, clientID)
	if err != nil {
		return nil, fmt.Errorf("find Azure credentials: %w", err)
	}
	kubeconfig, err := NewAzure(cred, AzureCloudEndpoint(cloudName, azureEndpoint), &http.Client{Timeout: requestTimeout}, time.Second).AKSKubeconfig(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("get local account of %s: %w", id, err)
	}
	for _, user := range kubeconfig.AuthInfos {
		if user == nil || len(user.ClientCertificateData) == 0 {
			continue
		}
		cert, err := tls.X509KeyPair(user.ClientCertificateData, user.ClientKeyData)
		if err != nil {
			return nil, fmt.Errorf("parse local account of %s: %w", id, err)
		}
		return &keyPair{Certificate: cert, certPEM: user.ClientCertificateData, keyPEM: user.ClientKeyData}, nil
	}
	return nil, fmt.Errorf("%s has no local account; it may use Microsoft Entra ID by now", id)
}
