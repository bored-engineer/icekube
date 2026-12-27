package cloudauth

import (
	"cmp"
	"fmt"
	"os"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/cloud"
)

// The Azure clouds, which share neither identities nor APIs.
const (
	AzurePublic     = "public"
	AzureChina      = "china"
	AzureGovernment = "government"
)

var azureClouds = map[string]struct {
	endpoint  string // of the Resource Manager API
	config    cloud.Configuration
	tokenFile string // in the token directory, as each cloud has its own audience
}{
	AzurePublic:     {AzureEndpoint, cloud.AzurePublic, "azure"},
	AzureChina:      {"https://management.chinacloudapi.cn", cloud.AzureChina, "azure-china"},
	AzureGovernment: {"https://management.usgovcloudapi.net", cloud.AzureGovernment, "azure-government"},
}

// CheckAzureCloud reports whether name is that of an Azure cloud, or empty for the public one.
func CheckAzureCloud(name string) error {
	if _, ok := azureClouds[cmp.Or(name, AzurePublic)]; !ok {
		return fmt.Errorf("invalid Azure cloud %q: want public, china or government", name)
	}
	return nil
}

// AzureCloudEndpoint returns the address of the Resource Manager API of a cloud, where
// public is that of the public one.
func AzureCloudEndpoint(name, public string) string {
	if name == "" || name == AzurePublic {
		return public
	}
	return azureClouds[name].endpoint
}

// azureScope returns the scope of tokens for the Resource Manager API at endpoint.
func azureScope(endpoint string) string {
	for name, c := range azureClouds {
		if name != AzurePublic && c.endpoint == endpoint {
			return endpoint + "/.default"
		}
	}
	return AzureEndpoint + "/.default"
}

// ownAzureCloud returns the cloud of the identity of this process.
func ownAzureCloud() string {
	switch host := os.Getenv("AZURE_AUTHORITY_HOST"); {
	case strings.Contains(host, "chinacloudapi.cn"), strings.Contains(host, "microsoftonline.cn"):
		return AzureChina
	case strings.Contains(host, "microsoftonline.us"):
		return AzureGovernment
	}
	return AzurePublic
}
