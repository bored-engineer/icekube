package cloudauth

import (
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
)

func TestAzureClouds(t *testing.T) {
	for name, scope := range map[string]string{
		"":           "https://management.azure.com/.default",
		"china":      "https://management.chinacloudapi.cn/.default",
		"government": "https://management.usgovcloudapi.net/.default",
	} {
		if got := azureScope(AzureCloudEndpoint(name, AzureEndpoint)); got != scope {
			t.Errorf("%q: scope %q, want %q", name, got, scope)
		}
	}
	if _, err := New([]string{"aks", "--cloud", "mars"}, nil); err == nil {
		t.Error("an unknown cloud was accepted")
	}
}

func TestAzureCredentialAcrossCloudsAndTenants(t *testing.T) {
	for _, c := range []struct {
		name, authority, secret, cloud, tenant, client, want string
	}{
		{name: "application of another cloud", cloud: "china", tenant: "t", client: "app"},
		{name: "own identity in another cloud", cloud: "china", tenant: "t", want: "needs a clientID"},
		{name: "own identity in its cloud", authority: "https://login.chinacloudapi.cn/", cloud: "china", tenant: "t"},
		{name: "secret of another tenant", secret: "s", tenant: "other", want: "cannot sign in to tenant"},
		{name: "secret of the tenant", secret: "s", tenant: "home"},
	} {
		azureCreds = cache[azcore.TokenCredential]{}
		t.Setenv("AZURE_AUTHORITY_HOST", c.authority)
		t.Setenv("AZURE_CLIENT_SECRET", c.secret)
		t.Setenv("AZURE_CLIENT_ID", "own")
		t.Setenv("AZURE_TENANT_ID", "home")
		_, err := AzureCredential(c.cloud, c.tenant, c.client)
		if (c.want == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err=%v, want %q", c.name, err, c.want)
		}
	}
	azureCreds = cache[azcore.TokenCredential]{}
}
