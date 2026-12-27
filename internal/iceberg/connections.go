package icebergstore

import (
	"context"
	"crypto/tls"
	"net/http"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
)

const (
	// Many streams upload and commit at the same time. Connections beyond this are closed
	// after each request, and the defaults are as low as 2 for REST catalogs and 10 for Azure.
	maxIdleConnections = 256

	idleConnectionTimeout = 90 * time.Second
)

func init() {
	// catalog.Load has no option for the HTTP client.
	registrar := catalog.RegistrarFunc(func(ctx context.Context, name string, props iceberg.Properties) (catalog.Catalog, error) {
		return rest.NewCatalogFromProperties(ctx, name, props, rest.WithTransportFactory(catalogTransport))
	})
	for _, name := range []string{string(catalog.REST), "http", "https"} {
		catalog.Register(name, registrar) // replaces that of iceberg-go
	}
}

// catalogTransport is the default transport of iceberg-go except for the idle connections.
// The TLS settings come from the catalog properties.
func catalogTransport(config *tls.Config) (http.RoundTripper, func()) {
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		TLSClientConfig:     config,
		MaxIdleConnsPerHost: maxIdleConnections,
		IdleConnTimeout:     idleConnectionTimeout,
	}
	return transport, transport.CloseIdleConnections
}

// azureClientOptions returns the defaults of the Azure SDK except for the idle connections.
// The SDK does not export its transport. The client must be shared to reuse connections.
func azureClientOptions() azcore.ClientOptions {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns, transport.MaxIdleConnsPerHost = maxIdleConnections, maxIdleConnections
	transport.IdleConnTimeout = idleConnectionTimeout
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, Renegotiation: tls.RenegotiateFreelyAsClient}
	transport.HTTP2 = &http.HTTP2Config{SendPingTimeout: 10 * time.Second, PingTimeout: 5 * time.Second}
	return azcore.ClientOptions{Transport: &http.Client{Transport: transport}}
}
