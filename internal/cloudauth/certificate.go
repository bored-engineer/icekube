package cloudauth

import (
	"bytes"
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/rest"
)

const (
	// certificateWindow is how long before they expire client certificates are replaced.
	certificateWindow = time.Hour

	// certificateInterval is the least time between two requests for the certificate of a
	// cluster, whose streams would otherwise all repeat a failing one.
	certificateInterval = time.Minute
)

// keyPair is a client certificate.
type keyPair struct {
	tls.Certificate
	certPEM, keyPEM []byte
}

// certificates keeps the client certificate for a cluster, in memory only.
type certificates struct {
	fetch    func(context.Context) (*keyPair, error)
	interval time.Duration

	mu      sync.Mutex
	current *keyPair
	err     error     // of the last request
	asked   time.Time // when that was
	changed bool      // whether connections may still use the certificate before current
}

// get returns the certificate, after requesting one if there is none yet or it is about
// to expire.
func (c *certificates) get() (*keyPair, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.current == nil || time.Until(c.current.Leaf.NotAfter) < certificateWindow {
		c.refresh()
	}
	if c.current == nil {
		return nil, c.err
	}
	return c.current, nil
}

// rejected requests the certificate again if the cluster rejected a request that was sent
// at the given time. It reports whether to replace the connections, as they keep the
// certificate that they were opened with.
func (c *certificates) rejected(sent time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.asked.After(sent) {
		c.refresh()
	}
	changed := c.changed
	c.changed = false
	return changed
}

func (c *certificates) refresh() {
	if !c.asked.IsZero() && time.Since(c.asked) < c.interval {
		return
	}
	// Not the context of a single request, as others wait for the result.
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	next, err := c.fetch(ctx)
	c.asked, c.err = time.Now(), err
	if err == nil {
		c.changed = c.changed || c.current != nil && !bytes.Equal(c.current.certPEM, next.certPEM)
		c.current = next
	}
}

// certificateTransport authenticates with a client certificate. Connections keep the one
// that they were opened with, so a new certificate needs a new transport. Requests that
// still use the old one can finish.
type certificateTransport struct {
	certs   *certificates
	create  func() *http.Transport
	current atomic.Pointer[http.Transport]
}

// WrappedRoundTripper lets client-go find the transport.
func (t *certificateTransport) WrappedRoundTripper() http.RoundTripper { return t.current.Load() }

func (t *certificateTransport) CloseIdleConnections() { t.current.Load().CloseIdleConnections() }

func (t *certificateTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	sent := time.Now()
	resp, err := t.current.Load().RoundTrip(req)
	if err == nil && resp.StatusCode == http.StatusUnauthorized && t.certs.rejected(sent) {
		t.current.Swap(t.create()).CloseIdleConnections()
	}
	return resp, err
}

// useCertificates makes a client authenticate with a certificate that can change. client-go
// only supports that for files and for exec plugins, which would be a process per cluster.
func useCertificates(rc *rest.Config, fetch func(context.Context) (*keyPair, error)) error {
	tlsConfig, err := rest.TLSConfigFor(rc)
	if err != nil {
		return err
	}
	if tlsConfig == nil {
		tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	certs := &certificates{fetch: fetch, interval: certificateInterval}
	tlsConfig.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		pair, err := certs.get()
		if err != nil {
			return nil, err
		}
		return &pair.Certificate, nil
	}
	if !strings.Contains(rc.Host, "://") {
		rc.Host = "https://" + rc.Host // no longer implied by the options removed below
	}
	proxy := rc.Proxy
	if proxy == nil {
		proxy = http.ProxyFromEnvironment
	}
	disableCompression := rc.DisableCompression
	t := &certificateTransport{certs: certs, create: func() *http.Transport {
		return utilnet.SetTransportDefaults(&http.Transport{
			Proxy:               proxy,
			DialContext:         (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			TLSClientConfig:     tlsConfig.Clone(),
			TLSHandshakeTimeout: requestTimeout + 10*time.Second, // includes getting the certificate
			MaxIdleConnsPerHost: 25,
			IdleConnTimeout:     90 * time.Second, // also ends connections of replaced transports
			DisableCompression:  disableCompression,
		})
	}}
	t.current.Store(t.create())
	rc.Transport = t
	rc.TLSClientConfig, rc.Proxy = rest.TLSClientConfig{}, nil
	return nil
}
