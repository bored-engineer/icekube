package cloudauth

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"k8s.io/client-go/rest"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

func newKeyPair(t *testing.T, name string, lifetime time.Duration) *keyPair {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(lifetime)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	pair := &keyPair{certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		keyPEM: pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})}
	if pair.Certificate, err = tls.X509KeyPair(pair.certPEM, pair.keyPEM); err != nil {
		t.Fatal(err)
	}
	return pair
}

// apiServer only accepts clients whose certificate has the given name.
func apiServer(t *testing.T, accepted *atomic.Value) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.TLS.PeerCertificates) == 0 || r.TLS.PeerCertificates[0].Subject.CommonName != accepted.Load() || r.Header.Get("Authorization") != "" {
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	srv.TLS = &tls.Config{ClientAuth: tls.RequestClientCert}
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func status(t *testing.T, client *http.Client, url string) int {
	t.Helper()
	resp, err := client.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func restConfig(srv *httptest.Server) *rest.Config {
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	return &rest.Config{Host: srv.URL, TLSClientConfig: rest.TLSClientConfig{CAData: ca}}
}

// The certificate comes from Azure, in the process as well as for kubectl.
func TestAKSLocalAccount(t *testing.T) {
	azureCreds = cache[azcore.TokenCredential]{values: map[string]azcore.TokenCredential{"public\x00tenant\x00": &fakeAzure{}}}
	defer func() { azureCreds, azureEndpoint = cache[azcore.TokenCredential]{}, AzureEndpoint }()
	var accepted atomic.Value
	accepted.Store("one")
	pair := newKeyPair(t, "one", 24*time.Hour)
	user := fmt.Sprintf("{client-certificate-data: %s, client-key-data: %s, token: unused}",
		base64.StdEncoding.EncodeToString(pair.certPEM), base64.StdEncoding.EncodeToString(pair.keyPEM))
	var requests atomic.Int32
	azure := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodPost || r.URL.Path != "/subscriptions/s/x/listClusterUserCredential" || r.Header.Get("Authorization") != "Bearer azure" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		kc := "clusters: [{name: x, cluster: {server: 'https://x'}}]\nusers: [{name: u, user: " + user + "}]"
		fmt.Fprintf(w, `{"kubeconfigs":[{"value":%q}]}`, base64.StdEncoding.EncodeToString([]byte(kc)))
	}))
	defer azure.Close()
	azureEndpoint = azure.URL
	roots := x509.NewCertPool()
	roots.AddCert(azure.Certificate())
	defaultTransport := http.DefaultTransport
	http.DefaultTransport = &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}
	defer func() { http.DefaultTransport = defaultTransport }()

	args := []string{"aks", "--local-account", "--resource-id", "/subscriptions/s/x", "--tenant-id", "tenant"}
	srv := apiServer(t, &accepted)
	rc := restConfig(srv)
	rc.ExecProvider = &clientcmdapi.ExecConfig{Command: "icekube", Args: append([]string{"token"}, args...)}
	if err := Authenticate(rc); err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 0 {
		t.Error("certificate requested before it is needed")
	}
	// Streams and discovery each make their own client from a copy.
	for range 2 {
		client, err := rest.HTTPClientFor(rest.CopyConfig(rc))
		if err != nil {
			t.Fatal(err)
		}
		if code := status(t, client, srv.URL); code != http.StatusOK {
			t.Errorf("status %d", code)
		}
	}
	if n := requests.Load(); n != 1 {
		t.Errorf("%d requests for the certificate, want 1", n)
	}

	login, err := New(args, nil)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := WriteExecCredential(&out, login, ""); err != nil {
		t.Fatal(err)
	}
	var cred struct{ Status map[string]string }
	if err := json.Unmarshal(out.Bytes(), &cred); err != nil {
		t.Fatal(err)
	}
	if s := cred.Status; s["clientCertificateData"] != string(pair.certPEM) || s["clientKeyData"] != string(pair.keyPEM) || s["token"] != "" || s["expirationTimestamp"] == "" {
		t.Errorf("wrong credential: %s", out.String())
	}

	// The cluster was switched to Microsoft Entra ID.
	user = "{exec: {command: kubelogin, apiVersion: client.authentication.k8s.io/v1beta1}}"
	if err := WriteExecCredential(&out, login, ""); err == nil || !strings.Contains(err.Error(), "no local account") {
		t.Errorf("err = %v", err)
	}
}

func TestCertificateIsReplaced(t *testing.T) {
	var accepted atomic.Value
	accepted.Store("one")
	srv := apiServer(t, &accepted)
	var mu sync.Mutex
	next, fetched := newKeyPair(t, "one", 24*time.Hour), 0
	rc := restConfig(srv)
	if err := useCertificates(rc, func(context.Context) (*keyPair, error) {
		mu.Lock()
		defer mu.Unlock()
		fetched++
		return next, nil
	}); err != nil {
		t.Fatal(err)
	}
	certs := rc.Transport.(*certificateTransport).certs
	client, err := rest.HTTPClientFor(rc)
	if err != nil {
		t.Fatal(err)
	}
	expect := func(want, wantFetched int) {
		t.Helper()
		if code := status(t, client, srv.URL); code != want {
			t.Errorf("status %d, want %d", code, want)
		}
		if fetched != wantFetched {
			t.Errorf("certificate requested %d times, want %d", fetched, wantFetched)
		}
	}
	expect(http.StatusOK, 1)

	// Rotated: at most one request per interval, however many streams fail.
	accepted.Store("two")
	next = newKeyPair(t, "two", 24*time.Hour)
	expect(http.StatusUnauthorized, 1)
	certs.interval = 0
	expect(http.StatusUnauthorized, 2)
	certs.interval = time.Hour
	expect(http.StatusOK, 2)

	// Another connection already got the next certificate, so this one is still to be replaced.
	next = newKeyPair(t, "three", 24*time.Hour)
	certs.mu.Lock()
	certs.interval = 0
	certs.refresh()
	certs.interval = time.Hour
	certs.mu.Unlock()
	accepted.Store("three")
	expect(http.StatusUnauthorized, 3)
	expect(http.StatusOK, 3)
}

// Watches of other resources can go on while the connections are replaced.
func TestReplacingCertificateKeepsRequests(t *testing.T) {
	proceed := make(chan struct{})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/watch" {
			w.(http.Flusher).Flush()
			<-proceed
			fmt.Fprint(w, "event")
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, "reason")
	}))
	srv.TLS = &tls.Config{ClientAuth: tls.RequestClientCert}
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	rc := restConfig(srv)
	if err := useCertificates(rc, func(context.Context) (*keyPair, error) { return newKeyPair(t, "x", 24*time.Hour), nil }); err != nil {
		t.Fatal(err)
	}
	transport := rc.Transport.(*certificateTransport)
	transport.certs.interval = 0
	client, err := rest.HTTPClientFor(rc)
	if err != nil {
		t.Fatal(err)
	}
	watch, err := client.Get(srv.URL + "/watch")
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Body.Close()
	before := transport.current.Load()
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if transport.current.Load() == before {
		t.Error("connections were not replaced")
	}
	if body, err := io.ReadAll(resp.Body); err != nil || string(body) != "reason" {
		t.Errorf("rejected request: %q, %v", body, err)
	}
	close(proceed)
	if body, err := io.ReadAll(watch.Body); err != nil || string(body) != "event" {
		t.Errorf("watch: %q, %v", body, err)
	}
}

func TestCertificateExpiry(t *testing.T) {
	expiring, fresh := newKeyPair(t, "old", certificateWindow/2), newKeyPair(t, "new", 24*time.Hour)
	next, failure := expiring, error(nil)
	c := &certificates{fetch: func(context.Context) (*keyPair, error) { return next, failure }}
	if got, err := c.get(); err != nil || got != expiring {
		t.Fatalf("%v, %v", got, err)
	}
	failure = errors.New("unavailable")
	if got, err := c.get(); err != nil || got != expiring {
		t.Fatalf("a certificate that is still valid was not used: %v", err)
	}
	next, failure = fresh, nil
	if got, err := c.get(); err != nil || got != fresh {
		t.Fatalf("expiring certificate was not replaced: %v", err)
	}
	c = &certificates{fetch: func(context.Context) (*keyPair, error) { return nil, errors.New("denied") }, interval: time.Hour}
	for range 2 {
		if _, err := c.get(); err == nil || err.Error() != "denied" {
			t.Fatalf("err = %v", err)
		}
	}
}
