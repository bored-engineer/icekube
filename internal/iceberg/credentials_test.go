package icebergstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	iceio "github.com/apache/iceberg-go/io"
)

func TestStorageTokensAreReused(t *testing.T) {
	var sts, metadata atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/computeMetadata"):
			w.Header().Set("Metadata-Flavor", "Google")
			if strings.HasSuffix(r.URL.Path, "/token") {
				metadata.Add(1)
				_, _ = io.WriteString(w, `{"access_token":"a","expires_in":3600,"token_type":"Bearer"}`)
				return
			}
			_, _ = io.WriteString(w, "project")
		case r.Method == http.MethodPost && r.URL.Path == "/":
			sts.Add(1)
			_, _ = io.WriteString(w, `<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>
<AccessKeyId>A</AccessKeyId><SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken>
<Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`)
		default:
			_, _ = io.WriteString(w, "data")
		}
	}))
	defer srv.Close()
	token := filepath.Join(t.TempDir(), "aws")
	if err := os.WriteFile(token, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"AWS_ACCESS_KEY_ID": "", "AWS_PROFILE": "", "AWS_CONFIG_FILE": os.DevNull, "AWS_SHARED_CREDENTIALS_FILE": os.DevNull,
		"AWS_REGION": "us-east-1", "AWS_ROLE_ARN": "arn:aws:iam::111111111111:role/r", "AWS_WEB_IDENTITY_TOKEN_FILE": token,
		"AWS_ENDPOINT_URL_STS": srv.URL, "GOOGLE_APPLICATION_CREDENTIALS": "", "HOME": t.TempDir(), "CLOUDSDK_CONFIG": t.TempDir(),
		"GCE_METADATA_HOST": strings.TrimPrefix(srv.URL, "http://"),
	} {
		t.Setenv(name, value)
	}

	for location, props := range map[string]map[string]string{
		"s3://bucket/key": {"s3.endpoint": srv.URL, "s3.force-virtual-addressing": "false"},
		"gs://bucket/key": {"gcs.endpoint": srv.URL + "/storage/v1/"},
	} {
		open := func(ctx context.Context) error {
			client, err := iceio.LoadFS(ctx, props, location)
			if err != nil {
				return err
			}
			f, err := client.Open(context.Background(), location)
			if err != nil {
				return err
			}
			return f.Close()
		}
		canceled, cancel := context.WithCancel(context.Background())
		if err := open(canceled); err != nil {
			t.Fatalf("%s: %v", location, err)
		}
		cancel()
		// Reads follow the context of whoever asked for the client...
		if err := open(canceled); !errors.Is(err, context.Canceled) && (err == nil || !strings.Contains(err.Error(), "canceled")) {
			t.Errorf("%s: canceled context: %v", location, err)
		}
		// ...while the credentials survive the context that created them.
		for range 3 {
			if err := open(context.Background()); err != nil {
				t.Fatalf("%s: %v", location, err)
			}
		}
	}
	if sts.Load() != 1 || metadata.Load() != 1 {
		t.Errorf("STS calls = %d, metadata token calls = %d, want 1 each", sts.Load(), metadata.Load())
	}
}

// Neither a new client for each commit nor new credentials from the catalog may cost a connection.
func TestS3ConnectionsAreReused(t *testing.T) {
	srv, connections := newCountingServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "data")
	})
	srv.Start()
	for i := range 6 {
		props := map[string]string{
			"s3.endpoint": srv.URL, "s3.region": "us-east-1", "s3.force-virtual-addressing": "false",
			"s3.access-key-id": fmt.Sprint("key", i/2), "s3.secret-access-key": "secret",
		}
		client, err := iceio.LoadFS(t.Context(), props, "s3://bucket/key")
		if err != nil {
			t.Fatal(err)
		}
		f, err := client.Open(t.Context(), "s3://bucket/key")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadAll(f); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if n := connections.Load(); n != 1 {
		t.Errorf("%d connections, want 1", n)
	}
}

func TestSharedCredentials(t *testing.T) {
	var s shared[int]
	created := 0
	create := func() (int, error) { created++; return created, nil }
	for _, key := range []string{"a", "a", "b", "a", "b"} {
		if _, err := s.get(key, create); err != nil {
			t.Fatal(err)
		}
	}
	if created != 2 {
		t.Errorf("created %d values for two keys", created)
	}
	s.entries["a"] = entry[int]{1, time.Now().Add(-credentialLifetime)}
	if value, _ := s.get("a", create); value != 3 {
		t.Errorf("expired value was not created again: %d", value)
	}
	if _, err := s.get("c", func() (int, error) { return 0, errors.New("no") }); err == nil || len(s.entries) != 2 {
		t.Errorf("failure was kept: err=%v entries=%d", err, len(s.entries))
	}
}
