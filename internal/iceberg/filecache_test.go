package icebergstore

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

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
		// Reads still follow the context of whoever asked for the client...
		if err := open(canceled); !errors.Is(err, context.Canceled) && (err == nil || !strings.Contains(err.Error(), "canceled")) {
			t.Errorf("%s: canceled context: %v", location, err)
		}
		// ...while the client itself survives the context that created it.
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

// The bucket holds the credentials, so sharing it is what reuses them.
func TestStorageClientsAreShared(t *testing.T) {
	bucket := func(location string, props map[string]string) uintptr {
		client, err := iceio.LoadFS(context.Background(), props, location)
		if err != nil {
			t.Fatal(err)
		}
		return reflect.ValueOf(client).Elem().FieldByName("Bucket").Pointer()
	}
	const azure = "abfss://lake@account.dfs.core.windows.net/key"
	if bucket(azure, nil) != bucket(azure+"2", nil) {
		t.Error("clients of one container do not share a bucket")
	}
	if bucket(azure, nil) == bucket("abfss://other@account.dfs.core.windows.net/key", nil) {
		t.Error("containers share a bucket")
	}
	if bucket(azure, nil) == bucket(azure, map[string]string{"adls.client-id": "other"}) {
		t.Error("different properties share a bucket")
	}
}
