package icebergstore

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"

	iceio "github.com/apache/iceberg-go/io"
	"gocloud.dev/blob/azureblob"
)

// A rejected upload, such as for a missing role, must be an error of the write.
// gocloud.dev before v0.51.0 could instead crash the process when closing the file.
func TestAzureUploadFailureIsAnError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()

	key := base64.StdEncoding.EncodeToString([]byte("key"))
	fs, err := iceio.LoadFS(t.Context(), map[string]string{
		iceio.ADLSConnectionStringPrefix + "account": "AccountName=account;AccountKey=" + key + ";BlobEndpoint=" + server.URL + "/account",
	}, "abfss://container@account.dfs.core.windows.net/warehouse")
	if err != nil {
		t.Fatal(err)
	}
	file, err := fs.(iceio.WriteFileIO).Create(t.Context(), "abfss://container@account.dfs.core.windows.net/warehouse/metadata.json")
	if err != nil {
		t.Fatal(err)
	}
	// The upload can fail before or after the data is written.
	_, writeErr := file.Write([]byte("{}"))
	if closeErr := file.Close(); writeErr == nil && closeErr == nil {
		t.Fatal("expected an error")
	}
}

func TestAllowConfiguredAzureEndpoint(t *testing.T) {
	const endpoint = "blob.storage.example.test"
	t.Cleanup(func() { delete(azureblob.AllowedStorageDomains, endpoint) })

	allowAzureEndpoint(map[string]string{iceio.ADLSEndpoint: "Blob.Storage.Example.Test"})
	if !azureblob.AllowedStorageDomains[endpoint] {
		t.Fatalf("%s is not allowed: %v", endpoint, azureblob.AllowedStorageDomains)
	}
}
