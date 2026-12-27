package icebergstore

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	iceio "github.com/apache/iceberg-go/io"
)

type recordedReq struct {
	method        string
	path          string
	query         string
	contentLength int64
	body          []byte
}

func newFakeS3Server(t *testing.T) (*httptest.Server, *sync.Mutex, *[]recordedReq) {
	t.Helper()
	var mu sync.Mutex
	var reqs []recordedReq
	objects := make(map[string][]byte)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		reqs = append(reqs, recordedReq{
			method:        r.Method,
			path:          r.URL.Path,
			query:         r.URL.RawQuery,
			contentLength: r.ContentLength,
			body:          body,
		})
		switch r.Method {
		case http.MethodPut:
			objects[r.URL.Path] = body
			mu.Unlock()
			w.Header().Set("ETag", `"deadbeef"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			data, ok := objects[r.URL.Path]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodDelete:
			delete(objects, r.URL.Path)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case http.MethodPost:
			// Handle S3 DeleteObjects (?delete=)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult><Deleted><Key>data/a.parquet</Key></Deleted><Deleted><Key>data/b.parquet</Key></Deleted></DeleteResult>`))
		case http.MethodHead:
			data, ok := objects[r.URL.Path]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", "0")
			_ = data
			w.WriteHeader(http.StatusOK)
		default:
			mu.Unlock()
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &mu, &reqs
}

func TestDirectS3IO(t *testing.T) {
	srv, mu, reqs := newFakeS3Server(t)

	props := map[string]string{
		iceio.S3Region:          "us-east-1",
		iceio.S3AccessKeyID:     "test",
		iceio.S3SecretAccessKey: "test",
		iceio.S3EndpointURL:     srv.URL,
	}
	ctx := context.Background()
	rawFS, err := iceio.LoadFS(ctx, props, "s3://test-bucket/warehouse/data/a.parquet")
	if err != nil {
		t.Fatalf("LoadFS: %v", err)
	}
	dio, ok := rawFS.(*directS3IO)
	if !ok {
		t.Fatalf("expected *directS3IO, got %T", rawFS)
	}

	t.Run("WriteFile uses single PutObject with exact ContentLength", func(t *testing.T) {
		mu.Lock()
		*reqs = nil
		mu.Unlock()

		want := []byte(`{"format-version":2}`)
		if err := dio.WriteFile(ctx, "s3://test-bucket/meta/v1.json", want); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		mu.Lock()
		gotReqs := append([]recordedReq(nil), (*reqs)...)
		mu.Unlock()

		if len(gotReqs) != 1 {
			t.Fatalf("expected 1 HTTP request, got %d: %+v", len(gotReqs), gotReqs)
		}
		if gotReqs[0].method != http.MethodPut || gotReqs[0].path != "/test-bucket/meta/v1.json" {
			t.Fatalf("unexpected request: %s %s", gotReqs[0].method, gotReqs[0].path)
		}
		if gotReqs[0].contentLength != int64(len(want)) {
			t.Fatalf("Content-Length = %d, want %d", gotReqs[0].contentLength, len(want))
		}
		if !bytes.Equal(gotReqs[0].body, want) {
			t.Fatalf("body mismatch: got %q, want %q", gotReqs[0].body, want)
		}
	})

	t.Run("Create buffers small writes into single PutObject", func(t *testing.T) {
		mu.Lock()
		*reqs = nil
		mu.Unlock()

		w, err := dio.Create(ctx, "s3://test-bucket/data/part-0.parquet")
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		for range 50 {
			if _, err := w.Write([]byte("parquet-page-")); err != nil {
				t.Fatalf("Write: %v", err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}

		want := bytes.Repeat([]byte("parquet-page-"), 50)
		mu.Lock()
		gotReqs := append([]recordedReq(nil), (*reqs)...)
		mu.Unlock()

		if len(gotReqs) != 1 {
			t.Fatalf("expected 1 HTTP request, got %d", len(gotReqs))
		}
		if gotReqs[0].method != http.MethodPut || gotReqs[0].contentLength != int64(len(want)) {
			t.Fatalf("unexpected PUT: method=%s len=%d want=%d", gotReqs[0].method, gotReqs[0].contentLength, len(want))
		}
		if !bytes.Equal(gotReqs[0].body, want) {
			t.Fatalf("body mismatch")
		}
	})

	t.Run("Create spills to wrapped FileIO above maxPutSize", func(t *testing.T) {
		mu.Lock()
		*reqs = nil
		mu.Unlock()

		origMax := dio.maxPutSize
		dio.maxPutSize = 64
		defer func() { dio.maxPutSize = origMax }()

		want := bytes.Repeat([]byte("z"), 200)
		w, err := dio.Create(ctx, "s3://test-bucket/data/spilled.parquet")
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := w.ReadFrom(bytes.NewReader(want)); err != nil {
			t.Fatalf("ReadFrom: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		got, err := dio.ReadFile(ctx, "s3://test-bucket/data/spilled.parquet")
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("spilled content mismatch: got %d bytes, want %d", len(got), len(want))
		}
	})

	t.Run("Remove issues single DeleteObject without HeadObject", func(t *testing.T) {
		mu.Lock()
		*reqs = nil
		mu.Unlock()

		if err := dio.Remove(ctx, "s3://test-bucket/data/part-0.parquet"); err != nil {
			t.Fatalf("Remove: %v", err)
		}

		mu.Lock()
		gotReqs := append([]recordedReq(nil), (*reqs)...)
		mu.Unlock()

		if len(gotReqs) != 1 {
			t.Fatalf("expected 1 HTTP request (no HeadObject), got %d: %+v", len(gotReqs), gotReqs)
		}
		if gotReqs[0].method != http.MethodDelete || gotReqs[0].path != "/test-bucket/data/part-0.parquet" {
			t.Fatalf("unexpected request: %s %s", gotReqs[0].method, gotReqs[0].path)
		}
	})

	t.Run("DeleteFiles batches via single DeleteObjects POST", func(t *testing.T) {
		mu.Lock()
		*reqs = nil
		mu.Unlock()

		deleted, err := dio.DeleteFiles(ctx, []string{
			"s3://test-bucket/data/a.parquet",
			"s3://test-bucket/data/b.parquet",
		})
		if err != nil {
			t.Fatalf("DeleteFiles: %v", err)
		}
		if len(deleted) != 2 {
			t.Fatalf("expected 2 deleted paths, got %v", deleted)
		}

		mu.Lock()
		gotReqs := append([]recordedReq(nil), (*reqs)...)
		mu.Unlock()

		if len(gotReqs) != 1 || gotReqs[0].method != http.MethodPost {
			t.Fatalf("expected 1 POST DeleteObjects request, got %+v", gotReqs)
		}
	})
}
