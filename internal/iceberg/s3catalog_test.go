package icebergstore

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/schema"
)

type fakeS3Obj struct {
	data []byte
	etag string
}

// newCASS3Server returns an httptest S3 server that enforces real If-None-Match: *
// and If-Match: <etag> conditional write semantics plus ListObjectsV2.
func newCASS3Server(t *testing.T) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	objs := make(map[string]fakeS3Obj)

	etagOf := func(b []byte) string {
		sum := md5.Sum(b)
		return `"` + hex.EncodeToString(sum[:]) + `"`
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Path-style: /<bucket>/<key> or /<bucket>
		trimmed := strings.TrimPrefix(r.URL.Path, "/")
		_, key, _ := strings.Cut(trimmed, "/")

		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			existing, exists := objs[key]
			if inm := r.Header.Get("If-None-Match"); inm == "*" && exists {
				mu.Unlock()
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code><Message>already exists</Message></Error>`))
				return
			}
			if im := r.Header.Get("If-Match"); im != "" && (!exists || existing.etag != im) {
				mu.Unlock()
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code><Message>etag mismatch</Message></Error>`))
				return
			}
			et := etagOf(body)
			objs[key] = fakeS3Obj{data: body, etag: et}
			mu.Unlock()
			w.Header().Set("ETag", et)
			w.WriteHeader(http.StatusOK)

		case http.MethodGet:
			if r.URL.Query().Get("list-type") == "2" {
				prefix := r.URL.Query().Get("prefix")
				delim := r.URL.Query().Get("delimiter")
				mu.Lock()
				var contents []string
				prefixes := make(map[string]struct{})
				for k := range objs {
					if !strings.HasPrefix(k, prefix) {
						continue
					}
					rest := strings.TrimPrefix(k, prefix)
					if delim != "" {
						if idx := strings.Index(rest, delim); idx >= 0 {
							prefixes[prefix+rest[:idx+len(delim)]] = struct{}{}
							continue
						}
					}
					contents = append(contents, k)
				}
				mu.Unlock()
				sort.Strings(contents)
				var cpList []string
				for p := range prefixes {
					cpList = append(cpList, p)
				}
				sort.Strings(cpList)

				type xmlObj struct {
					Key  string `xml:"Key"`
					Size int    `xml:"Size"`
				}
				type xmlPrefix struct {
					Prefix string `xml:"Prefix"`
				}
				type listResp struct {
					XMLName        xml.Name    `xml:"ListBucketResult"`
					Name           string      `xml:"Name"`
					Prefix         string      `xml:"Prefix"`
					IsTruncated    bool        `xml:"IsTruncated"`
					Contents       []xmlObj    `xml:"Contents"`
					CommonPrefixes []xmlPrefix `xml:"CommonPrefixes"`
				}
				resp := listResp{Name: "test-bucket", Prefix: prefix}
				for _, k := range contents {
					resp.Contents = append(resp.Contents, xmlObj{Key: k})
				}
				for _, p := range cpList {
					resp.CommonPrefixes = append(resp.CommonPrefixes, xmlPrefix{Prefix: p})
				}
				w.Header().Set("Content-Type", "application/xml")
				_ = xml.NewEncoder(w).Encode(resp)
				return
			}

			mu.Lock()
			obj, ok := objs[key]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))
				return
			}
			w.Header().Set("ETag", obj.etag)
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				var start, end int
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil {
					if end >= len(obj.data) {
						end = len(obj.data) - 1
					}
					slice := obj.data[start : end+1]
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(obj.data)))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(obj.data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(obj.data)

		case http.MethodHead:
			mu.Lock()
			obj, ok := objs[key]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", obj.etag)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(obj.data)))
			w.WriteHeader(http.StatusOK)

		case http.MethodDelete:
			mu.Lock()
			delete(objs, key)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)

		case http.MethodPost:
			// DeleteObjects (?delete=)
			body, _ := io.ReadAll(r.Body)
			type delReq struct {
				Objects []struct {
					Key string `xml:"Key"`
				} `xml:"Object"`
			}
			var req delReq
			_ = xml.Unmarshal(body, &req)
			var resp strings.Builder
			resp.WriteString(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult>`)
			mu.Lock()
			for _, o := range req.Objects {
				delete(objs, o.Key)
				fmt.Fprintf(&resp, "<Deleted><Key>%s</Key></Deleted>", o.Key)
			}
			mu.Unlock()
			resp.WriteString(`</DeleteResult>`)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(resp.String()))

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestS3CatalogEndToEndAndCAS(t *testing.T) {
	srv := newCASS3Server(t)
	ctx := context.Background()

	cat, err := catalog.Load(ctx, "s3test", iceberg.Properties{
		"type":                  "s3",
		"warehouse":             "s3://test-bucket/warehouse",
		iceio.S3Region:          "us-east-1",
		iceio.S3AccessKeyID:     "test",
		iceio.S3SecretAccessKey: "test",
		iceio.S3EndpointURL:     srv.URL,
	})
	if err != nil {
		t.Fatalf("catalog.Load(s3): %v", err)
	}
	defer cat.Close()

	store := NewStore(cat)
	ident := table.Identifier{"k8s", "core_pods"}

	iceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: schema.FieldIDCluster, Name: schema.ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDUID, Name: schema.ColUID, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDRV, Name: schema.ColRV, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: schema.FieldIDOp, Name: schema.ColOp, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDSynthetic, Name: schema.ColSynthetic, Type: iceberg.PrimitiveTypes.Bool, Required: true},
		iceberg.NestedField{ID: schema.FieldIDTS, Name: schema.ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	)

	tbl, err := store.EnsureResourceTable(ctx, ident, iceSchema, false, "append", "v1/pods")
	if err != nil {
		t.Fatalf("EnsureResourceTable: %v", err)
	}

	// Duplicate CreateTable must fail with ErrTableAlreadyExists via If-None-Match: *.
	if _, err := cat.CreateTable(ctx, ident, iceSchema); !errors.Is(err, catalog.ErrTableAlreadyExists) {
		t.Fatalf("duplicate CreateTable err = %v, want ErrTableAlreadyExists", err)
	}

	// Write a row via Store.NewStage + Commit and read it back.
	arrowSchema, err := table.SchemaToArrowSchema(iceSchema, nil, true, false)
	if err != nil {
		t.Fatalf("SchemaToArrowSchema: %v", err)
	}
	rb := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	rb.Field(0).(*array.StringBuilder).Append("cluster-1")
	rb.Field(1).(*array.StringBuilder).Append("uid-1")
	rb.Field(2).(*array.Int64Builder).Append(42)
	rb.Field(3).(*array.StringBuilder).Append(batch.OpAdded)
	rb.Field(4).(*array.BooleanBuilder).Append(false)
	rb.Field(5).(*array.TimestampBuilder).Append(arrow.Timestamp(time.Now().UTC().UnixMicro()))
	rec := rb.NewRecordBatch()
	rb.Release()
	defer rec.Release()

	stage, err := store.NewStage(ctx, ident)
	if err != nil {
		t.Fatalf("NewStage: %v", err)
	}
	if err := stage.Write(ctx, rec); err != nil {
		t.Fatalf("stage.Write: %v", err)
	}
	committed, err := stage.Commit(ctx, "cluster-1", nil, Checkpoint{RV: "42", Owner: "test"}, false)
	if err != nil {
		t.Fatalf("stage.Commit: %v", err)
	}

	// Verify ListNamespaces and ListTables find k8s and k8s.core_pods.
	nss, err := cat.ListNamespaces(ctx, nil)
	if err != nil || len(nss) != 1 || nss[0][0] != "k8s" {
		t.Fatalf("ListNamespaces = %v, err=%v", nss, err)
	}
	var listed []table.Identifier
	for id, err := range cat.ListTables(ctx, table.Identifier{"k8s"}) {
		if err != nil {
			t.Fatalf("ListTables: %v", err)
		}
		listed = append(listed, id)
	}
	if len(listed) != 1 || listed[0][1] != "core_pods" {
		t.Fatalf("ListTables = %v", listed)
	}

	// Verify stale requirement triggers ErrCommitFailed.
	staleSnap := int64(999999)
	_, _, err = cat.CommitTable(ctx, ident, []table.Requirement{
		table.AssertRefSnapshotID("main", &staleSnap),
	}, nil)
	if !errors.Is(err, table.ErrCommitFailed) {
		t.Fatalf("stale CommitTable err = %v, want ErrCommitFailed", err)
	}

	// Verify data is readable back via Iceberg Scan.
	arrowTbl, err := committed.Scan().ToArrowTable(ctx)
	if err != nil {
		t.Fatalf("Scan().ToArrowTable: %v", err)
	}
	defer arrowTbl.Release()
	if arrowTbl.NumRows() != 1 {
		t.Fatalf("scanned rows = %d, want 1", arrowTbl.NumRows())
	}

	// Verify PurgeTable cleans up the table.
	_ = tbl
	if err := cat.PurgeTable(ctx, ident); err != nil {
		t.Fatalf("PurgeTable: %v", err)
	}
	exists, err := cat.CheckTableExists(ctx, ident)
	if err != nil || exists {
		t.Fatalf("expected table to not exist after PurgeTable, exists=%v err=%v", exists, err)
	}
}

func TestRegisteredCloudCatalogs(t *testing.T) {
	registered := catalog.GetRegisteredCatalogs()
	for _, want := range []string{"s3", "glue", "dynamodb", "rest", "sql"} {
		found := false
		for _, got := range registered {
			if got == want {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("catalog %q not registered; registered=%v", want, registered)
		}
	}
}
