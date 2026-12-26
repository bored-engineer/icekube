package compactor

import (
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go"

	"github.com/bored-engineer/icekube/internal/batch"
)

func metadataFiles(t *testing.T, dir string) []string {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(dir, "*.metadata.json"))
	if err != nil {
		t.Fatal(err)
	}
	for i := range names {
		names[i] = filepath.Base(names[i])
	}
	slices.Sort(names)
	return names
}

func TestExpireMetadata(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, true)
	setProps := func(props iceberg.Properties) {
		t.Helper()
		tbl, err := f.cat.LoadTable(ctx, f.ident)
		if err != nil {
			t.Fatal(err)
		}
		txn := tbl.NewTransaction()
		if err := txn.SetProperties(props); err != nil {
			t.Fatal(err)
		}
		if _, err := txn.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	setProps(iceberg.Properties{"write.metadata.previous-versions-max": "2", "gc.enabled": "false"})
	for i := range 6 {
		f.append(dec(1, i), "a", strconv.Itoa(i+1), batch.OpAdded)
	}
	tbl, err := f.cat.LoadTable(ctx, f.ident)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Dir(strings.TrimPrefix(tbl.MetadataLocation(), "file://"))
	foreign := filepath.Join(dir, "00000-foreign.metadata.json")
	if err := os.WriteFile(foreign, []byte(`{"format-version":2,"x":{"table-uuid":"nested"},"table-uuid":"00000000-0000-0000-0000-000000000001"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	nested := filepath.Join(dir, "sub", "0.metadata.json")
	if err := os.MkdirAll(filepath.Dir(nested), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nested, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-100 * time.Hour)
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if err := os.Chtimes(filepath.Join(dir, e.Name()), old, old); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chtimes(nested, old, old); err != nil {
		t.Fatal(err)
	}
	expire := func(age time.Duration) int {
		t.Helper()
		stats, err := CompactTable(ctx, f.cat, f.ident, Options{MinFilesToCompact: 99, ExpireMetadataOlderThan: age})
		if err != nil {
			t.Fatal(err)
		}
		return stats.MetadataDeleted
	}
	before := metadataFiles(t, dir)
	if n := expire(72 * time.Hour); n != 0 {
		t.Fatalf("deleted %d files although gc.enabled=false", n)
	}
	setProps(iceberg.Properties{"gc.enabled": "true"})
	if n := expire(200 * time.Hour); n != 0 {
		t.Fatalf("deleted %d files younger than the limit", n)
	}

	if tbl, err = f.cat.LoadTable(ctx, f.ident); err != nil {
		t.Fatal(err)
	}
	want := []string{filepath.Base(foreign), filepath.Base(tbl.MetadataLocation())}
	for e := range tbl.Metadata().PreviousFiles() {
		want = append(want, filepath.Base(e.MetadataFile))
	}
	slices.Sort(want)
	if n := expire(72 * time.Hour); n != len(before)+1-len(want) || n == 0 {
		t.Fatalf("deleted %d of %d files, want all but %q", n, len(before)+1, want)
	}
	if got := metadataFiles(t, dir); !slices.Equal(got, want) {
		t.Fatalf("left %q, want %q", got, want)
	}
	if _, err := os.Stat(nested); err != nil {
		t.Fatalf("file outside the metadata directory: %v", err)
	}
	if n := len(f.rows(f.ident)); n != 6 {
		t.Fatalf("table has %d rows, want 6", n)
	}
	f.append(dec(2, 0), "b", "9", batch.OpAdded)
}

// fakeS3 implements just enough of the S3 API for a path-style bucket.
type fakeS3 struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func (s *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	const modified = "2020-01-01T00:00:00.000Z"
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") || r.Header.Get("X-Amz-Decoded-Content-Length") != "" {
			body = decodeAWSChunked(body)
		}
		s.objects[key] = body
		sum := md5.Sum(body)
		w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
	case r.Method == http.MethodDelete:
		delete(s.objects, key)
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPost && q.Has("delete"):
		var req struct {
			Object []struct{ Key string }
		}
		_ = xml.NewDecoder(r.Body).Decode(&req)
		for _, o := range req.Object {
			delete(s.objects, o.Key)
		}
		_, _ = io.WriteString(w, `<DeleteResult/>`)
	case key == "" && r.Method == http.MethodGet:
		type object struct {
			Key, LastModified, ETag string
			Size                    int
		}
		type prefix struct{ Prefix string }
		var out struct {
			XMLName        xml.Name `xml:"ListBucketResult"`
			IsTruncated    bool
			Contents       []object
			CommonPrefixes []prefix
		}
		var keys []string
		for k := range s.objects {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		seen := map[string]bool{}
		for _, k := range keys {
			rest, ok := strings.CutPrefix(k, q.Get("prefix"))
			if !ok {
				continue
			}
			if d := q.Get("delimiter"); d != "" {
				if i := strings.Index(rest, d); i >= 0 {
					if p := q.Get("prefix") + rest[:i+1]; !seen[p] {
						seen[p] = true
						out.CommonPrefixes = append(out.CommonPrefixes, prefix{p})
					}
					continue
				}
			}
			out.Contents = append(out.Contents, object{Key: k, LastModified: modified, ETag: `"x"`, Size: len(s.objects[k])})
		}
		_ = xml.NewEncoder(w).Encode(out)
	default:
		body, ok := s.objects[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			if r.Method != http.MethodHead {
				_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code></Error>`)
			}
			return
		}
		w.Header().Set("ETag", `"x"`)
		http.ServeContent(w, r, "", time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC), bytes.NewReader(body))
	}
}

func decodeAWSChunked(body []byte) []byte {
	var out []byte
	r := bufio.NewReader(bytes.NewReader(body))
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return out
		}
		size, _, _ := strings.Cut(strings.TrimSpace(line), ";")
		n, err := strconv.ParseInt(size, 16, 64)
		if err != nil || n == 0 {
			return out
		}
		chunk := make([]byte, n)
		_, _ = io.ReadFull(r, chunk)
		out = append(out, chunk...)
		_, _ = r.ReadString('\n')
	}
}

// The binary must include the object storage backends, which are only compiled in
// if imported.
func TestS3Warehouse(t *testing.T) {
	s3 := &fakeS3{objects: map[string][]byte{}}
	srv := httptest.NewServer(s3)
	defer srv.Close()
	f := newFixtureAt(t, true, "s3://bucket/wh", iceberg.Properties{
		"s3.endpoint": srv.URL, "s3.region": "us-east-1", "s3.access-key-id": "id", "s3.secret-access-key": "secret",
	})
	setMax := func() {
		tbl, err := f.cat.LoadTable(context.Background(), f.ident)
		if err != nil {
			t.Fatal(err)
		}
		txn := tbl.NewTransaction()
		if err := txn.SetProperties(iceberg.Properties{"write.metadata.previous-versions-max": "1"}); err != nil {
			t.Fatal(err)
		}
		if _, err := txn.Commit(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	setMax()
	for i := range 3 {
		f.append(dec(1, i), "a", fmt.Sprint(i+1), batch.OpAdded)
	}
	want := f.rows(f.ident)
	stats, err := CompactTable(context.Background(), f.cat, f.ident, Options{ExpireMetadataOlderThan: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if stats.FilesReplaced != 3 || stats.MetadataDeleted == 0 {
		t.Fatalf("stats=%+v, want 3 files replaced and old metadata deleted", stats)
	}
	assertRows(t, f.rows(f.ident), want)
	left := 0
	for k := range s3.objects {
		if strings.HasSuffix(k, metadataFileSuffix) {
			left++
		}
	}
	if left != 2 {
		t.Fatalf("%d metadata files left, want the current and previous one", left)
	}
}
