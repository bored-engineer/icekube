package compactor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/apache/iceberg-go/catalog"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

const (
	metadataFileSuffix        = ".metadata.json"
	metadataDeleteConcurrency = 16
)

// expireMetadata deletes the table's metadata files last modified before cutoff
// that are neither current nor in its metadata log, returning how many it deleted.
// Every commit writes a new metadata file, and nothing else removes the old ones.
func expireMetadata(ctx context.Context, cat catalog.Catalog, ident table.Identifier, cutoff time.Time) (int, error) {
	tbl, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return 0, fmt.Errorf("load table: %w", err)
	}
	if !tbl.Properties().GetBool("gc.enabled", true) {
		return 0, nil
	}
	dir, _, ok := cutLast(tbl.MetadataLocation(), "/")
	if !ok || !strings.HasPrefix(dir+"/", strings.TrimRight(tbl.Location(), "/")+"/") {
		return 0, nil // A custom metadata path, possibly shared with other tables.
	}

	// Compare names only (they contain a UUID), since the same file may be spelled
	// differently, e.g. s3:// and s3a://.
	keep := map[string]bool{path.Base(tbl.MetadataLocation()): true}
	for entry := range tbl.Metadata().PreviousFiles() {
		keep[path.Base(entry.MetadataFile)] = true
	}

	fsys, err := tbl.FS(ctx)
	if err != nil {
		return 0, fmt.Errorf("open storage: %w", err)
	}
	lister, ok := fsys.(icebergio.ListableIO)
	if !ok {
		return 0, fmt.Errorf("storage %T does not support listing files", fsys)
	}
	var expired []string
	root := true
	err = lister.WalkDir(ctx, dir, func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if root {
				root = false
				return nil
			}
			return fs.SkipDir
		}
		base := path.Base(strings.ReplaceAll(name, "\\", "/"))
		if !strings.HasSuffix(base, metadataFileSuffix) || keep[base] {
			return nil
		}
		info, err := d.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if info.ModTime().Before(cutoff) {
			expired = append(expired, name)
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("list %s: %w", dir, err)
	}

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		deleted int
		errs    []error
		slots   = make(chan struct{}, metadataDeleteConcurrency)
		uuid    = tbl.Metadata().TableUUID().String()
	)
	for _, name := range expired {
		if ctx.Err() != nil {
			break
		}
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			// Catalogs that derive locations from table names can give two tables the
			// same one, e.g. after a rename. Never delete another table's metadata.
			owner, err := metadataFileUUID(ctx, fsys, name)
			if err == nil && !strings.EqualFold(owner, uuid) {
				return
			}
			if err == nil {
				err = fsys.Remove(ctx, name)
			}
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				deleted++
			} else if !errors.Is(err, fs.ErrNotExist) {
				errs = append(errs, fmt.Errorf("%s: %w", name, err))
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return deleted, err
	}
	if len(errs) > 0 {
		return deleted, fmt.Errorf("%d of %d files could not be deleted, first error: %w", len(errs), len(expired), errs[0])
	}
	return deleted, nil
}

// metadataFileUUID returns the table-uuid of a metadata file, or "" if there is
// none (e.g. because it is compressed), reading no more of the file than needed.
func metadataFileUUID(ctx context.Context, fsys icebergio.IO, name string) (string, error) {
	if base := path.Base(name); strings.HasSuffix(base, ".gz"+metadataFileSuffix) || strings.HasSuffix(base, ".zstd"+metadataFileSuffix) {
		return "", nil
	}
	f, err := fsys.Open(ctx, name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	if tok, err := dec.Token(); err != nil {
		return "", err
	} else if tok != json.Delim('{') {
		return "", nil
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return "", err
		}
		if key == "table-uuid" {
			var id string
			err := dec.Decode(&id)
			return id, err
		}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return "", err
		}
	}
	return "", nil
}

func cutLast(s, sep string) (before, after string, found bool) {
	if i := strings.LastIndex(s, sep); i >= 0 {
		return s[:i], s[i+len(sep):], true
	}
	return s, "", false
}
