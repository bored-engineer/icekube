package icebergstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"maps"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

func init() {
	catalog.Register("s3", catalog.RegistrarFunc(loadS3Catalog))
}

// s3Catalog is a serverless, pure-S3 Iceberg catalog storing tables in standard
// Hadoop directory layout (<warehouse>/<ns>/<table>/metadata/v<N>.metadata.json
// + metadata/version-hint.text) and using S3 conditional PutObject
// (If-None-Match: * and If-Match: <etag>) for atomic multi-writer OCC commits.
type s3Catalog struct {
	name      string
	warehouse string // normalized, no trailing slash (e.g. s3://bucket/prefix)
	bucket    string
	prefix    string // key prefix inside bucket, no leading/trailing slash
	props     iceberg.Properties
	fs        iceio.IO
	client    *s3.Client
}

var _ catalog.Catalog = (*s3Catalog)(nil)

func loadS3Catalog(ctx context.Context, name string, props iceberg.Properties) (catalog.Catalog, error) {
	warehouse := strings.TrimRight(props["warehouse"], "/")
	if warehouse == "" {
		return nil, fmt.Errorf("s3 catalog requires a \"warehouse\" property (e.g. s3://bucket/prefix)")
	}
	u, err := url.Parse(warehouse)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("s3 catalog invalid warehouse URI %q", warehouse)
	}
	switch u.Scheme {
	case "s3", "s3a", "s3n":
	default:
		return nil, fmt.Errorf("s3 catalog requires an s3:// warehouse URI, got %q", u.Scheme)
	}

	fs, err := iceio.LoadFS(ctx, props, warehouse)
	if err != nil {
		return nil, fmt.Errorf("s3 catalog load filesystem for %q: %w", warehouse, err)
	}
	var client *s3.Client
	if dio, ok := fs.(*directS3IO); ok {
		client = dio.client
	} else if as, ok := fs.(bucketAs); ok {
		as.As(&client)
	}
	if client == nil {
		return nil, fmt.Errorf("s3 catalog could not obtain *s3.Client for %q", warehouse)
	}

	return &s3Catalog{
		name:      name,
		warehouse: warehouse,
		bucket:    u.Host,
		prefix:    strings.Trim(u.Path, "/"),
		props:     maps.Clone(props),
		fs:        fs,
		client:    client,
	}, nil
}

func (c *s3Catalog) Name() string             { return c.name }
func (c *s3Catalog) CatalogType() catalog.Type { return catalog.Type("s3") }
func (c *s3Catalog) Close() error {
	if cl, ok := c.fs.(io.Closer); ok {
		return cl.Close()
	}
	return nil
}

func (c *s3Catalog) fsFunc(_ context.Context) (iceio.IO, error) {
	return c.fs, nil
}

func (c *s3Catalog) keyFor(parts ...string) string {
	elems := make([]string, 0, len(parts)+1)
	if c.prefix != "" {
		elems = append(elems, c.prefix)
	}
	for _, p := range parts {
		if p != "" {
			elems = append(elems, p)
		}
	}
	return path.Join(elems...)
}

func (c *s3Catalog) uriForKey(key string) string {
	return "s3://" + c.bucket + "/" + strings.TrimLeft(key, "/")
}

func (c *s3Catalog) tableKey(ident table.Identifier) (string, error) {
	if len(ident) < 2 {
		return "", fmt.Errorf("%w: table identifier %v requires namespace and table name", iceberg.ErrInvalidArgument, ident)
	}
	return c.keyFor(ident...), nil
}

func (c *s3Catalog) versionHintKey(tableKey string) string {
	return path.Join(tableKey, "metadata", "version-hint.text")
}

func (c *s3Catalog) metadataKey(tableKey string, version int) string {
	return path.Join(tableKey, "metadata", fmt.Sprintf("v%d.metadata.json", version))
}

func (c *s3Catalog) namespaceMarkerKey(ns table.Identifier) string {
	return path.Join(c.keyFor(ns...), ".icekube-namespace.json")
}

func isS3NotFound(err error) bool {
	if err == nil {
		return false
	}
	var ae smithy.APIError
	if errors.As(err, &ae) {
		switch ae.ErrorCode() {
		case "NoSuchKey", "NotFound", "NoSuchBucket":
			return true
		}
	}
	var re *awshttp.ResponseError
	if errors.As(err, &re) && re.HTTPStatusCode() == http.StatusNotFound {
		return true
	}
	return false
}

func isS3PreconditionFailed(err error) bool {
	if err == nil {
		return false
	}
	var ae smithy.APIError
	if errors.As(err, &ae) {
		switch ae.ErrorCode() {
		case "PreconditionFailed", "ConditionalRequestConflict":
			return true
		}
	}
	var re *awshttp.ResponseError
	if errors.As(err, &re) {
		code := re.HTTPStatusCode()
		return code == http.StatusPreconditionFailed || code == http.StatusConflict
	}
	return false
}

func (c *s3Catalog) readVersionHint(ctx context.Context, tableKey string) (int, string, error) {
	out, err := c.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(c.versionHintKey(tableKey)),
	})
	if err != nil {
		if isS3NotFound(err) {
			return 0, "", catalog.ErrNoSuchTable
		}
		return 0, "", err
	}
	defer out.Body.Close()
	raw, err := io.ReadAll(out.Body)
	if err != nil {
		return 0, "", err
	}
	ver, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || ver <= 0 {
		return 0, "", fmt.Errorf("invalid version-hint.text %q for %s", string(raw), tableKey)
	}
	return ver, aws.ToString(out.ETag), nil
}

func (c *s3Catalog) readMetadata(ctx context.Context, key string) (table.Metadata, error) {
	out, err := c.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isS3NotFound(err) {
			return nil, catalog.ErrNoSuchTable
		}
		return nil, err
	}
	defer out.Body.Close()
	raw, err := io.ReadAll(out.Body)
	if err != nil {
		return nil, err
	}
	return table.ParseMetadataBytes(raw)
}

func (c *s3Catalog) CreateTable(ctx context.Context, ident table.Identifier, sc *iceberg.Schema, opts ...catalog.CreateTableOpt) (*table.Table, error) {
	tKey, err := c.tableKey(ident)
	if err != nil {
		return nil, err
	}
	var cfg catalog.CreateTableCfg
	for _, opt := range opts {
		opt(&cfg)
	}
	location := strings.TrimRight(cfg.Location, "/")
	if location == "" {
		location = c.uriForKey(tKey)
	}
	spec := cfg.PartitionSpec
	if spec == nil {
		spec = iceberg.UnpartitionedSpec
	}
	sortOrder := cfg.SortOrder
	if sortOrder.Len() == 0 && sortOrder.OrderID() == 0 {
		sortOrder = table.UnsortedSortOrder
	}
	meta, err := table.NewMetadata(sc, spec, sortOrder, location, cfg.Properties)
	if err != nil {
		return nil, fmt.Errorf("build table metadata for %v: %w", ident, err)
	}
	if len(cfg.StagedUpdates) > 0 {
		meta, err = table.UpdateTableMetadata(meta, cfg.StagedUpdates, c.uriForKey(c.metadataKey(tKey, 1)))
		if err != nil {
			return nil, fmt.Errorf("apply staged updates for %v: %w", ident, err)
		}
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}

	metaKey := c.metadataKey(tKey, 1)
	if _, err := c.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(c.bucket),
		Key:           aws.String(metaKey),
		Body:          bytes.NewReader(raw),
		ContentLength: aws.Int64(int64(len(raw))),
		ContentType:   aws.String("application/json"),
		IfNoneMatch:   aws.String("*"),
	}); err != nil {
		if isS3PreconditionFailed(err) {
			return nil, fmt.Errorf("%w: %v", catalog.ErrTableAlreadyExists, ident)
		}
		return nil, fmt.Errorf("write initial metadata for %v: %w", ident, err)
	}

	hint := []byte("1")
	if _, err := c.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(c.bucket),
		Key:           aws.String(c.versionHintKey(tKey)),
		Body:          bytes.NewReader(hint),
		ContentLength: aws.Int64(int64(len(hint))),
		ContentType:   aws.String("text/plain"),
		IfNoneMatch:   aws.String("*"),
	}); err != nil {
		if isS3PreconditionFailed(err) {
			return nil, fmt.Errorf("%w: %v", catalog.ErrTableAlreadyExists, ident)
		}
		return nil, fmt.Errorf("write version-hint for %v: %w", ident, err)
	}

	return table.New(ident, meta, c.uriForKey(metaKey), c.fsFunc, c), nil
}

func (c *s3Catalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	tKey, err := c.tableKey(ident)
	if err != nil {
		return nil, err
	}
	ver, _, err := c.readVersionHint(ctx, tKey)
	if err != nil {
		return nil, err
	}
	metaKey := c.metadataKey(tKey, ver)
	meta, err := c.readMetadata(ctx, metaKey)
	if err != nil {
		return nil, err
	}
	return table.New(ident, meta, c.uriForKey(metaKey), c.fsFunc, c), nil
}

func (c *s3Catalog) CheckTableExists(ctx context.Context, ident table.Identifier) (bool, error) {
	tKey, err := c.tableKey(ident)
	if err != nil {
		return false, err
	}
	_, err = c.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(c.versionHintKey(tKey)),
	})
	if err != nil {
		if isS3NotFound(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (c *s3Catalog) CommitTable(ctx context.Context, ident table.Identifier, requirements []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	tKey, err := c.tableKey(ident)
	if err != nil {
		return nil, "", err
	}
	ver, etag, err := c.readVersionHint(ctx, tKey)
	if err != nil {
		return nil, "", err
	}
	baseMetaKey := c.metadataKey(tKey, ver)
	baseMeta, err := c.readMetadata(ctx, baseMetaKey)
	if err != nil {
		return nil, "", err
	}
	for _, req := range requirements {
		if err := req.Validate(baseMeta); err != nil {
			return nil, "", fmt.Errorf("%w: %v", table.ErrCommitFailed, err)
		}
	}

	nextVer := ver + 1
	nextMetaKey := c.metadataKey(tKey, nextVer)
	nextMetaLoc := c.uriForKey(nextMetaKey)
	newMeta, err := table.UpdateTableMetadata(baseMeta, updates, nextMetaLoc)
	if err != nil {
		return nil, "", fmt.Errorf("apply updates for %v: %w", ident, err)
	}
	raw, err := json.Marshal(newMeta)
	if err != nil {
		return nil, "", err
	}

	// Atomically claim the next version metadata file.
	if _, err := c.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(c.bucket),
		Key:           aws.String(nextMetaKey),
		Body:          bytes.NewReader(raw),
		ContentLength: aws.Int64(int64(len(raw))),
		ContentType:   aws.String("application/json"),
		IfNoneMatch:   aws.String("*"),
	}); err != nil {
		if isS3PreconditionFailed(err) {
			return nil, "", fmt.Errorf("%w: concurrent commit on %v", table.ErrCommitFailed, ident)
		}
		return nil, "", fmt.Errorf("write metadata %s: %w", nextMetaKey, err)
	}

	// Atomically advance version-hint.text via Compare-And-Swap on ETag.
	hint := []byte(strconv.Itoa(nextVer))
	putHint := &s3.PutObjectInput{
		Bucket:        aws.String(c.bucket),
		Key:           aws.String(c.versionHintKey(tKey)),
		Body:          bytes.NewReader(hint),
		ContentLength: aws.Int64(int64(len(hint))),
		ContentType:   aws.String("text/plain"),
	}
	if etag != "" {
		putHint.IfMatch = aws.String(etag)
	}
	if _, err := c.client.PutObject(ctx, putHint); err != nil {
		// Clean up the uncommitted metadata file on CAS failure.
		_, _ = c.client.DeleteObject(context.WithoutCancel(ctx), &s3.DeleteObjectInput{
			Bucket: aws.String(c.bucket),
			Key:    aws.String(nextMetaKey),
		})
		if isS3PreconditionFailed(err) {
			return nil, "", fmt.Errorf("%w: version-hint changed concurrently on %v", table.ErrCommitFailed, ident)
		}
		return nil, "", fmt.Errorf("update version-hint for %v: %w", ident, err)
	}

	return newMeta, nextMetaLoc, nil
}

func (c *s3Catalog) DropTable(ctx context.Context, ident table.Identifier) error {
	tKey, err := c.tableKey(ident)
	if err != nil {
		return err
	}
	exists, err := c.CheckTableExists(ctx, ident)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: %v", catalog.ErrNoSuchTable, ident)
	}
	_, err = c.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(c.versionHintKey(tKey)),
	})
	return err
}

func (c *s3Catalog) PurgeTable(ctx context.Context, ident table.Identifier) error {
	tKey, err := c.tableKey(ident)
	if err != nil {
		return err
	}
	if err := c.DropTable(ctx, ident); err != nil {
		return err
	}
	// Best-effort physical cleanup of all objects under the table prefix.
	prefix := strings.TrimRight(tKey, "/") + "/"
	var paths []string
	p := s3.NewListObjectsV2Paginator(c.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(c.bucket),
		Prefix: aws.String(prefix),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil
		}
		for _, obj := range page.Contents {
			if k := aws.ToString(obj.Key); k != "" {
				paths = append(paths, c.uriForKey(k))
			}
		}
	}
	if bulk, ok := c.fs.(iceio.BulkRemovableIO); ok && len(paths) > 0 {
		_, _ = bulk.DeleteFiles(ctx, paths)
	}
	return nil
}

func (c *s3Catalog) RenameTable(_ context.Context, _, _ table.Identifier) (*table.Table, error) {
	return nil, errors.New("s3 catalog does not support renaming tables")
}

func (c *s3Catalog) ListTables(ctx context.Context, namespace table.Identifier) iter.Seq2[table.Identifier, error] {
	return func(yield func(table.Identifier, error) bool) {
		nsPrefix := c.keyFor(namespace...)
		if nsPrefix != "" {
			nsPrefix += "/"
		}
		p := s3.NewListObjectsV2Paginator(c.client, &s3.ListObjectsV2Input{
			Bucket:    aws.String(c.bucket),
			Prefix:    aws.String(nsPrefix),
			Delimiter: aws.String("/"),
		})
		for p.HasMorePages() {
			page, err := p.NextPage(ctx)
			if err != nil {
				yield(nil, err)
				return
			}
			for _, cp := range page.CommonPrefixes {
				sub := strings.TrimSuffix(strings.TrimPrefix(aws.ToString(cp.Prefix), nsPrefix), "/")
				if sub == "" {
					continue
				}
				ident := append(append(table.Identifier(nil), namespace...), sub)
				exists, err := c.CheckTableExists(ctx, ident)
				if err != nil {
					yield(nil, err)
					return
				}
				if exists {
					if !yield(ident, nil) {
						return
					}
				}
			}
		}
	}
}

func (c *s3Catalog) CreateNamespace(ctx context.Context, namespace table.Identifier, props iceberg.Properties) error {
	if len(namespace) == 0 {
		return fmt.Errorf("%w: empty namespace", iceberg.ErrInvalidArgument)
	}
	if props == nil {
		props = iceberg.Properties{}
	}
	raw, err := json.Marshal(props)
	if err != nil {
		return err
	}
	_, err = c.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(c.bucket),
		Key:           aws.String(c.namespaceMarkerKey(namespace)),
		Body:          bytes.NewReader(raw),
		ContentLength: aws.Int64(int64(len(raw))),
		ContentType:   aws.String("application/json"),
		IfNoneMatch:   aws.String("*"),
	})
	if err != nil {
		if isS3PreconditionFailed(err) {
			return fmt.Errorf("%w: %v", catalog.ErrNamespaceAlreadyExists, namespace)
		}
		return err
	}
	return nil
}

func (c *s3Catalog) CheckNamespaceExists(ctx context.Context, namespace table.Identifier) (bool, error) {
	if len(namespace) == 0 {
		return false, nil
	}
	_, err := c.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(c.namespaceMarkerKey(namespace)),
	})
	if err == nil {
		return true, nil
	}
	if !isS3NotFound(err) {
		return false, err
	}
	// Also treat a prefix containing tables as an existing namespace.
	nsPrefix := c.keyFor(namespace...) + "/"
	out, err := c.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket:  aws.String(c.bucket),
		Prefix:  aws.String(nsPrefix),
		MaxKeys: aws.Int32(1),
	})
	if err != nil {
		return false, err
	}
	return len(out.Contents) > 0 || len(out.CommonPrefixes) > 0, nil
}

func (c *s3Catalog) DropNamespace(ctx context.Context, namespace table.Identifier) error {
	if len(namespace) == 0 {
		return fmt.Errorf("%w: empty namespace", iceberg.ErrInvalidArgument)
	}
	for _, err := range c.ListTables(ctx, namespace) {
		if err != nil {
			return err
		}
		return fmt.Errorf("%w: %v", catalog.ErrNamespaceNotEmpty, namespace)
	}
	_, err := c.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(c.namespaceMarkerKey(namespace)),
	})
	return err
}

func (c *s3Catalog) ListNamespaces(ctx context.Context, parent table.Identifier) ([]table.Identifier, error) {
	prefix := c.keyFor(parent...)
	if prefix != "" {
		prefix += "/"
	}
	var out []table.Identifier
	p := s3.NewListObjectsV2Paginator(c.client, &s3.ListObjectsV2Input{
		Bucket:    aws.String(c.bucket),
		Prefix:    aws.String(prefix),
		Delimiter: aws.String("/"),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, cp := range page.CommonPrefixes {
			sub := strings.TrimSuffix(strings.TrimPrefix(aws.ToString(cp.Prefix), prefix), "/")
			if sub == "" || sub == "metadata" || sub == "data" {
				continue
			}
			ident := append(append(table.Identifier(nil), parent...), sub)
			// Skip directories that are themselves tables (have version-hint.text).
			if isTbl, err := c.CheckTableExists(ctx, ident); err == nil && isTbl {
				continue
			}
			out = append(out, ident)
		}
	}
	return out, nil
}

func (c *s3Catalog) LoadNamespaceProperties(ctx context.Context, namespace table.Identifier) (iceberg.Properties, error) {
	out, err := c.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(c.namespaceMarkerKey(namespace)),
	})
	if err != nil {
		if isS3NotFound(err) {
			exists, checkErr := c.CheckNamespaceExists(ctx, namespace)
			if checkErr != nil {
				return nil, checkErr
			}
			if !exists {
				return nil, fmt.Errorf("%w: %v", catalog.ErrNoSuchNamespace, namespace)
			}
			return iceberg.Properties{}, nil
		}
		return nil, err
	}
	defer out.Body.Close()
	var props iceberg.Properties
	if err := json.NewDecoder(out.Body).Decode(&props); err != nil {
		return nil, err
	}
	if props == nil {
		props = iceberg.Properties{}
	}
	return props, nil
}

func (c *s3Catalog) UpdateNamespaceProperties(ctx context.Context, namespace table.Identifier, removals []string, updates iceberg.Properties) (catalog.PropertiesUpdateSummary, error) {
	props, err := c.LoadNamespaceProperties(ctx, namespace)
	if err != nil {
		return catalog.PropertiesUpdateSummary{}, err
	}
	var summary catalog.PropertiesUpdateSummary
	for _, k := range removals {
		if _, ok := props[k]; ok {
			delete(props, k)
			summary.Removed = append(summary.Removed, k)
		} else {
			summary.Missing = append(summary.Missing, k)
		}
	}
	for k, v := range updates {
		props[k] = v
		summary.Updated = append(summary.Updated, k)
	}
	raw, err := json.Marshal(props)
	if err != nil {
		return catalog.PropertiesUpdateSummary{}, err
	}
	if _, err := c.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(c.bucket),
		Key:           aws.String(c.namespaceMarkerKey(namespace)),
		Body:          bytes.NewReader(raw),
		ContentLength: aws.Int64(int64(len(raw))),
		ContentType:   aws.String("application/json"),
	}); err != nil {
		return catalog.PropertiesUpdateSummary{}, err
	}
	return summary, nil
}
