package icebergstore

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"

	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
)

const (
	// directS3MaxPutSize is the maximum object size uploaded via a single
	// zero-copy s3.PutObject call. S3 supports single PutObject up to 5 GiB;
	// 64 MiB covers nearly all Iceberg Parquet data files, manifests, and
	// metadata JSON files in 1 RTT without multipart upload overhead while
	// keeping per-writer buffer memory bounded.
	directS3MaxPutSize       = 64 << 20
	directS3MaxPooledBufSize = 16 << 20
	directS3MaxDeleteBatch   = 1000

	directS3StreamBufSize = 256 << 10
	directS3ContentType   = "application/octet-stream"
)

var (
	s3UploadBufPool = sync.Pool{
		New: func() any { return new(bytes.Buffer) },
	}
	s3StreamBufPool = sync.Pool{
		New: func() any { return bufio.NewWriterSize(nil, directS3StreamBufSize) },
	}
)

func getS3UploadBuf() *bytes.Buffer {
	buf := s3UploadBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	return buf
}

func putS3UploadBuf(buf *bytes.Buffer) {
	if buf == nil {
		return
	}
	if buf.Cap() <= directS3MaxPooledBufSize {
		buf.Reset()
		s3UploadBufPool.Put(buf)
	}
}

type bucketAs interface {
	As(any) bool
}

// directS3IO wraps an iceberg-go blobfs.FileIO backed by gocloud/s3blob to
// execute small/medium writes (<= directS3MaxPutSize) directly through
// s3.Client.PutObject with an explicit ContentLength and zero-copy bytes.Reader,
// bypassing s3blob's io.Pipe, per-file goroutine, transfermanager's io.ReadAll
// buffer doubling, and WriteAll's unused MD5 hash. Larger files spill
// seamlessly to the wrapped streaming FileIO (transfermanager multipart).
// Remove also calls s3.Client.DeleteObject directly instead of s3blob's
// HeadObject + DeleteObject pair.
type directS3IO struct {
	blobfs.FileIO
	client     *s3.Client
	bucket     string
	extractKey blobfs.KeyExtractor
	maxPutSize int // defaults to directS3MaxPutSize; overridable in tests
}

func wrapDirectS3IO(base iceio.IO, bucket string) iceio.IO {
	bfs, ok := base.(blobfs.FileIO)
	if !ok {
		return base
	}
	as, ok := base.(bucketAs)
	if !ok {
		return base
	}
	var client *s3.Client
	if !as.As(&client) || client == nil {
		return base
	}
	return &directS3IO{
		FileIO:     bfs,
		client:     client,
		bucket:     bucket,
		extractKey: blobfs.KeyExtractorFromObjectLocation(blobfs.DefaultObjectLocationExtractor(bucket, "s3", "s3a", "s3n", "oss")),
		maxPutSize: directS3MaxPutSize,
	}
}

func (d *directS3IO) putObject(ctx context.Context, key string, data []byte) error {
	_, err := d.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(d.bucket),
		Key:           aws.String(key),
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
		ContentType:   aws.String(directS3ContentType),
	})
	return err
}

func (d *directS3IO) WriteFile(ctx context.Context, name string, content []byte) error {
	if len(content) > d.maxPutSize {
		return d.FileIO.WriteFile(ctx, name, content)
	}
	key, err := d.extractKey(name)
	if err != nil {
		return &fs.PathError{Op: "write file", Path: name, Err: err}
	}
	return d.putObject(ctx, key, content)
}

func (d *directS3IO) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	key, err := d.extractKey(name)
	if err != nil {
		return nil, &fs.PathError{Op: "new writer", Path: name, Err: err}
	}
	if !fs.ValidPath(key) {
		return nil, &fs.PathError{Op: "new writer", Path: name, Err: fs.ErrInvalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &directS3Writer{
		ctx:  ctx,
		d:    d,
		name: name,
		key:  key,
		buf:  getS3UploadBuf(),
	}, nil
}

func (d *directS3IO) Remove(ctx context.Context, name string) error {
	key, err := d.extractKey(name)
	if err != nil {
		return &fs.PathError{Op: "remove", Path: name, Err: err}
	}
	_, err = d.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(d.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return &fs.PathError{Op: "remove", Path: name, Err: err}
	}
	return nil
}

// DeleteFiles implements iceberg-go/io.BulkRemovableIO using S3's DeleteObjects
// API (up to 1,000 keys per request) instead of per-file HeadObject+DeleteObject.
func (d *directS3IO) DeleteFiles(ctx context.Context, paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}

	var (
		deleted []string
		errs    []error
	)
	type keyPath struct {
		key  string
		path string
	}
	valid := make([]keyPath, 0, len(paths))
	for _, p := range paths {
		key, err := d.extractKey(p)
		if err != nil {
			errs = append(errs, &fs.PathError{Op: "remove", Path: p, Err: err})
			continue
		}
		valid = append(valid, keyPath{key: key, path: p})
	}

	for start := 0; start < len(valid); start += directS3MaxDeleteBatch {
		end := min(start+directS3MaxDeleteBatch, len(valid))
		batch := valid[start:end]

		objs := make([]s3types.ObjectIdentifier, len(batch))
		keyToPaths := make(map[string][]string, len(batch))
		for i, kp := range batch {
			objs[i] = s3types.ObjectIdentifier{Key: aws.String(kp.key)}
			keyToPaths[kp.key] = append(keyToPaths[kp.key], kp.path)
		}

		out, err := d.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: aws.String(d.bucket),
			Delete: &s3types.Delete{
				Objects: objs,
				Quiet:   aws.Bool(false),
			},
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("s3 DeleteObjects batch (%d keys): %w", len(batch), err))
			continue
		}

		for _, del := range out.Deleted {
			if k := aws.ToString(del.Key); k != "" {
				deleted = append(deleted, keyToPaths[k]...)
				delete(keyToPaths, k)
			}
		}
		for _, delErr := range out.Errors {
			k := aws.ToString(delErr.Key)
			if aws.ToString(delErr.Code) == "NoSuchKey" {
				deleted = append(deleted, keyToPaths[k]...)
				delete(keyToPaths, k)
				continue
			}
			for _, p := range keyToPaths[k] {
				errs = append(errs, &fs.PathError{
					Op:   "remove",
					Path: p,
					Err:  fmt.Errorf("%s: %s", aws.ToString(delErr.Code), aws.ToString(delErr.Message)),
				})
			}
			delete(keyToPaths, k)
		}
	}

	return deleted, errors.Join(errs...)
}

type directS3Writer struct {
	ctx    context.Context
	d      *directS3IO
	name   string
	key    string
	buf    *bytes.Buffer
	fw     iceio.FileWriter
	sbw    *bufio.Writer
	closed bool
}

func (w *directS3Writer) spill() error {
	fw, err := w.d.FileIO.Create(w.ctx, w.name)
	if err != nil {
		return err
	}
	sbw := s3StreamBufPool.Get().(*bufio.Writer)
	sbw.Reset(fw)
	if w.buf != nil && w.buf.Len() > 0 {
		if _, err := sbw.Write(w.buf.Bytes()); err != nil {
			sbw.Reset(nil)
			s3StreamBufPool.Put(sbw)
			_ = fw.Close()
			return err
		}
	}
	putS3UploadBuf(w.buf)
	w.buf = nil
	w.fw = fw
	w.sbw = sbw
	return nil
}

func (w *directS3Writer) Write(p []byte) (int, error) {
	if w.closed {
		return 0, errors.New("directS3Writer: write on closed writer")
	}
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if w.sbw != nil {
		return w.sbw.Write(p)
	}
	if w.buf.Len()+len(p) > w.d.maxPutSize {
		if err := w.spill(); err != nil {
			return 0, err
		}
		return w.sbw.Write(p)
	}
	return w.buf.Write(p)
}

func (w *directS3Writer) ReadFrom(r io.Reader) (int64, error) {
	if w.closed {
		return 0, errors.New("directS3Writer: write on closed writer")
	}
	var total int64
	var scratch [32 << 10]byte
	for {
		n, rerr := r.Read(scratch[:])
		if n > 0 {
			wn, werr := w.Write(scratch[:n])
			total += int64(wn)
			if werr != nil {
				return total, werr
			}
		}
		if rerr == io.EOF {
			return total, nil
		}
		if rerr != nil {
			return total, rerr
		}
	}
}

func (w *directS3Writer) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true

	if w.sbw != nil {
		flushErr := w.sbw.Flush()
		w.sbw.Reset(nil)
		s3StreamBufPool.Put(w.sbw)
		w.sbw = nil
		closeErr := w.fw.Close()
		w.fw = nil
		if flushErr != nil {
			return flushErr
		}
		return closeErr
	}

	buf := w.buf
	w.buf = nil
	defer putS3UploadBuf(buf)

	var data []byte
	if buf != nil {
		data = buf.Bytes()
	}
	return w.d.putObject(w.ctx, w.key, data)
}
