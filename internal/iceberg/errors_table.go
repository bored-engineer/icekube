package icebergstore

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/schema"
)

const ErrorsTableName = "icekube_errors"

// ErrorRecord captures a single ingestion or probe error persisted to <namespace>.icekube_errors.
type ErrorRecord struct {
	Cluster    string
	TS         time.Time
	Owner      string
	Group      string
	Version    string
	Resource   string
	Kind       string
	Phase      string // probe, openapi, schema, list, watch, commit
	Reason     string // forbidden, unauthorized, not_found, schema_incompatible, fenced, unknown
	HTTPStatus int32
	Message    string
}

// ErrorsTableSchema returns the Iceberg schema for the append-only <namespace>.icekube_errors table.
func ErrorsTableSchema() *iceberg.Schema {
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: schema.FieldIDCluster, Name: schema.ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDTS, Name: schema.ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
		iceberg.NestedField{ID: 7, Name: "__owner", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 8, Name: "group", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 9, Name: "version", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 10, Name: "resource", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 11, Name: "kind", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 12, Name: "phase", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 13, Name: "reason", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 14, Name: "httpStatus", Type: iceberg.PrimitiveTypes.Int32, Required: false},
		iceberg.NestedField{ID: 15, Name: "message", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
}

// RecordError ensures <namespace>.icekube_errors exists and appends rec.
func (s *Store) RecordError(ctx context.Context, namespace string, rec ErrorRecord) error {
	if rec.TS.IsZero() {
		rec.TS = time.Now().UTC()
	}
	ident := table.Identifier{namespace, ErrorsTableName}
	tbl, err := s.EnsureTable(ctx, ident, ErrorsTableSchema(), true)
	if err != nil {
		return fmt.Errorf("ensure %s table: %w", ErrorsTableName, err)
	}

	arrowSchema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
	if err != nil {
		return fmt.Errorf("convert errors schema to arrow: %w", err)
	}

	batchRec := encodeErrorRecord(arrowSchema, rec)
	defer batchRec.Release()

	var lastErr error
	for attempt := 0; attempt < s.maxCommitAttempts; attempt++ {
		if attempt > 0 {
			tbl, err = s.cat.LoadTable(ctx, ident)
			if err != nil {
				return fmt.Errorf("reload %s table: %w", ErrorsTableName, err)
			}
		}
		rdr, err := array.NewRecordReader(arrowSchema, []arrow.RecordBatch{batchRec})
		if err != nil {
			return fmt.Errorf("create error record reader: %w", err)
		}
		txn := tbl.NewTransaction()
		appendErr := txn.Append(ctx, rdr, iceberg.Properties{
			"icekube.cluster": rec.Cluster,
			"icekube.reason":  rec.Reason,
		})
		rdr.Release()
		if appendErr != nil {
			return fmt.Errorf("stage error append: %w", appendErr)
		}
		if _, err := txn.Commit(ctx); err == nil {
			return nil
		} else {
			lastErr = err
		}
		backoff := time.Duration(100*(1<<attempt)) * time.Millisecond
		jitter := time.Duration(rand.IntN(100)) * time.Millisecond
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff + jitter):
		}
	}
	return fmt.Errorf("commit error append after %d attempts: %w", s.maxCommitAttempts, lastErr)
}

func encodeErrorRecord(arrowSchema *arrow.Schema, rec ErrorRecord) arrow.RecordBatch {
	rb := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer rb.Release()

	rb.Field(0).(*array.StringBuilder).Append(rec.Cluster)
	rb.Field(1).(*array.TimestampBuilder).Append(arrow.Timestamp(rec.TS.UTC().UnixMicro()))
	rb.Field(2).(*array.StringBuilder).Append(rec.Owner)
	rb.Field(3).(*array.StringBuilder).Append(rec.Group)
	rb.Field(4).(*array.StringBuilder).Append(rec.Version)
	rb.Field(5).(*array.StringBuilder).Append(rec.Resource)
	rb.Field(6).(*array.StringBuilder).Append(rec.Kind)
	rb.Field(7).(*array.StringBuilder).Append(rec.Phase)
	rb.Field(8).(*array.StringBuilder).Append(rec.Reason)
	if rec.HTTPStatus > 0 {
		rb.Field(9).(*array.Int32Builder).Append(rec.HTTPStatus)
	} else {
		rb.Field(9).(*array.Int32Builder).AppendNull()
	}
	rb.Field(10).(*array.StringBuilder).Append(rec.Message)
	for i := 11; i < arrowSchema.NumFields(); i++ {
		rb.Field(i).AppendNull()
	}

	return rb.NewRecordBatch()
}
