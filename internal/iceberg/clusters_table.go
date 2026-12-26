package icebergstore

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/k8s"
	"github.com/bored-engineer/icekube/internal/schema"
)

const ClustersTableName = "icekube_clusters"

// ClustersTableSchema returns the Iceberg schema for the <namespace>.icekube_clusters
// metadata table storing per-cluster Kubernetes version and aggregated discovery results.
func ClustersTableSchema() *iceberg.Schema {
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: schema.FieldIDCluster, Name: schema.ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDTS, Name: schema.ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
		iceberg.NestedField{ID: 7, Name: "__owner", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{
			ID:       8,
			Name:     "version",
			Required: false,
			Type: &iceberg.StructType{
				FieldList: []iceberg.NestedField{
					{ID: 9, Name: "major", Type: iceberg.PrimitiveTypes.String, Required: false},
					{ID: 10, Name: "minor", Type: iceberg.PrimitiveTypes.String, Required: false},
					{ID: 11, Name: "gitVersion", Type: iceberg.PrimitiveTypes.String, Required: false},
					{ID: 12, Name: "gitCommit", Type: iceberg.PrimitiveTypes.String, Required: false},
					{ID: 13, Name: "gitTreeState", Type: iceberg.PrimitiveTypes.String, Required: false},
					{ID: 14, Name: "buildDate", Type: iceberg.PrimitiveTypes.String, Required: false},
					{ID: 15, Name: "goVersion", Type: iceberg.PrimitiveTypes.String, Required: false},
					{ID: 16, Name: "compiler", Type: iceberg.PrimitiveTypes.String, Required: false},
					{ID: 17, Name: "platform", Type: iceberg.PrimitiveTypes.String, Required: false},
				},
			},
		},
		iceberg.NestedField{
			ID:       18,
			Name:     "apiGroups",
			Required: false,
			Type: &iceberg.ListType{
				ElementID:       19,
				ElementRequired: false,
				Element: &iceberg.StructType{
					FieldList: []iceberg.NestedField{
						{ID: 20, Name: "group", Type: iceberg.PrimitiveTypes.String, Required: false},
						{ID: 21, Name: "version", Type: iceberg.PrimitiveTypes.String, Required: false},
						{
							ID:       22,
							Name:     "resources",
							Required: false,
							Type: &iceberg.ListType{
								ElementID:       23,
								ElementRequired: false,
								Element: &iceberg.StructType{
									FieldList: []iceberg.NestedField{
										{ID: 24, Name: "resource", Type: iceberg.PrimitiveTypes.String, Required: false},
										{ID: 25, Name: "kind", Type: iceberg.PrimitiveTypes.String, Required: false},
										{ID: 26, Name: "namespaced", Type: iceberg.PrimitiveTypes.Bool, Required: false},
										{
											ID:       27,
											Name:     "verbs",
											Required: false,
											Type: &iceberg.ListType{
												ElementID:       28,
												ElementRequired: false,
												Element:         iceberg.PrimitiveTypes.String,
											},
										},
										{
											ID:       29,
											Name:     "shortNames",
											Required: false,
											Type: &iceberg.ListType{
												ElementID:       30,
												ElementRequired: false,
												Element:         iceberg.PrimitiveTypes.String,
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		iceberg.NestedField{
			ID:       31,
			Name:     "supportedResources",
			Required: false,
			Type: &iceberg.ListType{
				ElementID:       32,
				ElementRequired: false,
				Element:         iceberg.PrimitiveTypes.String,
			},
		},
		iceberg.NestedField{
			ID:       33,
			Name:     "skippedResources",
			Required: false,
			Type: &iceberg.ListType{
				ElementID:       34,
				ElementRequired: false,
				Element:         iceberg.PrimitiveTypes.String,
			},
		},
		iceberg.NestedField{
			ID:       35,
			Name:     "namedCluster",
			Required: false,
			Type: &iceberg.StructType{
				FieldList: []iceberg.NestedField{
					{ID: 36, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
					{
						ID:       37,
						Name:     "cluster",
						Required: false,
						Type: &iceberg.StructType{
							FieldList: []iceberg.NestedField{
								{ID: 38, Name: "server", Type: iceberg.PrimitiveTypes.String, Required: false},
								{ID: 39, Name: "tlsServerName", Type: iceberg.PrimitiveTypes.String, Required: false},
								{ID: 40, Name: "insecureSkipTLSVerify", Type: iceberg.PrimitiveTypes.Bool, Required: false},
								{ID: 41, Name: "certificateAuthority", Type: iceberg.PrimitiveTypes.String, Required: false},
								{ID: 42, Name: "certificateAuthorityData", Type: iceberg.PrimitiveTypes.String, Required: false},
								{ID: 43, Name: "proxyURL", Type: iceberg.PrimitiveTypes.String, Required: false},
								{ID: 44, Name: "disableCompression", Type: iceberg.PrimitiveTypes.Bool, Required: false},
								{ID: 45, Name: "minConnectionPoolSize", Type: iceberg.PrimitiveTypes.Int32, Required: false},
								{
									ID:       46,
									Name:     "extensions",
									Required: false,
									Type: &iceberg.MapType{
										KeyID:         47,
										KeyType:       iceberg.PrimitiveTypes.String,
										ValueID:       48,
										ValueType:     iceberg.PrimitiveTypes.String,
										ValueRequired: false,
									},
								},
							},
						},
					},
				},
			},
		},
	)
}

// RecordClusterProbe ensures <namespace>.icekube_clusters exists and appends
// the cluster's version and aggregated discovery snapshot.
func (s *Store) RecordClusterProbe(
	ctx context.Context,
	namespace string,
	owner string,
	probe *k8s.ClusterProbe,
	supported []string,
	skipped []string,
) error {
	ident := table.Identifier{namespace, ClustersTableName}
	iceSchema := ClustersTableSchema()

	tbl, err := s.EnsureTable(ctx, ident, iceSchema, true)
	if err != nil {
		return fmt.Errorf("ensure %s table: %w", ClustersTableName, err)
	}

	arrowSchema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
	if err != nil {
		return fmt.Errorf("convert clusters schema to arrow: %w", err)
	}

	rec := encodeClusterProbe(arrowSchema, owner, probe, supported, skipped)
	defer rec.Release()

	var lastErr error
	for attempt := 0; attempt < s.maxCommitAttempts; attempt++ {
		if attempt > 0 {
			tbl, err = s.cat.LoadTable(ctx, ident)
			if err != nil {
				return fmt.Errorf("reload %s table: %w", ClustersTableName, err)
			}
		}
		rdr, err := array.NewRecordReader(arrowSchema, []arrow.RecordBatch{rec})
		if err != nil {
			return fmt.Errorf("create cluster probe record reader: %w", err)
		}
		txn := tbl.NewTransaction()
		appendErr := txn.Append(ctx, rdr, iceberg.Properties{"icekube.cluster": probe.Cluster})
		rdr.Release()
		if appendErr != nil {
			return fmt.Errorf("stage cluster probe append: %w", appendErr)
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
	return fmt.Errorf("commit cluster probe after %d attempts: %w", s.maxCommitAttempts, lastErr)
}

func encodeClusterProbe(
	arrowSchema *arrow.Schema,
	owner string,
	probe *k8s.ClusterProbe,
	supported []string,
	skipped []string,
) arrow.RecordBatch {
	rb := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer rb.Release()

	rb.Field(0).(*array.StringBuilder).Append(probe.Cluster)
	rb.Field(1).(*array.TimestampBuilder).Append(arrow.Timestamp(probe.ProbedAt.UTC().UnixMicro()))
	rb.Field(2).(*array.StringBuilder).Append(owner)

	// version struct
	verB := rb.Field(3).(*array.StructBuilder)
	if probe.Version == nil {
		verB.AppendNull()
	} else {
		verB.Append(true)
		verB.FieldBuilder(0).(*array.StringBuilder).Append(probe.Version.Major)
		verB.FieldBuilder(1).(*array.StringBuilder).Append(probe.Version.Minor)
		verB.FieldBuilder(2).(*array.StringBuilder).Append(probe.Version.GitVersion)
		verB.FieldBuilder(3).(*array.StringBuilder).Append(probe.Version.GitCommit)
		verB.FieldBuilder(4).(*array.StringBuilder).Append(probe.Version.GitTreeState)
		verB.FieldBuilder(5).(*array.StringBuilder).Append(probe.Version.BuildDate)
		verB.FieldBuilder(6).(*array.StringBuilder).Append(probe.Version.GoVersion)
		verB.FieldBuilder(7).(*array.StringBuilder).Append(probe.Version.Compiler)
		verB.FieldBuilder(8).(*array.StringBuilder).Append(probe.Version.Platform)
	}

	// apiGroups list
	groupsB := rb.Field(4).(*array.ListBuilder)
	groupsB.Append(true)
	groupStructB := groupsB.ValueBuilder().(*array.StructBuilder)
	for _, gv := range probe.APIGroups {
		groupStructB.Append(true)
		groupStructB.FieldBuilder(0).(*array.StringBuilder).Append(gv.Group)
		groupStructB.FieldBuilder(1).(*array.StringBuilder).Append(gv.Version)

		resListB := groupStructB.FieldBuilder(2).(*array.ListBuilder)
		resListB.Append(true)
		resStructB := resListB.ValueBuilder().(*array.StructBuilder)
		for _, res := range gv.Resources {
			resStructB.Append(true)
			resStructB.FieldBuilder(0).(*array.StringBuilder).Append(res.Resource)
			resStructB.FieldBuilder(1).(*array.StringBuilder).Append(res.Kind)
			resStructB.FieldBuilder(2).(*array.BooleanBuilder).Append(res.Namespaced)

			verbsB := resStructB.FieldBuilder(3).(*array.ListBuilder)
			verbsB.Append(true)
			for _, v := range res.Verbs {
				verbsB.ValueBuilder().(*array.StringBuilder).Append(v)
			}

			shortB := resStructB.FieldBuilder(4).(*array.ListBuilder)
			shortB.Append(true)
			for _, sn := range res.ShortNames {
				shortB.ValueBuilder().(*array.StringBuilder).Append(sn)
			}
		}
	}

	// supportedResources list
	suppB := rb.Field(5).(*array.ListBuilder)
	suppB.Append(true)
	for _, s := range supported {
		suppB.ValueBuilder().(*array.StringBuilder).Append(s)
	}

	// skippedResources list
	skipB := rb.Field(6).(*array.ListBuilder)
	skipB.Append(true)
	for _, s := range skipped {
		skipB.ValueBuilder().(*array.StringBuilder).Append(s)
	}

	// namedCluster struct (full kubeconfig NamedCluster schema)
	ncB := rb.Field(7).(*array.StructBuilder)
	if probe.NamedCluster == nil {
		ncB.AppendNull()
	} else {
		ncB.Append(true)
		ncB.FieldBuilder(0).(*array.StringBuilder).Append(probe.NamedCluster.Name)
		clB := ncB.FieldBuilder(1).(*array.StructBuilder)
		c := probe.NamedCluster.Cluster
		if c == nil {
			clB.AppendNull()
		} else {
			clB.Append(true)
			clB.FieldBuilder(0).(*array.StringBuilder).Append(c.Server)
			clB.FieldBuilder(1).(*array.StringBuilder).Append(c.TLSServerName)
			clB.FieldBuilder(2).(*array.BooleanBuilder).Append(c.InsecureSkipTLSVerify)
			clB.FieldBuilder(3).(*array.StringBuilder).Append(c.CertificateAuthority)
			clB.FieldBuilder(4).(*array.StringBuilder).Append(string(c.CertificateAuthorityData))
			clB.FieldBuilder(5).(*array.StringBuilder).Append(c.ProxyURL)
			clB.FieldBuilder(6).(*array.BooleanBuilder).Append(c.DisableCompression)
			clB.FieldBuilder(7).(*array.Int32Builder).Append(c.MinConnectionPoolSize)

			extB := clB.FieldBuilder(8).(*array.MapBuilder)
			if len(c.Extensions) == 0 {
				extB.AppendNull()
			} else {
				extB.Append(true)
				keys := make([]string, 0, len(c.Extensions))
				for k := range c.Extensions {
					keys = append(keys, k)
				}
				slices.Sort(keys)
				kb := extB.KeyBuilder().(*array.StringBuilder)
				ib := extB.ItemBuilder().(*array.StringBuilder)
				for _, k := range keys {
					kb.Append(k)
					raw, _ := json.Marshal(c.Extensions[k])
					ib.Append(string(raw))
				}
			}
		}
	}

	for i := 8; i < arrowSchema.NumFields(); i++ {
		rb.Field(i).AppendNull()
	}

	return rb.NewRecordBatch()
}
