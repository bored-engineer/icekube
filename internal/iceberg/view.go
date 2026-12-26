package icebergstore

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"

	"github.com/bored-engineer/icekube/internal/schema"
)

// CurrentStateViewIdent returns the default view identifier (<namespace>.<table>_current)
// corresponding to an append-only resource table.
func CurrentStateViewIdent(sourceTable table.Identifier) table.Identifier {
	out := make(table.Identifier, len(sourceTable))
	copy(out, sourceTable)
	if len(out) > 0 {
		out[len(out)-1] = out[len(out)-1] + "_current"
	}
	return out
}

// CurrentStateSelectSQL generates an ANSI-compatible SQL SELECT statement that
// projects the exact live state of an append-only icekube resource table,
// ordering each (__cluster, __uid) by numeric __rv DESC and excluding deleted objects.
func CurrentStateSelectSQL(sourceTable table.Identifier, tblSchema *iceberg.Schema) string {
	src := strings.Join(sourceTable, ".")
	if tblSchema != nil && len(tblSchema.Fields()) > 0 {
		cols := make([]string, 0, len(tblSchema.Fields()))
		for _, f := range tblSchema.Fields() {
			cols = append(cols, f.Name)
		}
		colList := strings.Join(cols, ", ")
		return fmt.Sprintf(`SELECT %s
FROM (
    SELECT %s,
           ROW_NUMBER() OVER (
               PARTITION BY %s, %s
               ORDER BY %s DESC
           ) AS _icekube_rn
    FROM %s
) t
WHERE _icekube_rn = 1 AND %s != 'DELETED'`,
			colList,
			colList,
			schema.ColCluster, schema.ColUID,
			schema.ColRV,
			src,
			schema.ColOp,
		)
	}

	return fmt.Sprintf(`SELECT * EXCLUDE (_icekube_rn)
FROM (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY %s, %s
               ORDER BY %s DESC
           ) AS _icekube_rn
    FROM %s
)
WHERE _icekube_rn = 1 AND %s != 'DELETED'`,
		schema.ColCluster, schema.ColUID,
		schema.ColRV,
		src,
		schema.ColOp,
	)
}

// CurrentStateViewSQL generates a full CREATE OR REPLACE VIEW DDL statement
// for an append-only icekube resource table.
func CurrentStateViewSQL(sourceTable table.Identifier, viewName string) string {
	src := strings.Join(sourceTable, ".")
	if viewName == "" {
		viewName = src + "_current"
	}
	return fmt.Sprintf("CREATE OR REPLACE VIEW %s AS\n%s;", viewName, CurrentStateSelectSQL(sourceTable, nil))
}

// EnsureCurrentStateView creates the matching Iceberg View (<namespace>.<table>_current)
// in the catalog if the catalog supports Iceberg Views and the view does not yet exist.
// If the catalog does not implement catalog.ViewCatalog, it is a no-op.
func (s *Store) EnsureCurrentStateView(ctx context.Context, sourceTable table.Identifier, tblSchema *iceberg.Schema) error {
	vc, ok := s.cat.(catalog.ViewCatalog)
	if !ok {
		return nil
	}

	viewIdent := CurrentStateViewIdent(sourceTable)
	var defaultNS table.Identifier
	if len(sourceTable) >= 2 {
		defaultNS = sourceTable[:len(sourceTable)-1]
	}

	selectSQL := CurrentStateSelectSQL(sourceTable, tblSchema)
	reprs := []view.Representation{
		view.NewRepresentation(view.Representation{Dialect: "ansi", SQL: selectSQL}),
		view.NewRepresentation(view.Representation{Dialect: "trino", SQL: selectSQL}),
		view.NewRepresentation(view.Representation{Dialect: "spark", SQL: selectSQL}),
		view.NewRepresentation(view.Representation{Dialect: "duckdb", SQL: selectSQL}),
	}

	ver, err := view.NewVersion(1, tblSchema.ID, reprs, defaultNS,
		view.WithVersionSummary(view.VersionSummary{
			"engine-name": "icekube",
		}),
	)
	if err != nil {
		return fmt.Errorf("build view version for %v: %w", viewIdent, err)
	}

	_, err = vc.CreateView(ctx, viewIdent, ver, tblSchema)
	if errors.Is(err, catalog.ErrViewAlreadyExists) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("create view %v: %w", viewIdent, err)
	}
	return nil
}
