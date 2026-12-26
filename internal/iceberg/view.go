package icebergstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
// ordering each (__cluster, __uid) by numeric __rv DESC (then __ts DESC) and excluding deleted objects.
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
               ORDER BY %s DESC, %s DESC
           ) AS _icekube_rn
    FROM %s
) t
WHERE _icekube_rn = 1 AND %s != 'DELETED'`,
			colList,
			colList,
			schema.ColCluster, schema.ColUID,
			schema.ColRV, schema.ColTS,
			src,
			schema.ColOp,
		)
	}

	return fmt.Sprintf(`SELECT * EXCLUDE (_icekube_rn)
FROM (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY %s, %s
               ORDER BY %s DESC, %s DESC
           ) AS _icekube_rn
    FROM %s
)
WHERE _icekube_rn = 1 AND %s != 'DELETED'`,
		schema.ColCluster, schema.ColUID,
		schema.ColRV, schema.ColTS,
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
// in the catalog if the catalog supports Iceberg Views, or replaces its definition
// when it no longer matches tblSchema (e.g. after additive schema evolution).
// Views not created by icekube are left untouched. If the catalog does not
// implement catalog.ViewCatalog, it is a no-op.
func (s *Store) EnsureCurrentStateView(ctx context.Context, sourceTable table.Identifier, tblSchema *iceberg.Schema) error {
	vc, ok := catalog.As[catalog.ViewCatalog](s.cat)
	if !ok {
		return nil
	}

	viewIdent := CurrentStateViewIdent(sourceTable)
	ver, err := currentStateViewVersion(1, tblSchema.ID, sourceTable, tblSchema)
	if err != nil {
		return fmt.Errorf("build view version for %v: %w", viewIdent, err)
	}
	_, err = vc.CreateView(ctx, viewIdent, ver, tblSchema)
	if err == nil {
		return nil
	}
	if !errors.Is(err, catalog.ErrViewAlreadyExists) {
		return fmt.Errorf("create view %v: %w", viewIdent, err)
	}

	updater, ok := catalog.As[catalog.UpdatableViewCatalog](s.cat)
	if !ok {
		return nil
	}
	// Streams for several clusters may refresh the same view concurrently.
	for attempt := 0; attempt < maxCommitRetries; attempt++ {
		if err = updateCurrentStateView(ctx, vc, updater, viewIdent, sourceTable, tblSchema); !errors.Is(err, table.ErrCommitFailed) {
			return err
		}
	}
	return err
}

func currentStateViewVersion(id int64, schemaID int, sourceTable table.Identifier, tblSchema *iceberg.Schema) (*view.Version, error) {
	var defaultNS table.Identifier
	if len(sourceTable) >= 2 {
		defaultNS = sourceTable[:len(sourceTable)-1]
	}
	selectSQL := CurrentStateSelectSQL(sourceTable, tblSchema)
	reprs := make([]view.Representation, 0, 4)
	for _, dialect := range []string{"ansi", "trino", "spark", "duckdb"} {
		reprs = append(reprs, view.NewRepresentation(view.Representation{Dialect: dialect, SQL: selectSQL}))
	}
	return view.NewVersion(id, schemaID, reprs, defaultNS,
		view.WithVersionSummary(view.VersionSummary{viewEngineKey: viewEngineName}),
	)
}

const (
	viewEngineKey  = "engine-name"
	viewEngineName = "icekube"
)

func updateCurrentStateView(
	ctx context.Context,
	vc catalog.ViewCatalog,
	updater catalog.UpdatableViewCatalog,
	viewIdent, sourceTable table.Identifier,
	tblSchema *iceberg.Schema,
) error {
	existing, err := vc.LoadView(ctx, viewIdent)
	if err != nil {
		return fmt.Errorf("load view %v: %w", viewIdent, err)
	}
	cur := existing.CurrentVersion()
	selectSQL := CurrentStateSelectSQL(sourceTable, tblSchema)
	upToDate := !slices.ContainsFunc(cur.Representations, func(r view.Representation) bool { return r.SQL != selectSQL })
	if upToDate || cur.Summary[viewEngineKey] != viewEngineName {
		return nil
	}

	var updates []view.Update
	schemaID := cur.SchemaID
	if !existing.CurrentSchema().Equals(tblSchema) {
		updates = append(updates, view.NewAddSchemaUpdate(tblSchema))
		schemaID = view.LastAddedID
	}
	nextID := cur.VersionID
	for _, v := range existing.Versions() {
		nextID = max(nextID, v.VersionID)
	}
	ver, err := currentStateViewVersion(nextID+1, schemaID, sourceTable, tblSchema)
	if err != nil {
		return fmt.Errorf("build view version for %v: %w", viewIdent, err)
	}
	updates = append(updates, view.NewAddViewVersionUpdate(ver), view.NewSetCurrentVersionUpdate(view.LastAddedID))
	reqs := []view.Requirement{view.AssertViewUUID(existing.Metadata().ViewUUID())}
	if _, err := updater.UpdateView(ctx, viewIdent, reqs, updates); err != nil {
		return fmt.Errorf("update view %v: %w", viewIdent, err)
	}
	return nil
}
