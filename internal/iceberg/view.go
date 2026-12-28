package icebergstore

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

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
// ordering each (_icekube_cluster, _icekube_uid) as in Supersedes and excluding deleted objects.
func CurrentStateSelectSQL(sourceTable table.Identifier, tblSchema *iceberg.Schema) string {
	return currentStateSelectSQL("ansi", sourceTable, tblSchema, 0)
}

var plainIdent = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// reservedWords are SQL keywords that at least one supported dialect does not
// accept as an unquoted column name.
var reservedWords = map[string]bool{}

func init() {
	for _, w := range strings.Fields(`all alter analyse analyze and anti any array as asc asymmetric authorization
		between both by case cast check collate column constraint create cross cube current_catalog current_date
		current_path current_role current_schema current_time current_timestamp current_user deallocate default
		deferrable delete desc describe distinct do drop else end escape except execute exists extract false
		fetch filter for foreign from full grant group grouping having in initially inner insert intersect into
		is join json_array json_exists json_object json_query json_table json_value lambda lateral leading left
		like limit listagg localtime localtimestamp minus natural normalize not null offset on only or order
		outer overlaps pivot placing prepare primary qualify recursive references returning right rollup select
		semi session_user show skip some summarize symmetric table then time to trailing trim true uescape
		union unique unknown unnest unpivot user using values variadic when where window with within`) {
		reservedWords[w] = true
	}
}

// quoteIdent quotes name for dialect if it cannot be used as is.
func quoteIdent(dialect, name string) string {
	if plainIdent.MatchString(name) && !reservedWords[strings.ToLower(name)] {
		return name
	}
	quote := `"`
	if dialect == "spark" {
		quote = "`"
	}
	return quote + strings.ReplaceAll(name, quote, quote+quote) + quote
}

// timestampLiteral returns micros as a literal with an explicit time zone, so that
// the session's zone does not matter.
func timestampLiteral(dialect string, micros int64) string {
	at := time.UnixMicro(micros).UTC().Format("2006-01-02 15:04:05")
	switch dialect {
	case "duckdb":
		return "TIMESTAMPTZ '" + at + "+00'" // TIMESTAMP would ignore the zone
	case "trino":
		return "TIMESTAMP '" + at + " +00:00'"
	default:
		return "TIMESTAMP '" + at + "+00:00'"
	}
}

// currentStateSelectSQL ignores rows before floor (see SnapshotFloor) unless it is
// 0. The constant lets every engine skip the partitions of earlier days.
func currentStateSelectSQL(dialect string, sourceTable table.Identifier, tblSchema *iceberg.Schema, floor int64) string {
	where := ""
	if floor != 0 {
		where = fmt.Sprintf("\n    WHERE %s >= %s", schema.ColTS, timestampLiteral(dialect, floor))
	}
	parts := make([]string, len(sourceTable))
	for i, part := range sourceTable {
		parts[i] = quoteIdent(dialect, part)
	}
	src := strings.Join(parts, ".")
	if tblSchema != nil {
		fields := tblSchema.Fields()
		if len(fields) > 0 {
			cols := make([]string, 0, len(fields))
			for _, f := range fields {
				cols = append(cols, quoteIdent(dialect, f.Name))
			}
			colList := strings.Join(cols, ", ")
			return fmt.Sprintf(`SELECT %s
FROM (
    SELECT %s,
           ROW_NUMBER() OVER (
               PARTITION BY %s, %s
               ORDER BY CASE WHEN %s = 0 THEN 1 ELSE 0 END DESC, %s DESC, %s DESC, CASE %s WHEN 'DELETED' THEN 2 WHEN 'SNAPSHOT' THEN 0 ELSE 1 END DESC
           ) AS _icekube_rn
    FROM %s%s
) t
WHERE _icekube_rn = 1 AND %s != 'DELETED'`,
				colList,
				colList,
				schema.ColCluster, schema.ColUID,
				schema.ColRV, schema.ColRV, schema.ColTS, schema.ColOp,
				src, where,
				schema.ColOp,
			)
		}
	}

	return fmt.Sprintf(`SELECT * EXCLUDE (_icekube_rn)
FROM (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY %s, %s
               ORDER BY CASE WHEN %s = 0 THEN 1 ELSE 0 END DESC, %s DESC, %s DESC, CASE %s WHEN 'DELETED' THEN 2 WHEN 'SNAPSHOT' THEN 0 ELSE 1 END DESC
           ) AS _icekube_rn
    FROM %s%s
)
WHERE _icekube_rn = 1 AND %s != 'DELETED'`,
		schema.ColCluster, schema.ColUID,
		schema.ColRV, schema.ColRV, schema.ColTS, schema.ColOp,
		src, where,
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
// when it no longer matches the table schema (e.g. after additive schema evolution) or
// newer daily snapshots allow it to skip more days.
// Views not created by icekube are left untouched. If the catalog does not
// implement catalog.ViewCatalog, it is a no-op.
func (s *Store) EnsureCurrentStateView(ctx context.Context, source *table.Table) error {
	sourceTable := source.Identifier()
	s = s.Bind(source)
	vc, ok := catalog.As[catalog.ViewCatalog](s.cat)
	if !ok {
		return nil
	}
	t := s.turnOf(sourceTable)
	uuid := source.Metadata().TableUUID().String()
	schemaID := source.Schema().ID
	floor, _ := SnapshotFloor(source)
	isFresh := func() bool {
		recent := t.recent.get()
		if recent == nil || recent.Metadata().TableUUID().String() != uuid {
			return false
		}
		t.mu.Lock()
		fresh := t.viewUUID == uuid && t.viewSchemaID == schemaID && t.viewFloor == floor && time.Since(t.viewAt) < maxTableAge
		t.mu.Unlock()
		return fresh
	}
	if isFresh() {
		return nil
	}
	t.viewMu.Lock()
	defer t.viewMu.Unlock()
	if isFresh() {
		return nil
	}
	err := s.limited(ctx, fmt.Sprintf("update of view %v", CurrentStateViewIdent(sourceTable)), func(ctx context.Context) error {
		return s.ensureCurrentStateView(ctx, vc, source, sourceTable)
	})
	if err == nil {
		t.mu.Lock()
		t.viewUUID = uuid
		t.viewSchemaID = schemaID
		t.viewFloor = floor
		t.viewAt = time.Now()
		t.mu.Unlock()
	}
	return err
}

func (s *Store) ensureCurrentStateView(ctx context.Context, vc catalog.ViewCatalog, source *table.Table, sourceTable table.Identifier) error {
	tbl, loadErr := s.cat.LoadTable(ctx, sourceTable)
	if loadErr != nil {
		return fmt.Errorf("load table %v for view: %w", sourceTable, loadErr)
	}
	tblSchema := tbl.Schema()
	floor, _ := SnapshotFloor(tbl)
	viewIdent := CurrentStateViewIdent(sourceTable)
	ver, err := currentStateViewVersion(1, tblSchema.ID, sourceTable, tblSchema, floor)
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
	// Streams for several clusters may evolve the table and refresh its view
	// concurrently. Always use the latest table schema, and check again afterwards,
	// so that a slower stream does not leave the view without newer columns.
	for attempt := 0; attempt < s.maxCommitAttempts; attempt++ {
		if attempt > 0 {
			tbl, loadErr = s.cat.LoadTable(ctx, sourceTable)
			if loadErr != nil {
				return fmt.Errorf("load table %v for view: %w", sourceTable, loadErr)
			}
		}
		latest := tbl.Schema()
		latestFloor, _ := SnapshotFloor(tbl)
		if attempt > 0 && err == nil && latest.Equals(tblSchema) && latestFloor == floor {
			return nil
		}
		tblSchema, floor = latest, latestFloor
		var updated bool
		updated, err = updateCurrentStateView(ctx, vc, updater, viewIdent, sourceTable, tblSchema, floor)
		if err == nil && !updated {
			return nil
		}
		if err != nil && !errors.Is(err, table.ErrCommitFailed) {
			return err
		}
	}
	return err
}

var viewDialects = []string{"ansi", "trino", "spark", "duckdb"}

func currentStateViewVersion(id int64, schemaID int, sourceTable table.Identifier, tblSchema *iceberg.Schema, floor int64) (*view.Version, error) {
	var defaultNS table.Identifier
	if len(sourceTable) >= 2 {
		defaultNS = sourceTable[:len(sourceTable)-1]
	}
	reprs := make([]view.Representation, 0, len(viewDialects))
	for _, dialect := range viewDialects {
		reprs = append(reprs, view.NewRepresentation(view.Representation{Dialect: dialect, SQL: currentStateSelectSQL(dialect, sourceTable, tblSchema, floor)}))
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
	floor int64,
) (bool, error) {
	existing, err := vc.LoadView(ctx, viewIdent)
	if err != nil {
		return false, fmt.Errorf("load view %v: %w", viewIdent, err)
	}
	cur := existing.CurrentVersion()
	sameSchema := existing.CurrentSchema().Equals(tblSchema)
	upToDate := sameSchema && len(cur.Representations) == len(viewDialects) && !slices.ContainsFunc(cur.Representations, func(r view.Representation) bool {
		return r.SQL != currentStateSelectSQL(r.Dialect, sourceTable, tblSchema, floor)
	})
	if upToDate || cur.Summary[viewEngineKey] != viewEngineName {
		return false, nil
	}

	var updates []view.Update
	schemaID := cur.SchemaID
	if !sameSchema {
		updates = append(updates, view.NewAddSchemaUpdate(tblSchema))
		schemaID = view.LastAddedID
	}
	nextID := cur.VersionID
	for _, v := range existing.Versions() {
		nextID = max(nextID, v.VersionID)
	}
	ver, err := currentStateViewVersion(nextID+1, schemaID, sourceTable, tblSchema, floor)
	if err != nil {
		return false, fmt.Errorf("build view version for %v: %w", viewIdent, err)
	}
	updates = append(updates, view.NewAddViewVersionUpdate(ver), view.NewSetCurrentVersionUpdate(view.LastAddedID))
	reqs := []view.Requirement{view.AssertViewUUID(existing.Metadata().ViewUUID())}
	if _, err := updater.UpdateView(ctx, viewIdent, reqs, updates); err != nil {
		return false, fmt.Errorf("update view %v: %w", viewIdent, err)
	}
	return true, nil
}
