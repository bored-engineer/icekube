package icebergstore

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	_ "github.com/apache/iceberg-go/catalog/dynamodb"   // AWS DynamoDB catalog
	_ "github.com/apache/iceberg-go/catalog/glue"       // AWS Glue Data Catalog
	_ "github.com/apache/iceberg-go/catalog/rest/sigv4" // AWS Glue, S3 Tables
	_ "github.com/apache/iceberg-go/catalog/sql"
	iceio "github.com/apache/iceberg-go/io"
	_ "github.com/apache/iceberg-go/io/gocloud" // s3://, gs://, and abfss:// warehouses
	"github.com/apache/iceberg-go/table"
	"gocloud.dev/blob/azureblob"
	_ "modernc.org/sqlite"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/schema"
)

const (
	CheckpointPrefix = "icekube.checkpoint."

	// DefaultMaxCommitAttempts is how often a commit is tried if others conflict with it.
	DefaultMaxCommitAttempts = 5

	// ClusterPartitionIdentity partitions tables by identity(_icekube_cluster) (default).
	ClusterPartitionIdentity = -1
	// ClusterPartitionNone omits _icekube_cluster from the Iceberg partition spec.
	ClusterPartitionNone = 0
)

func resolveClusterBuckets(opts []int) int {
	if len(opts) > 0 {
		return opts[0]
	}
	return ClusterPartitionIdentity
}

// ErrFenced is returned when another worker pod has already advanced the
// checkpoint for a cluster during a rebalance overlap.
var ErrFenced = errors.New("cluster checkpoint advanced by another owner")

// Checkpoint is the per-cluster sync cursor stored atomically in Iceberg table properties.
type Checkpoint struct {
	// Retired forces a full list on return while retaining RV as a bound
	// on history that retention may have already removed.
	Retired      bool      `json:"retired,omitempty"`
	OpaqueMicros int64     `json:"opaque_micros,omitempty"`
	Generation   string    `json:"generation,omitempty"`
	RV           string    `json:"rv"`
	Owner        string    `json:"owner"`
	UpdatedAt    time.Time `json:"updated_at"`

	// RVOffset is added to the cluster's resourceVersions (including RV) to form
	// _icekube_rv. It is raised when they go backwards, i.e. the cluster was rebuilt under
	// the same name or its etcd restored, so that new rows supersede old ones.
	RVOffset int64 `json:"rv_offset,omitempty"`
	// ClusterUID identifies the cluster the checkpoint was taken from, if known.
	ClusterUID string `json:"cluster_uid,omitempty"`
}

// CheckpointKey returns the Iceberg table property key for a cluster's checkpoint.
func CheckpointKey(cluster string) string {
	return CheckpointPrefix + cluster
}

// Store manages Apache Iceberg table lifecycle, additive schema evolution,
// atomic data appends, and per-cluster checkpoint properties.
type Store struct {
	cat               catalog.Catalog
	maxCommitAttempts int
	commitTimeout     time.Duration
	tableProperties   func(table.Identifier) map[string]string
	turns             *sync.Map // table -> *turn
}

// Options configures a Store. Zero values select the defaults.
type Options struct {
	MaxCommitAttempts int
	CommitTimeout     time.Duration
	// TableProperties returns the properties that a table should have, if any.
	TableProperties func(table.Identifier) map[string]string
}

// Configure must be called before the store is used.
func (s *Store) Configure(opts Options) {
	if opts.MaxCommitAttempts > 0 {
		s.maxCommitAttempts = opts.MaxCommitAttempts
	}
	if opts.CommitTimeout > 0 {
		s.commitTimeout = opts.CommitTimeout
	}
	s.tableProperties = opts.TableProperties
}

// Load opens an Iceberg catalog using iceberg-go's catalog registry (REST, SQL, etc.).
func Load(ctx context.Context, name string, props map[string]string) (*Store, error) {
	p := make(iceberg.Properties, len(props))
	for k, v := range props {
		p[k] = v
	}
	allowAzureEndpoint(props)
	cat, err := catalog.Load(ctx, name, p)
	if err != nil {
		return nil, fmt.Errorf("load iceberg catalog %q: %w", name, err)
	}
	return NewStore(cat), nil
}

// allowAzureEndpoint permits the storage domain of the configuration, such as a private
// DNS zone. gocloud.dev otherwise only accepts those of the public Azure clouds. Endpoints
// that a catalog vends stay limited to those.
func allowAzureEndpoint(props map[string]string) {
	if endpoint := props[iceio.ADLSEndpoint]; endpoint != "" {
		azureblob.AllowedStorageDomains[strings.ToLower(endpoint)] = true
	}
}

// NewStore wraps an existing catalog.Catalog (useful for tests).
func NewStore(cat catalog.Catalog) *Store {
	return &Store{cat: cat, turns: new(sync.Map), maxCommitAttempts: DefaultMaxCommitAttempts, commitTimeout: DefaultCommitTimeout}
}

// Catalog returns the underlying Iceberg catalog.
func (s *Store) Catalog() catalog.Catalog {
	return s.cat
}

// EnsureTable creates the Iceberg table if missing, or evolves its schema
// additively via UnionByNameWith if candidateSchema introduces new fields.
func (s *Store) EnsureTable(ctx context.Context, ident table.Identifier, candidateSchema *iceberg.Schema, partitionByDay bool) (*table.Table, error) {
	return s.EnsureResourceTable(ctx, ident, candidateSchema, partitionByDay, "", "")
}

// IsNotFound reports whether err indicates that the target Iceberg table or its
// namespace does not exist yet.
func IsNotFound(err error) bool {
	return errors.Is(err, catalog.ErrNoSuchTable) || errors.Is(err, catalog.ErrNoSuchNamespace)
}

// EnsureResourceTable also checks the write mode before evolving a resource.
// Internal metadata tables use an empty mode. Optional clusterBuckets selects
// identity (-1, default), unpartitioned (0), or bucket(N, _icekube_cluster) (N > 0).
func (s *Store) EnsureResourceTable(ctx context.Context, ident table.Identifier, candidateSchema *iceberg.Schema, partitionByDay bool, mode, resourceID string, clusterBuckets ...int) (tbl *table.Table, err error) {
	if (mode == "") != (resourceID == "") {
		return nil, fmt.Errorf("resource tables require both a mode and a group/version/resource identity")
	}
	buckets := resolveClusterBuckets(clusterBuckets)
	t := s.turnOf(ident)
	checkEnsured := func() (*table.Table, bool) {
		recent := t.recent.get()
		if recent == nil {
			return nil, false
		}
		t.mu.Lock()
		same := t.ensuredSchema == candidateSchema &&
			t.ensuredUUID == recent.Metadata().TableUUID().String() &&
			t.ensuredMode == mode &&
			t.ensuredDay == partitionByDay &&
			t.ensuredBuckets == buckets &&
			t.ensuredResource == resourceID
		t.mu.Unlock()
		if !same {
			return nil, false
		}
		set, remove := s.propertyChanges(ident, recent.Properties())
		if len(set)+len(remove) != 0 {
			return nil, false
		}
		if bound, ok := s.cat.(*boundCatalog); !ok {
			return recent, true
		} else if bound.accepts(recent) {
			return table.New(ident, recent.Metadata(), recent.MetadataLocation(), recent.FS, bound), true
		}
		return nil, false
	}
	if cached, ok := checkEnsured(); ok {
		return cached, nil
	}
	// Usually there is nothing to change. Do not make all clusters queue up for that.
	if tbl, err = s.LoadTable(ctx, ident); err == nil {
		if _, changed, err := s.stageEvolution(tbl, candidateSchema, partitionByDay, buckets, mode, resourceID); err != nil || !changed {
			if err == nil {
				t.mu.Lock()
				t.ensuredSchema = candidateSchema
				t.ensuredUUID = tbl.Metadata().TableUUID().String()
				t.ensuredMode = mode
				t.ensuredDay = partitionByDay
				t.ensuredBuckets = buckets
				t.ensuredResource = resourceID
				t.mu.Unlock()
			}
			return tbl, err
		}
		s = s.Bind(tbl)
	} else if !IsNotFound(err) {
		return nil, fmt.Errorf("load table %v: %w", ident, err)
	}
	err = s.commitTurn(ctx, ident, func(ctx context.Context) error {
		// Another cluster may have created or evolved the table while we waited for the turn.
		if cached, ok := checkEnsured(); ok {
			tbl = cached
			return nil
		}
		tbl, err = s.ensureResourceTable(ctx, ident, candidateSchema, partitionByDay, buckets, mode, resourceID)
		if err == nil && tbl != nil {
			s.remember(tbl, time.Now())
			t.mu.Lock()
			t.ensuredSchema = candidateSchema
			t.ensuredUUID = tbl.Metadata().TableUUID().String()
			t.ensuredMode = mode
			t.ensuredDay = partitionByDay
			t.ensuredBuckets = buckets
			t.ensuredResource = resourceID
			t.mu.Unlock()
		}
		return err
	})
	return tbl, err
}

// stageEvolution stages the columns and properties that tbl lacks, if any.
func (s *Store) stageEvolution(tbl *table.Table, candidateSchema *iceberg.Schema, partitionByDay bool, clusterBuckets int, mode, resourceID string) (txn *table.Transaction, changed bool, err error) {
	ident := tbl.Identifier()
	if mode != "" {
		if err := ValidateResourceTable(tbl, mode, partitionByDay, resourceID, clusterBuckets); err != nil {
			return nil, false, err
		}
	}
	txn = tbl.NewTransaction()
	if err := txn.UpdateSchema(true, false).UnionByNameWith(candidateSchema).Commit(); err != nil {
		return nil, false, fmt.Errorf("stage schema evolution for %v: %w", ident, err)
	}
	staged, err := txn.StagedTable()
	if err != nil {
		return nil, false, fmt.Errorf("stage schema evolution for %v: %w", ident, err)
	}
	set, remove := s.propertyChanges(ident, tbl.Properties())
	if staged.Schema().Equals(tbl.Schema()) && len(set)+len(remove) == 0 {
		return txn, false, nil
	}
	return txn, true, s.stageProperties(tbl, txn)
}

// defaultResourceMetricsProperties disables Iceberg column metrics on deep
// Kubernetes spec/status fields (often 150-300+ leaf columns) and retains stats
// only on system and metadata columns used for pruning, sorting, and filtering.
// Caller-configured tableProperties override any of these defaults.
func defaultResourceMetricsProperties() iceberg.Properties {
	const prefix = table.MetricsModeColumnConfPrefix + "."
	return iceberg.Properties{
		table.DefaultWriteMetricsModeKey:       "none",
		prefix + schema.ColCluster:             "truncate(16)",
		prefix + schema.ColUID:                 "truncate(16)",
		prefix + schema.ColRV:                  "full",
		prefix + schema.ColOp:                  "truncate(16)",
		prefix + schema.ColSynthetic:           "full",
		prefix + schema.ColTS:                  "full",
		prefix + "metadata.namespace":          "truncate(16)",
		prefix + "metadata.name":               "truncate(16)",
		prefix + "metadata.creationTimestamp":  "full",
	}
}

func (s *Store) ensureResourceTable(ctx context.Context, ident table.Identifier, candidateSchema *iceberg.Schema, partitionByDay bool, clusterBuckets int, mode, resourceID string) (*table.Table, error) {
	props := iceberg.Properties{}
	if mode != "" {
		maps.Copy(props, defaultResourceMetricsProperties())
		props["icekube.mode"] = mode
		props["icekube.gvr"] = resourceID
	}
	set, _ := s.propertyChanges(ident, nil)
	maps.Copy(props, set)
	tbl, err := s.cat.LoadTable(ctx, ident)
	if IsNotFound(err) {
		// The namespace may exist although it cannot be created, e.g. for lack of
		// permission, so only report that error if the table cannot be created either.
		var nsErr error
		if len(ident) >= 2 {
			ns := ident[:len(ident)-1]
			if err := s.cat.CreateNamespace(ctx, ns, nil); err != nil && !errors.Is(err, catalog.ErrNamespaceAlreadyExists) {
				nsErr = fmt.Errorf("ensure namespace %v: %w", ns, err)
			}
		}
		spec := buildPartitionSpec(partitionByDay, clusterBuckets)
		tbl, err = s.cat.CreateTable(ctx, ident, candidateSchema, catalog.WithPartitionSpec(&spec), catalog.WithProperties(props))
		if err == nil {
			return tbl, nil
		}
		if errors.Is(err, catalog.ErrTableAlreadyExists) {
			tbl, err = s.cat.LoadTable(ctx, ident)
		}
		if err != nil {
			return nil, errors.Join(fmt.Errorf("create table %v: %w", ident, err), nsErr)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("load table %v: %w", ident, err)
	}

	// Pin even when another creator won the initial create race.
	s = s.Bind(tbl)
	tbl = table.New(ident, tbl.Metadata(), tbl.MetadataLocation(), tbl.FS, s.cat)
	// Evolve schema additively if candidateSchema has new fields, retrying OCC conflicts
	// when multiple clusters start up concurrently.
	var lastErr error
	for attempt := 0; attempt < s.maxCommitAttempts; attempt++ {
		if attempt > 0 {
			if err := waitToRetry(ctx, attempt); err != nil {
				return nil, err
			}
			tbl, err = s.cat.LoadTable(ctx, ident)
			if err != nil {
				return nil, fmt.Errorf("reload table %v for schema evolution: %w", ident, err)
			}
		}
		txn, changed, err := s.stageEvolution(tbl, candidateSchema, partitionByDay, clusterBuckets, mode, resourceID)
		if err != nil || !changed {
			return tbl, err
		}
		updated, err := txn.Commit(ctx)
		if err == nil {
			return updated, nil
		}
		lastErr = err
	}
	return nil, fmt.Errorf("commit schema evolution for %v after %d attempts: %w", ident, s.maxCommitAttempts, lastErr)
}

// ValidateResourceTable guards cursors and data against reuse across API resources.
func ValidateResourceTable(tbl *table.Table, mode string, day bool, resourceID string, clusterBuckets ...int) error {
	if stored := tbl.Properties()["icekube.gvr"]; resourceID == "" || stored != resourceID {
		return fmt.Errorf("table %v has icekube.gvr=%q, expected %q; choose a new tableName", tbl.Identifier(), stored, resourceID)
	}
	return ValidateTableMode(tbl, mode, day, clusterBuckets...)
}

// ValidateTableMode prevents accidental reuse of history as current state.
func ValidateTableMode(tbl *table.Table, mode string, day bool, clusterBuckets ...int) error {
	buckets := resolveClusterBuckets(clusterBuckets)
	stored := tbl.Properties()["icekube.mode"]
	if stored != mode || !tbl.Spec().Equals(buildPartitionSpec(day, buckets)) {
		return fmt.Errorf("table %v incompatible with mode=%s partitionByDay=%t clusterBuckets=%d, migrate to a new tableName", tbl.Identifier(), mode, day, buckets)
	}
	return nil
}

func buildPartitionSpec(partitionByDay bool, clusterBuckets int) iceberg.PartitionSpec {
	var fields []iceberg.PartitionField
	switch {
	case clusterBuckets < 0:
		fields = append(fields, iceberg.PartitionField{
			SourceIDs: []int{schema.FieldIDCluster},
			FieldID:   1000,
			Transform: iceberg.IdentityTransform{},
			Name:      schema.ColCluster,
		})
	case clusterBuckets > 0:
		fields = append(fields, iceberg.PartitionField{
			SourceIDs: []int{schema.FieldIDCluster},
			FieldID:   1000,
			Transform: iceberg.BucketTransform{NumBuckets: clusterBuckets},
			Name:      schema.ColCluster + "_bucket",
		})
	}
	if partitionByDay {
		fields = append(fields, iceberg.PartitionField{
			SourceIDs: []int{schema.FieldIDTS},
			FieldID:   1001,
			Transform: iceberg.DayTransform{},
			Name:      schema.ColTS + "_day",
		})
	}
	return iceberg.NewPartitionSpec(fields...)
}

// hasDayPartition reports whether spec contains a day(__synced_at) partition field.
func hasDayPartition(spec iceberg.PartitionSpec) bool {
	for _, f := range spec.Fields() {
		if _, ok := f.Transform.(iceberg.DayTransform); ok {
			return true
		}
	}
	return false
}

// ReadCheckpoint reads and decodes the per-cluster checkpoint from table properties.
// Returns (nil, nil) if no checkpoint exists yet for this cluster.
func ReadCheckpoint(tbl *table.Table, cluster string) (*Checkpoint, error) {
	raw, ok := tbl.Properties()[CheckpointKey(cluster)]
	if !ok || raw == "" {
		return nil, nil
	}
	var cp Checkpoint
	if err := json.Unmarshal([]byte(raw), &cp); err != nil {
		return nil, fmt.Errorf("unmarshal checkpoint for %q: %w", cluster, err)
	}
	return &cp, nil
}

// fencedCatalog is the catalog handle bound to a table for a checkpointed
// commit. iceberg-go resolves OCC conflicts inside Transaction.Commit by
// reloading the table through this handle and replaying the staged updates,
// which would silently overwrite a checkpoint advanced by another owner in the
// meantime. Re-validating the checkpoint on every reload closes that gap.
type fencedCatalog struct {
	table.CatalogIO
	check func(*table.Table) error
	head  *int64 // main snapshot ID of the last validated table metadata
}

func (c *fencedCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	tbl, err := c.CatalogIO.LoadTable(ctx, ident)
	if err != nil {
		return nil, err
	}
	if err := c.check(tbl); err != nil {
		return nil, err
	}
	c.head = snapshotID(tbl)
	return tbl, nil
}

// CommitTable additionally pins the main branch to the validated snapshot.
// Data commits already assert this, but property-only (bookmark) commits do not.
func (c *fencedCatalog) CommitTable(ctx context.Context, ident table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	pin := table.AssertRefSnapshotID(table.MainBranch, c.head)
	if !slices.ContainsFunc(reqs, func(r table.Requirement) bool { return r.GetType() == pin.GetType() }) {
		reqs = append(slices.Clone(reqs), pin)
	}
	return c.CatalogIO.CommitTable(ctx, ident, reqs, updates)
}

func snapshotID(tbl *table.Table) *int64 {
	snap := tbl.CurrentSnapshot()
	if snap == nil {
		return nil
	}
	return &snap.SnapshotID
}

// A property-only update would leave the main snapshot unchanged, allowing
// another writer to pass its snapshot assertion with an obsolete checkpoint.
// Publish an empty append when no data operation advanced the snapshot.
func advanceCheckpointSnapshot(ctx context.Context, tbl *table.Table, txn *table.Transaction, props iceberg.Properties) error {
	staged, err := txn.StagedTable()
	if err != nil {
		return err
	}
	if snap := staged.CurrentSnapshot(); snap != nil && (tbl.CurrentSnapshot() == nil || snap.SnapshotID != tbl.CurrentSnapshot().SnapshotID) {
		return nil
	}
	props = maps.Clone(props)
	props["icekube.operation"] = "checkpoint"
	return appendNothing(ctx, tbl, txn, props)
}

// AppendWithCheckpoint atomically appends Arrow RecordBatches (or none for a
// metadata-only bookmark update) and updates icekube.checkpoint.<cluster> in
// the same Iceberg transaction, retrying OCC conflicts with backoff and fencing.
func (s *Store) AppendWithCheckpoint(
	ctx context.Context,
	ident table.Identifier,
	cluster string,
	records []arrow.RecordBatch,
	expectedPrev *Checkpoint,
	next Checkpoint,
) (*table.Table, error) {
	if len(records) == 0 {
		return s.commitWithCheckpoint(ctx, ident, cluster, expectedPrev, next, nil, false)
	}
	return s.stageAndCommit(ctx, ident, cluster, records, nil, expectedPrev, next)
}

func isFenced(cur, expected *Checkpoint) bool {
	if cur == nil || expected == nil {
		return cur != expected
	}
	// UpdatedAt may be filled in by the store after the caller copies next.
	// The generation distinguishes renewals even if the cursor did not move.
	return cur.Generation != expected.Generation || cur.Owner != expected.Owner ||
		cur.Retired != expected.Retired || cur.RV != expected.RV || cur.RVOffset != expected.RVOffset ||
		cur.ClusterUID != expected.ClusterUID || cur.OpaqueMicros != expected.OpaqueMicros
}

// Supersedes reports whether row a is a later state of the same object than row
// b. Rows are ordered by (_icekube_rv, _icekube_ts), matching the <table>_current view: a
// stale-TTL or cluster-removal tombstone reuses the _icekube_rv of the object's last
// known row, so if the object turns out to still exist at that same _icekube_rv, the
// row re-adding it wins by its later _icekube_ts. In a complete tie DELETED wins, and
// SNAPSHOT, which describes the state before any event at that time, loses.
func Supersedes(aRV, aTS int64, aOp string, bRV, bTS int64, bOp string) bool {
	// Zero marks the switch to opaque versions for the rest of the stream.
	if aRV != bRV {
		if aRV == 0 || bRV == 0 {
			return aRV == 0
		}
		return aRV > bRV
	}
	if aTS != bTS {
		return aTS > bTS
	}
	return tieRank(aOp) > tieRank(bOp)
}

func tieRank(op string) int {
	switch op {
	case batch.OpDeleted:
		return 2
	case batch.OpSnapshot:
		return 0
	default:
		return 1
	}
}

// ClusterState is the latest known state of a cluster's objects in a table.
type ClusterState struct {
	tbl *table.Table // as it was scanned

	Live    map[string]int64 // UID -> latest _icekube_rv of objects whose latest row is not DELETED
	Deleted map[string]int64 // UID -> latest _icekube_rv of objects whose latest row is DELETED
	MaxRV   int64            // highest _icekube_rv of any row read
}

// ScanLiveUIDs returns the Live part of ScanClusterState.
func (s *Store) ScanLiveUIDs(ctx context.Context, ident table.Identifier, cluster string) (map[string]int64, error) {
	state, err := s.ScanClusterState(ctx, ident, cluster)
	if err != nil {
		return nil, err
	}
	return state.Live, nil
}

// ScanClusterState projects only (_icekube_uid, _icekube_rv, _icekube_op, _icekube_ts) for the given cluster
// from the Iceberg table and returns the latest state of every object. Used during
// resyncs to compute minimal diffs and synthesize DELETED tombstones for offline
// deletes. Rows before the cluster's latest daily snapshot are not read.
func (s *Store) ScanClusterState(ctx context.Context, ident table.Identifier, cluster string) (*ClusterState, error) {
	tbl, err := s.LoadTable(ctx, ident)
	if err != nil {
		return nil, fmt.Errorf("load table %v for live UID scan: %w", ident, err)
	}
	if tbl.CurrentSnapshot() == nil {
		return &ClusterState{tbl: tbl, Live: map[string]int64{}, Deleted: map[string]int64{}}, nil
	}

	var filter iceberg.BooleanExpression = iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster)
	if day, ok := SnapshotDay(tbl, cluster); ok {
		filter = iceberg.NewAnd(filter, iceberg.GreaterThanEqual(iceberg.Reference(schema.ColTS), day))
	}
	scan := tbl.Scan(
		table.WithRowFilter(filter),
		table.WithSelectedFields(schema.ColUID, schema.ColRV, schema.ColOp, schema.ColTS),
	)
	ctx, progress, stop := s.watchdog(ctx)
	defer stop()
	latest, err := LatestVersions(ctx, scan, progress)
	if err != nil {
		return nil, fmt.Errorf("scan live UIDs for %v cluster=%s: %w", ident, cluster, cmp.Or(stalled(ctx), err))
	}

	out := &ClusterState{tbl: tbl, Live: make(map[string]int64, len(latest)), Deleted: make(map[string]int64)}
	for uid, st := range latest {
		out.MaxRV = max(out.MaxRV, st.RV)
		if st.Op == batch.OpDeleted {
			out.Deleted[uid] = st.RV
		} else {
			out.Live[uid] = st.RV
		}
	}
	return out, nil
}

// UpsertWithCheckpoint atomically commits a micro-batch into a mode=upsert table
// using Iceberg V2 RowDelta: dataRecords (ADDED/MODIFIED rows) as new DataFiles
// and deleteUIDs (MODIFIED/DELETED keys) as Equality Delete files on (_icekube_cluster, _icekube_uid),
// alongside updating icekube.checkpoint.<cluster> in the same transaction.
func (s *Store) UpsertWithCheckpoint(
	ctx context.Context,
	ident table.Identifier,
	cluster string,
	dataRecords []arrow.RecordBatch,
	deleteUIDs []string,
	expectedPrev *Checkpoint,
	next Checkpoint,
) (*table.Table, error) {
	return s.stageAndCommit(ctx, ident, cluster, dataRecords, deleteUIDs, expectedPrev, next)
}

// stageAndCommit uploads the files once and before waiting for the turn to commit, so that
// uploads run at the same time and conflicts do not repeat them.
func (s *Store) stageAndCommit(
	ctx context.Context,
	ident table.Identifier,
	cluster string,
	records []arrow.RecordBatch,
	deleteUIDs []string,
	expectedPrev *Checkpoint,
	next Checkpoint,
) (*table.Table, error) {
	tbl, err := s.tableFor(ctx, ident, records)
	if err != nil {
		return nil, fmt.Errorf("load table %v: %w", ident, err)
	}
	stage := &Stage{store: s, tbl: tbl, minTS: math.MaxInt64}
	defer stage.Abort()
	for _, rec := range records {
		if err := stage.Write(ctx, rec); err != nil {
			return nil, err
		}
	}
	if err := stage.writeDeletes(ctx, cluster, deleteUIDs); err != nil {
		return nil, err
	}
	return stage.Commit(ctx, cluster, expectedPrev, next, false)
}

// DeleteCluster atomically deletes all rows for _icekube_cluster == cluster and its
// checkpoint from a mode=upsert table, retrying conflicts. It returns ErrFenced,
// deleting nothing, if the checkpoint changes meanwhile, i.e. the cluster is
// being synced again.
func (s *Store) DeleteCluster(ctx context.Context, ident table.Identifier, cluster string) error {
	tbl, err := s.LoadTable(ctx, ident)
	if err != nil {
		return err
	}
	return s.DeleteClusterAt(ctx, tbl, cluster)
}

// DeleteClusterAt uses the checkpoint that triggered cleanup. A fresh
// heartbeat between the staleness check and this call must veto deletion.
func (s *Store) DeleteClusterAt(ctx context.Context, observed *table.Table, cluster string) error {
	return s.commitTurn(ctx, observed.Identifier(), func(ctx context.Context) error {
		return s.deleteClusterAt(ctx, observed, cluster)
	})
}

func (s *Store) deleteClusterAt(ctx context.Context, observed *table.Table, cluster string) error {
	ident := observed.Identifier()
	key := CheckpointKey(cluster)
	expected := observed.Properties()[key]
	var lastErr error
	check := func(tbl *table.Table) error {
		if tbl.Metadata().TableUUID() != observed.Metadata().TableUUID() || tbl.Properties()[key] != expected {
			return fmt.Errorf("%w: cluster=%s changed while being deleted", ErrFenced, cluster)
		}
		return nil
	}
	for attempt := 0; attempt < s.maxCommitAttempts; attempt++ {
		if err := waitToRetry(ctx, attempt); err != nil {
			return err
		}
		loaded, err := s.cat.LoadTable(ctx, ident)
		if err != nil {
			return fmt.Errorf("load table %v: %w", ident, err)
		}
		_, hasCheckpoint := loaded.Properties()[key]
		if attempt > 0 && !hasCheckpoint && expected != "" {
			return nil // The previous attempt landed although it reported an error.
		} else if err := check(loaded); err != nil {
			return err
		}
		if loaded.CurrentSnapshot() == nil && !hasCheckpoint {
			return nil
		}
		tbl := table.New(ident, loaded.Metadata(), loaded.MetadataLocation(), loaded.FS,
			&fencedCatalog{CatalogIO: s.cat, check: check, head: snapshotID(loaded)})
		txn := tbl.NewTransaction()
		if loaded.CurrentSnapshot() != nil && loaded.Properties()["icekube.mode"] == "upsert" {
			if _, err := replaceCluster(ctx, tbl, txn, cluster, nil, iceberg.Properties{"icekube.cluster": cluster, "icekube.operation": "cluster_removed"}); err != nil {
				return err
			}
		} else if loaded.CurrentSnapshot() != nil {
			filter := iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster)
			if err := txn.Delete(ctx, filter, iceberg.Properties{"icekube.cluster": cluster, "icekube.operation": "cluster_removed"}); err != nil {
				return fmt.Errorf("stage cluster delete for %v: %w", ident, err)
			}
		}
		if hasCheckpoint {
			if err := advanceCheckpointSnapshot(ctx, tbl, txn, iceberg.Properties{"icekube.cluster": cluster}); err != nil {
				return err
			}
			if err := txn.RemoveProperties([]string{key}); err != nil {
				return fmt.Errorf("stage checkpoint removal for %v: %w", ident, err)
			}
		}
		_, err = txn.Commit(ctx)
		if err == nil || errors.Is(err, ErrFenced) {
			return err
		}
		lastErr = err
	}
	return fmt.Errorf("delete cluster %q from %v failed after %d attempts: %w", cluster, ident, s.maxCommitAttempts, lastErr)
}

func retainRecordsSeq(records []arrow.RecordBatch) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		for _, rec := range records {
			// WriteRecords releases each record it consumes; Retain so caller retains ownership.
			rec.Retain()
			if !yield(rec, nil) {
				return
			}
		}
	}
}

func buildEqualityDeleteRecord(cluster string, uids []string) arrow.RecordBatch {
	alloc := memory.DefaultAllocator
	eqSchema := arrow.NewSchema([]arrow.Field{
		{
			Name:     schema.ColCluster,
			Type:     arrow.BinaryTypes.String,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{fmt.Sprintf("%d", schema.FieldIDCluster)}),
		},
		{
			Name:     schema.ColUID,
			Type:     arrow.BinaryTypes.String,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{fmt.Sprintf("%d", schema.FieldIDUID)}),
		},
	}, nil)

	rb := array.NewRecordBuilder(alloc, eqSchema)
	defer rb.Release()
	cb := rb.Field(0).(*array.StringBuilder)
	ub := rb.Field(1).(*array.StringBuilder)
	for _, uid := range uids {
		cb.Append(cluster)
		ub.Append(uid)
	}
	return rb.NewRecordBatch()
}

func buildClusterEqualityDeleteRecord(clusters []string) arrow.RecordBatch {
	alloc := memory.DefaultAllocator
	eqSchema := arrow.NewSchema([]arrow.Field{
		{
			Name:     schema.ColCluster,
			Type:     arrow.BinaryTypes.String,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{fmt.Sprintf("%d", schema.FieldIDCluster)}),
		},
	}, nil)

	rb := array.NewRecordBuilder(alloc, eqSchema)
	defer rb.Release()
	cb := rb.Field(0).(*array.StringBuilder)
	for _, c := range clusters {
		cb.Append(c)
	}
	return rb.NewRecordBatch()
}

// Version identifies the winning row of a UID within a cluster.
type Version struct {
	RV int64
	TS int64
	Op string
}

// LatestVersions retains only ordering keys, never the Arrow payload buffers.
// The scan must cover a single cluster.
func LatestVersions(ctx context.Context, scan *table.Scan, progress func()) (map[string]Version, error) {
	sc, records, err := scan.ToArrowRecords(ctx)
	if err != nil {
		return nil, err
	}
	latest := make(map[string]Version)
	uidIdx := sc.FieldIndices(schema.ColUID)[0]
	rvIdx := sc.FieldIndices(schema.ColRV)[0]
	opIdx := sc.FieldIndices(schema.ColOp)[0]
	tsIdx := sc.FieldIndices(schema.ColTS)[0]
	for rec, err := range records {
		if progress != nil {
			progress()
		}
		if err != nil {
			return nil, err
		}
		uidArr := rec.Column(uidIdx).(*array.String)
		rvArr := rec.Column(rvIdx).(*array.Int64)
		opArr := rec.Column(opIdx).(*array.String)
		tsArr := rec.Column(tsIdx).(*array.Timestamp)
		for row := 0; row < uidArr.Len(); row++ {
			uid := uidArr.Value(row)
			rv := rvArr.Value(row)
			op := opArr.Value(row)
			ts := int64(tsArr.Value(row))
			prev, exists := latest[uid]
			if !exists || Supersedes(rv, ts, op, prev.RV, prev.TS, prev.Op) {
				// Arrow strings alias the record buffers released below.
				uid = strings.Clone(uid)
				latest[uid] = Version{RV: rv, TS: ts, Op: strings.Clone(op)}
			}
		}
		rec.Release()
	}

	return latest, ctx.Err()
}
