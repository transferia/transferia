package provider

import (
	"context"
	"strings"
	"sync"
	"time"

	gofrs_uuid "github.com/gofrs/uuid"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/errors"
	"github.com/transferia/transferia/pkg/errors/categories"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	provider_yt "github.com/transferia/transferia/pkg/providers/yt"
	"github.com/transferia/transferia/pkg/providers/yt/cypressmeta"
	"github.com/transferia/transferia/pkg/providers/yt/provider/dataobjects"
	yt_provider_schema "github.com/transferia/transferia/pkg/providers/yt/provider/schema"
	yt_table "github.com/transferia/transferia/pkg/providers/yt/provider/table"
	"github.com/transferia/transferia/pkg/providers/yt/yt_client"
	"github.com/transferia/transferia/pkg/stats"
	"go.ytsaurus.tech/library/go/core/log"
	ytschema "go.ytsaurus.tech/yt/go/schema"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
)

// mainTxTimeout is the timeout of the snapshot TX. It only holds a snapshot
// lock and never mutates data, so a relatively short timeout is fine — the
// TX is refreshed by every YT call inside BeginSnapshot/EndSnapshot window.
var mainTxTimeout = yson.Duration(10 * time.Minute)

// source implements abstract.Storage over a YT cluster: it enumerates tables
// under the configured cfg.GetPaths(), locks them in a snapshot TX, and
// serves rows through Skiff-based parallel readers.
type source struct {
	cfg            provider_yt.YtSourceModel
	yt             yt.Client
	tx             yt.Tx
	txID           yt.TxID
	logger         log.Logger
	metrics        *stats.SourceStats
	columnFilter   map[yt.NodeID][]string
	includeObjects []string

	// mu guards the transaction and all its cached metadata.
	mu            sync.Mutex
	nodes         cypressmeta.YtNodes           // listing cache, valid for one snapshot
	lockedSchemas map[yt.NodeID]ytschema.Schema // raw schemas before applying projections
	skippedPaths  map[string]struct{}           // skipped tables that existed in the snapshot
	partsMapping  map[string]int                // global shard budget: tableIDFor(node).Name -> shard count
	// The primary omits ColumnFilter from snapshot state when part payloads
	// already carry the column projection. Whole-table assignments have no
	// payload and still need the shared ColumnFilter on secondary workers.
	partitioned bool
	txOwned     bool // tx was started by this instance (main worker), not attached
}

// Compile-time assertions of the storage contracts this source satisfies.
var _ abstract.Storage = (*source)(nil)
var _ abstract.ShardingStorage = (*source)(nil)
var _ abstract.SnapshotableStorage = (*source)(nil)
var _ abstract.ShardingContextStorage = (*source)(nil)
var _ model.FilteredTableLister = (*source)(nil)

// NewSource constructs a v1 abstract.Storage-compatible source.
//
// The include argument carries the transfer include objects
// (DataObjects.IncludeObjects): each entry is a YPath with an optional
// #columns selector understood by ypath.Parse. They double as the listing
// roots for table discovery, so TableID names stay relative to the paths
// the user configured.
func NewSource(logger log.Logger, registry core_metrics.Registry, cfg provider_yt.YtSourceModel, include []string) (*source, error) {
	// YT can send large error trailers while streaming a table partition.
	ytc, err := yt_client.FromConnParams(cfg, logger, yt_client.WithReadBufferSize(64<<10))
	if err != nil {
		return nil, xerrors.Errorf("unable to create yt client: %w", err)
	}

	//nolint:exhaustivestruct
	return &source{
		cfg:            cfg,
		yt:             ytc,
		tx:             nil,
		txID:           yt.TxID(gofrs_uuid.Nil),
		logger:         logger,
		metrics:        stats.NewSourceStats(registry),
		includeObjects: include,
	}, nil
}

// buildColumnFilter resolves each user-supplied YPath to a NodeID and stores
// the column selector attached to that path. Built lazily by listTables on the
// first listing, so storage construction makes no YT calls and include-path
// errors surface during listing — matching the legacy flow. Column-selector
// state is used purely as a hint, so a slightly stale NodeID lookup is
// acceptable.
func buildColumnFilter(client yt.Client, include []string) (map[yt.NodeID][]string, error) {
	res := make(map[yt.NodeID][]string)

	for _, object := range include {
		yp, err := ypath.Parse(object)
		if err != nil {
			return nil, xerrors.Errorf("cannot parse input ypath %s: %w", object, err)
		}
		var nodeID yt.NodeID
		if err := client.GetNode(context.Background(), yp.YPath().Attr("id"), &nodeID, nil); err != nil {
			return nil, xerrors.Errorf("cannot get node id for table %s: %w", object, err)
		}
		res[nodeID] = yp.Columns
	}
	return res, nil
}

// --- abstract.Storage ---

func (s *source) Close() {
	_ = s.EndSnapshot(context.Background())
}

func (s *source) Ping() error {
	return nil
}

func (s *source) TableSchema(ctx context.Context, table abstract.TableDescription) (*abstract.TableSchema, error) {
	part, err := assignedPart(table)
	if err != nil {
		return nil, xerrors.Errorf("unable to resolve schema for YT part: %w", err)
	}
	if part != nil {
		tbl, err := s.resolveLockedTable(ctx, part.TxID(), part.NodeID(), part.Name(), part.Columns())
		if err != nil {
			return nil, xerrors.Errorf("unable to load assigned YT table schema: %w", err)
		}
		schema, err := tbl.ToOldTable()
		if err != nil {
			return nil, xerrors.Errorf("unable to convert assigned YT schema: %w", err)
		}
		return schema, nil
	}
	node, err := s.resolveTable(ctx, table.ID())
	if err != nil {
		return nil, xerrors.Errorf("unable to resolve table %s: %w", table.Fqtn(), err)
	}
	return s.loadTableSchema(ctx, node)
}

func (s *source) TableList(includeFilter abstract.IncludeTableList) (abstract.TableMap, error) {
	ctx := context.Background()
	tables, err := s.listTables(ctx)
	if err != nil {
		return nil, xerrors.Errorf("unable to list tables: %w", err)
	}

	tables, err = uniqueTableIDs(tables)
	if err != nil {
		return nil, xerrors.Errorf("unable to list tables: %w", err)
	}

	res := make(abstract.TableMap, len(tables))
	for _, t := range tables {
		tid := tableIDFor(t)
		sch, err := s.loadTableSchema(ctx, t)
		if err != nil {
			return nil, xerrors.Errorf("unable to load yt schema for %s: %w", t.OriginalPath(), err)
		}
		res[tid] = abstract.TableInfo{
			EtaRow: uint64(t.RowCount),
			IsView: false,
			Schema: sch,
		}
	}

	return model.FilteredMap(res, includeFilter), nil
}

// FilteredTableList implements model.FilteredTableLister. It lists YT nodes and
// filters by include directives in a single pass. When include objects are set
// they are used as the listing paths (more efficient than listing all source
// paths). Directory-style includes match all tables underneath via prefix
// comparison on OriginalPath.
func (s *source) FilteredTableList(transfer *model.Transfer) (abstract.TableMap, error) {
	ctx := context.Background()

	var includeObjects []string
	if transfer.DataObjects != nil {
		includeObjects = transfer.DataObjects.IncludeObjects
	}

	// Listing goes through listTables: it opens/attaches the snapshot TX,
	// fills in NodeIDs via snapshot locks and caches the result, so schema
	// reads below apply the column filter (P1#3) and the listing happens
	// exactly once per snapshot (P1#7).
	nodes, err := s.listTables(ctx)
	if err != nil {
		return nil, xerrors.Errorf("unable to list yt nodes: %w", err)
	}

	filtered, err := s.filterByIncludes(ctx, nodes, includeObjects)
	if err != nil {
		return nil, err
	}

	// Collision detection runs on the include-filtered set: an include that
	// selects only one of two same-named tables must not fail the snapshot.
	filtered, err = uniqueTableIDs(filtered)
	if err != nil {
		return nil, xerrors.Errorf("unable to list yt nodes: %w", err)
	}

	res := make(abstract.TableMap, len(filtered))
	for _, node := range filtered {
		tid := tableIDFor(node)
		sch, err := s.loadTableSchema(ctx, node)
		if err != nil {
			return nil, xerrors.Errorf("unable to load yt schema for %s: %w", node.OriginalPath(), err)
		}
		res[tid] = abstract.TableInfo{
			EtaRow: uint64(node.RowCount),
			IsView: false,
			Schema: sch,
		}
	}
	return res, nil
}

// filterByIncludes returns nodes whose OriginalPath matches at least one
// include object (exact or prefix match for directories). Every include
// object must match at least one node; an error is returned otherwise.
//
// Nodes are iterated in listing order so that for overlapping roots the first
// occurrence wins — the same winner uniqueTableIDs used to pick.
func (s *source) filterByIncludes(ctx context.Context, nodes cypressmeta.YtNodes, includeObjects []string) (cypressmeta.YtNodes, error) {
	if len(includeObjects) == 0 {
		return nodes, nil
	}

	type includePath struct {
		path   string
		prefix string
	}
	cleanPaths := make(map[string]includePath, len(includeObjects))
	for _, obj := range includeObjects {
		cleanPath := obj
		if yp, err := ypath.Parse(obj); err == nil {
			cleanPath = yp.YPath().String()
		}
		cleanPaths[obj] = includePath{path: cleanPath, prefix: cleanPath + "/"}
	}
	found := make(map[string]bool, len(includeObjects))
	markFound := func(path string) bool {
		matched := false
		for obj, cleanPath := range cleanPaths {
			if path == cleanPath.path || strings.HasPrefix(path, cleanPath.prefix) {
				found[obj] = true
				matched = true
			}
		}
		return matched
	}

	// A deliberately skipped table still satisfies an explicit include. Use
	// the snapshot listing even if its live path has since been removed.
	s.mu.Lock()
	for path := range s.skippedPaths {
		markFound(path)
	}
	s.mu.Unlock()
	seen := make(map[string]bool)
	var filtered cypressmeta.YtNodes
	for _, node := range nodes {
		path := node.OriginalPath()
		if seen[path] || !markFound(path) {
			continue
		}
		seen[path] = true
		filtered = append(filtered, node)
	}
	for _, obj := range includeObjects {
		if found[obj] {
			continue
		}
		// Distinguish "object does not exist" (fail, like the trunk listing did)
		// from "object exists but has no tables under it" (skip silently —
		// the legacy filter contributed nothing for such includes).
		objPath := cleanPaths[obj].path
		var nodeID yt.NodeID
		if err := s.yt.GetNode(ctx, ypath.Path(objPath).Attr("id"), &nodeID, nil); err != nil {
			return nil, errors.CategorizedErrorf(categories.Source, "object: %s not found in source: %w", obj, err)
		}
	}
	return filtered, nil
}

// loadTableSchema uses the same projection and virtual columns as the part reader.
func (s *source) loadTableSchema(ctx context.Context, t *cypressmeta.YtNodeMeta) (*abstract.TableSchema, error) {
	idxCol := s.cfg.GetRowIdxColumn()
	if t.NodeID != nil {
		yttable, err := s.resolveLockedTable(ctx, s.txID, *t.NodeID, t.Name, s.columnsFor(*t.NodeID))
		if err != nil {
			return nil, xerrors.Errorf("failed to resolveYtTable: %w", err)
		}
		tbl, err := yttable.ToOldTable()
		if err != nil {
			return nil, xerrors.Errorf("unable to convert table to old format: %w", err)
		}
		return tbl, nil
	}
	yttable, err := resolveYtTableByPath(ctx, s.yt, s.txID, ypath.Path(t.OriginalPath()), t.Name, nil, idxCol)
	if err != nil {
		return nil, xerrors.Errorf("failed to resolveYtTableByPath: %w", err)
	}
	tbl, err := yttable.ToOldTable()
	if err != nil {
		return nil, xerrors.Errorf("unable to convert table to old format: %w", err)
	}
	return tbl, nil
}

// tableIDFor returns a TableID for the given node. Name is the node path
// relative to its listing root — the source path or include object the user
// configured — which is exactly what cypressmeta.ListNodes stores in
// YtNodeMeta.Name. Namespace is always empty, matching the abstract2 canon
// behaviour.
func tableIDFor(t *cypressmeta.YtNodeMeta) abstract.TableID {
	return abstract.TableID{Namespace: "", Name: t.Name}
}

// columnsFor returns the column projection recorded for a node. The filter
// map is built lazily by listTables (or received via SetShardingContext), so
// access goes through the instance lock.
func (s *source) columnsFor(nodeID yt.NodeID) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.columnFilter[nodeID]
}

func (s *source) partitionColumns(ctx context.Context, node *cypressmeta.YtNodeMeta) ([]string, error) {
	if node.NodeID == nil {
		return nil, xerrors.Errorf("table %s is not locked", node.Name)
	}
	includeCols := s.columnsFor(*node.NodeID)
	s.mu.Lock()
	txID := s.txID
	s.mu.Unlock()
	tbl, err := s.resolveLockedTable(ctx, txID, *node.NodeID, node.Name, includeCols)
	if err != nil {
		return nil, err
	}
	return readColumnProjection(tbl, s.cfg.GetRowIdxColumn(), len(includeCols) > 0), nil
}

// uniqueTableIDs dedups the same table listed twice under overlapping roots
// (e.g. a source path and its parent directory) — the first occurrence of an
// OriginalPath wins. Two DIFFERENT tables resolving to the same TableID are
// still rejected: such a configuration would silently overwrite one of them
// on the destination.
func uniqueTableIDs(nodes cypressmeta.YtNodes) (cypressmeta.YtNodes, error) {
	res := make(cypressmeta.YtNodes, 0, len(nodes))
	seen := make(map[abstract.TableID]*cypressmeta.YtNodeMeta, len(nodes))
	seenPath := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		path := node.OriginalPath()
		if seenPath[path] {
			continue
		}
		seenPath[path] = true
		tid := tableIDFor(node)
		if prev, ok := seen[tid]; ok {
			return nil, coded.Errorf(
				error_codes.YTTableNameCollision,
				"table name collision: %q and %q both resolve to %q; "+
					"tables with identical relative names under different roots are not supported",
				prev.OriginalPath(), node.OriginalPath(), tid.Name)
		}
		seen[tid] = node
		res = append(res, node)
	}
	return res, nil
}

// cachedTableSchema returns the raw schema cached by node ID for this snapshot.
// Hold the lock during fetch to avoid duplicate schema requests on concurrent misses.
// This can delay another part's setup; row streaming does not use this lock.
func (s *source) cachedTableSchema(ctx context.Context, txID yt.TxID, nodeID yt.NodeID, name string) (ytschema.Schema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return ytschema.Schema{}, xerrors.Errorf("unable to get table %s schema: %w", name, err)
	}
	if raw, ok := s.lockedSchemas[nodeID]; ok {
		return raw, nil
	}

	var raw ytschema.Schema
	if err := s.yt.GetNode(ctx, nodeID.YPath().Attr("schema"), &raw, &yt.GetNodeOptions{
		TransactionOptions: &yt.TransactionOptions{TransactionID: txID},
	}); err != nil {
		return ytschema.Schema{}, xerrors.Errorf("unable to get table %s (%s) schema: %w", name, nodeID.String(), err)
	}
	if s.lockedSchemas == nil {
		s.lockedSchemas = make(map[yt.NodeID]ytschema.Schema)
	}
	s.lockedSchemas[nodeID] = raw
	return raw, nil
}

// resolveLockedTable applies each part's projection to the shared raw schema.
func (s *source) resolveLockedTable(ctx context.Context, txID yt.TxID, nodeID yt.NodeID, name string, columns []string) (yt_table.YtTable, error) {
	raw, err := s.cachedTableSchema(ctx, txID, nodeID, name)
	if err != nil {
		return nil, xerrors.Errorf("unable to resolve locked schema for table %s: %w", name, err)
	}
	tbl, err := yt_provider_schema.FromRawSchema(name, raw, columns)
	if err != nil {
		return nil, xerrors.Errorf("unable to apply schema projection for table %s: %w", name, err)
	}
	if idxCol := s.cfg.GetRowIdxColumn(); idxCol != "" {
		yt_provider_schema.AddRowIdxColumn(tbl, idxCol)
	}
	return tbl, nil
}

// resolveYtTableByPath supports callers without a locked node.
func resolveYtTableByPath(ctx context.Context, ytc yt.Client, txID yt.TxID, path ypath.Path,
	name string, includeCols []string, idxCol string,
) (yt_table.YtTable, error) {
	var sch ytschema.Schema
	var opts *yt.GetNodeOptions
	if txID != (yt.TxID{}) {
		opts = &yt.GetNodeOptions{TransactionOptions: &yt.TransactionOptions{TransactionID: txID}}
	}
	if err := ytc.GetNode(ctx, path.Attr("schema"), &sch, opts); err != nil {
		return nil, xerrors.Errorf("unable to fetch schema attr for %s: %w", path.String(), err)
	}
	tbl, err := yt_provider_schema.FromRawSchema(name, sch, includeCols)
	if err != nil {
		return nil, err
	}
	if idxCol != "" {
		yt_provider_schema.AddRowIdxColumn(tbl, idxCol)
	}
	return tbl, nil
}

func (s *source) LoadTable(ctx context.Context, table abstract.TableDescription, pusher abstract.Pusher) error {
	part, err := s.tableDescriptionToPart(ctx, table)
	if err != nil {
		return xerrors.Errorf("unable to build part for %s: %w", table.Fqtn(), err)
	}
	tbl, err := s.resolveLockedTable(ctx, part.TxID(), part.NodeID(), part.Name(), part.Columns())
	if err != nil {
		return xerrors.Errorf("error loading table schema: %w", err)
	}
	snap := NewSnapshotSource(s.cfg, s.yt, part, s.logger, s.metrics)
	// Pass the full TableDescription so the batch's ChangeItem.{Schema, Table, PartID}
	// mirror what MakeInitTableLoad in load_snapshot.go emits — the async CH sink
	// keys its part map by TablePartID{TableID, PartID}, so a mismatch on any of
	// those fields makes the pushed rows fail to correlate with the registered part.
	return snap.loadPart(ctx, table, tbl, pusher)
}

func (s *source) ExactTableRowsCount(tid abstract.TableID) (uint64, error) {
	node, err := s.resolveTable(context.Background(), tid)
	if err != nil {
		return 0, xerrors.Errorf("unable to resolve table %s: %w", tid.Fqtn(), err)
	}
	return uint64(node.RowCount), nil
}

func (s *source) EstimateTableRowsCount(tid abstract.TableID) (uint64, error) {
	return s.ExactTableRowsCount(tid)
}

func (s *source) TableExists(tid abstract.TableID) (bool, error) {
	tables, err := s.listTables(context.Background())
	if err != nil {
		return false, xerrors.Errorf("unable to list tables: %w", err)
	}
	for _, t := range tables {
		if tableIDFor(t) == tid {
			return true, nil
		}
	}
	return false, nil
}

// --- abstract.SnapshotableStorage ---

func (s *source) BeginSnapshot(ctx context.Context, _ ...abstract.TableDescription) error {
	// Idempotent: listTables may have already opened the TX via ensureTx
	// (e.g. from FilteredTableList), so a second call must not leak another TX.
	return s.ensureTx(ctx)
}

// ensureTx opens the snapshot TX on first use. Called from listTables, so any
// listing (preflight TableList, FTL, ShardTable, resolveTable) automatically
// holds a snapshot lock from that point on — matching the legacy behaviour
// where the main worker kept the TX open for the whole snapshot. The yt
// client pings the handle in the background (see yt-go internal.Pinger), so
// the lease survives long snapshot windows even when this worker makes no
// further YT calls.
func (s *source) ensureTx(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tx != nil {
		return nil
	}
	tx, err := s.yt.BeginTx(ctx, &yt.StartTxOptions{Timeout: &mainTxTimeout})
	if err != nil {
		return xerrors.Errorf("error starting snapshot TX: %w", err)
	}
	s.tx = tx
	s.txID = tx.ID()
	s.txOwned = true
	s.partitioned = false
	return nil
}

func (s *source) EndSnapshot(ctx context.Context) error {
	// Since the only goal of TX is to hold snapshot lock and no data
	// modification should happen, it is safe to ignore any errors; the TX
	// may be already aborted or will be aborted by YT after the transfer ends.
	s.mu.Lock()
	defer s.mu.Unlock()
	// Aborting an attached handle would abort the primary's shared TX.
	// Its pinger exits when the primary ends that transaction.
	if s.tx != nil && s.txOwned {
		if err := s.tx.Abort(); err != nil {
			s.logger.Warn("Error aborting YT snapshot TX", log.Error(err))
		}
	}
	s.tx = nil
	s.txOwned = false
	s.nodes = nil
	s.lockedSchemas = nil
	s.columnFilter = nil
	s.skippedPaths = nil
	s.partsMapping = nil
	return nil
}

// --- abstract.ShardingStorage ---

// ShardTable takes a single table description (typically produced by
// TableList) and expands it into YT SDK table partitions. The partition
// descriptions carry row ranges in Filter and a JSON snapshot descriptor in Payload.
//
// The global shard budget is computed once per snapshot across all tables,
// so a single table's part count depends on the whole listing and the desired
// part size.
func (s *source) ShardTable(ctx context.Context, table abstract.TableDescription) ([]abstract.TableDescription, error) {
	// listTables opens the snapshot TX via ensureTx (or uses the TX attached
	// by SetShardingContext) and returns the cached listing.
	tables, err := s.listTables(ctx)
	if err != nil {
		return nil, xerrors.Errorf("unable to list tables: %w", err)
	}
	var target *cypressmeta.YtNodeMeta
	for _, t := range tables {
		if tableIDFor(t).Name == table.Name {
			target = t
			break
		}
	}
	if target == nil {
		return nil, xerrors.Errorf("table %s not found in configured paths", table.Name)
	}
	if target.NodeID == nil {
		return nil, xerrors.Errorf("table %s is not locked; ShardTable requires an active snapshot", table.Name)
	}
	s.mu.Lock()
	tx, txID := s.tx, s.txID
	s.mu.Unlock()
	if target.RowCount == 0 {
		// The worker needs the locked schema and projection even for an empty part.
		part := dataobjects.NewPart(table.Name, *target.NodeID, nil, 0, nil, txID)
		part.SetColumns(s.columnsFor(*target.NodeID))
		description, err := part.ToTablePart()
		if err != nil {
			return nil, xerrors.Errorf("unable to describe empty YT table %s: %w", table.Name, err)
		}
		return []abstract.TableDescription{*description}, nil
	}

	shards := 0
	s.mu.Lock()
	if s.partsMapping == nil {
		mapping, err := dataobjects.ComputePartsMapping(tables, s.cfg, s.logger)
		if err != nil {
			s.mu.Unlock()
			return nil, xerrors.Errorf("unable to compute parts mapping: %w", err)
		}
		s.partsMapping = make(map[string]int, len(mapping))
		for i, t := range tables {
			s.partsMapping[tableIDFor(t).Name] = mapping[i]
		}
	}
	shards = s.partsMapping[table.Name]
	s.mu.Unlock()
	if shards == 0 {
		// ComputePartsMapping reserves a slot for every table. Returning a
		// NonShardableError here would put a raw table in a descriptor queue.
		return nil, xerrors.Errorf("missing shard allocation for YT table %s", table.Name)
	}

	columns, err := s.partitionColumns(ctx, target)
	if err != nil {
		return nil, xerrors.Errorf("unable to resolve partition columns for table %s: %w", table.Name, err)
	}
	parts, err := dataobjects.BuildPartsForTable(ctx, tx, txID, target, shards, s.cfg.GetDesiredPartSizeBytes(), columns, s.columnsFor(*target.NodeID))
	if err != nil {
		return nil, xerrors.Errorf("unable to build parts for table %s: %w", table.Name, err)
	}
	s.mu.Lock()
	s.partitioned = true
	s.mu.Unlock()
	return parts, nil
}

// --- abstract.ShardingContextStorage ---

// SnapshotState is the on-wire form of the sharding context passed from the
// main worker to secondary workers so they can attach to the same snapshot TX
// and see the same column projections.
type SnapshotState struct {
	TxID         yt.TxID                `yson:"tx_id"`
	ColumnFilter map[yt.NodeID][]string `yson:"column_filter,omitempty"`
}

func (s *source) ShardingContext() ([]byte, error) {
	s.mu.Lock()
	state := &SnapshotState{
		TxID:         s.txID,
		ColumnFilter: nil,
	}
	if !s.partitioned {
		state.ColumnFilter = s.columnFilter
	}
	s.mu.Unlock()
	ysonctx, err := yson.Marshal(state)
	if err != nil {
		return nil, xerrors.Errorf("unable to marshal yt config: %w", err)
	}
	return ysonctx, nil
}

func (s *source) SetShardingContext(shardedState []byte) error {
	res := new(SnapshotState)
	if err := yson.Unmarshal(shardedState, res); err != nil {
		return xerrors.Errorf("unable to unmarshal sharding state for yt: %w", err)
	}
	if res.TxID == (yt.TxID{}) {
		return xerrors.New("empty tx id in yt sharding state")
	}

	// Secondary workers never call BeginSnapshot themselves: they must attach
	// to the main worker's snapshot TX so locks and reads stay on the same
	// snapshot. AutoPingable keeps the TX alive for the duration of the load.
	//
	// The handle is attached with a never-cancelled context and must never be
	// aborted or detached: aborting any handle aborts the shared master TX,
	// and cancelling the attach context triggers a background abort in the yt
	// client. The auto-ping goroutine exits by itself once the main worker
	// finishes the TX in EndSnapshot.
	tx, err := s.yt.AttachTx(context.Background(), res.TxID, &yt.AttachTxOptions{AutoPingable: true})
	if err != nil {
		return xerrors.Errorf("unable to attach to snapshot tx: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	// If a listing raced ahead of SetShardingContext, ensureTx opened a local
	// TX. Drop it: this worker must read through the shared snapshot TX only,
	// and aborting the attached handle would kill the master TX.
	if s.txOwned && s.tx != nil {
		if err := s.tx.Abort(); err != nil {
			s.logger.Warn("Error aborting locally-started snapshot TX in SetShardingContext", log.Error(err))
		}
		s.txOwned = false
	}
	s.tx = tx
	s.txID = res.TxID
	s.columnFilter = res.ColumnFilter
	s.nodes = nil
	s.lockedSchemas = nil
	s.skippedPaths = nil
	s.partsMapping = nil
	return nil
}

// --- internal helpers ---

// listPaths returns the roots used for listing tables: the include objects
// when present, otherwise the configured source paths. YtNodeMeta.Name (and
// therefore TableID.Name) is relative to these roots, so every listing in
// this source must use the same set — otherwise lookups like ShardTable or
// resolveTable cannot find tables whose names came from another root.
//
// Unlike the legacy flow, include objects outside cfg.GetPaths() are NOT
// rejected here ("unable to find %s in source"): includes double as the
// listing roots, so anything outside the configured paths is simply listed
// directly. This is a deliberate loosening of the legacy validation.
func (s *source) listPaths() []string {
	if len(s.includeObjects) > 0 {
		return s.includeObjects
	}
	return s.cfg.GetPaths()
}

// listTables resolves listPaths() into concrete YtNodeMeta entries. It opens
// the snapshot TX on first use (ensureTx), lists and Snapshot-locks every
// table exactly once per snapshot and caches the result. Locking fills in
// NodeID, which later unlocks the columnFilter-based schema projection.
func (s *source) listTables(ctx context.Context) (cypressmeta.YtNodes, error) {
	if err := s.ensureTx(ctx); err != nil {
		return nil, xerrors.Errorf("unable to ensure snapshot tx: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nodes != nil {
		return s.nodes, nil
	}
	tbls, err := cypressmeta.ListSnapshotTables(ctx, s.tx, s.cfg.GetCluster(), s.listPaths(), s.logger)
	if err != nil {
		return nil, xerrors.Errorf("error listing tables: %w", err)
	}
	if s.columnFilter == nil {
		columnFilter, err := buildColumnFilter(s.yt, s.includeObjects)
		if err != nil {
			return nil, xerrors.Errorf("failed to build column filter: %w", err)
		}
		s.columnFilter = columnFilter
	}
	locked, err := s.lockAndFilterTables(ctx, tbls)
	if err != nil {
		return nil, err
	}
	s.nodes = locked
	return s.nodes, nil
}

// lockAndFilterTables snapshot-locks tables and filters out empty or non-strict
// schemas, recording their paths in skippedPaths. Filtering uses the original
// schema, before column projection or synthetic row-index columns.
// The caller holds s.mu, so the transaction remains stable throughout listing.
func (s *source) lockAndFilterTables(ctx context.Context, tables cypressmeta.YtNodes) (cypressmeta.YtNodes, error) {
	locked := make(cypressmeta.YtNodes, 0, len(tables))
	skippedPaths := make(map[string]struct{})
	schemas := make(map[yt.NodeID]ytschema.Schema)
	seenPaths := make(map[string]struct{}, len(tables))
	for _, tbl := range tables {
		path := tbl.OriginalPath()
		if _, seen := seenPaths[path]; seen {
			continue
		}
		seenPaths[path] = struct{}{}
		lock, err := s.tx.LockNode(ctx, tbl.OriginalYPath(), yt.LockSnapshot, nil)
		if err != nil {
			return nil, xerrors.Errorf("unable to lock table %s: %w", tbl.OriginalYPath(), err)
		}
		nodeID := lock.NodeID
		tbl.NodeID = &nodeID
		// Different paths can resolve to the same locked node.
		sch, ok := schemas[nodeID]
		if !ok {
			if err := s.tx.GetNode(ctx, nodeID.YPath().Attr("schema"), &sch, nil); err != nil {
				return nil, xerrors.Errorf("unable to get schema for table %s: %w", path, err)
			}
			schemas[nodeID] = sch
		}
		reason := ""
		if len(sch.Columns) == 0 {
			reason = "empty schema"
		} else if sch.Strict != nil && !*sch.Strict {
			reason = "non-strict schema"
		}
		if reason != "" {
			s.logger.Warn("Skipping YT table with unsupported schema", log.String("table", path), log.String("reason", reason))
			skippedPaths[path] = struct{}{}
			continue
		}
		locked = append(locked, tbl)
	}
	if err := dataobjects.CheckTableCountLimit(locked); err != nil {
		return nil, xerrors.Errorf("table count check failed: %w", err)
	}
	s.skippedPaths = skippedPaths
	s.lockedSchemas = schemas
	return locked, nil
}

// resolveTable returns the YtNodeMeta whose relative path matches the given TableID.
func (s *source) resolveTable(ctx context.Context, tid abstract.TableID) (*cypressmeta.YtNodeMeta, error) {
	tables, err := s.listTables(ctx)
	if err != nil {
		return nil, err
	}
	for _, t := range tables {
		if tableIDFor(t) == tid {
			return t, nil
		}
	}
	return nil, xerrors.Errorf("table %s not found in configured paths", tid.Fqtn())
}

// Primary table-level control events and whole-table assignments have no payload.
func assignedPart(table abstract.TableDescription) (*dataobjects.Part, error) {
	if len(table.GetPayload()) == 0 {
		return nil, nil
	}
	return dataobjects.DecodeTablePart(table)
}

// tableDescriptionToPart materializes a *dataobjects.Part for LoadTable.
//
// Assigned descriptors restore the original locked node and opaque cookie.
// Whole-table callers partition the locked table once so all reads use
// ReadTablePartition.
func (s *source) tableDescriptionToPart(ctx context.Context, table abstract.TableDescription) (*dataobjects.Part, error) {
	part, err := assignedPart(table)
	if err != nil {
		return nil, xerrors.Errorf("unable to decode assigned YT part: %w", err)
	}
	if part != nil {
		return part, nil
	}
	node, err := s.resolveTable(ctx, table.ID())
	if err != nil {
		return nil, xerrors.Errorf("unable to resolve table for load: %w", err)
	}
	s.mu.Lock()
	tx, txID := s.tx, s.txID
	s.mu.Unlock()
	if node.NodeID == nil {
		return nil, xerrors.Errorf("table %s is not locked; LoadTable requires an active BeginSnapshot", table.Name)
	}
	projection := s.columnsFor(*node.NodeID)
	if node.RowCount == 0 {
		part := dataobjects.NewPart(node.Name, *node.NodeID, nil, 0, nil, txID)
		part.SetColumns(projection)
		return part, nil
	}
	columns, err := s.partitionColumns(ctx, node)
	if err != nil {
		return nil, xerrors.Errorf("unable to resolve partition columns for table %s: %w", table.Name, err)
	}
	parts, err := dataobjects.BuildPartsForTable(ctx, tx, txID, node, 1, s.cfg.GetDesiredPartSizeBytes(), columns, projection)
	if err != nil {
		return nil, xerrors.Errorf("unable to build single sdk partition for table %s: %w", table.Name, err)
	}
	if len(parts) != 1 {
		return nil, xerrors.Errorf("expected a single sdk partition for table %s, got %d", table.Name, len(parts))
	}
	part, err = dataobjects.DecodeTablePart(parts[0])
	if err != nil {
		return nil, xerrors.Errorf("unable to build single sdk partition part from table description: %w", err)
	}
	return part, nil
}
