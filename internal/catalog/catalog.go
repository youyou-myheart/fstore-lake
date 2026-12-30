package catalog

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-lake/internal/columnar"
	"github.com/youyou-myheart/fstore-rsm/pkg/lru"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

var (
	ErrNamespaceExists   = errors.New("catalog: namespace already exists")
	ErrNamespaceNotFound = errors.New("catalog: namespace not found")
	ErrTableExists       = errors.New("catalog: table already exists")
	ErrTableNotFound     = errors.New("catalog: table not found")
	ErrCommitConflict    = errors.New("catalog: optimistic CAS commit conflict")
)

// DataFile describes one immutable FLK1 columnar data file stored in FStore Hot or Cold EC Pool.
type DataFile struct {
	FileID      string                          `json:"file_id"`
	BlobSeqID   uint64                          `json:"blob_seq_id"`
	Tier        storage.Tier                    `json:"tier"`
	FileFormat  string                          `json:"file_format"` // "FLK1" (Parquet-compatible metadata)
	ByteLength  uint64                          `json:"byte_length"`
	RowCount    int64                           `json:"row_count"`
	Partition   map[string]string               `json:"partition,omitempty"`
	ColumnStats map[string]columnar.ColumnStats `json:"column_stats,omitempty"`
	AddedAtMS   int64                           `json:"added_at_ms"`
}

// Snapshot captures one ACID immutable version of a Lakehouse table (Iceberg v2 semantics).
type Snapshot struct {
	SnapshotID       int64             `json:"snapshot-id"`
	ParentSnapshotID int64             `json:"parent-snapshot-id,omitempty"`
	Version          int64             `json:"version"`
	TimestampMS      int64             `json:"timestamp-ms"`
	Operation        string            `json:"operation"` // "create" | "append" | "replace" | "schema" | "rollback"
	Summary          map[string]string `json:"summary,omitempty"`
	Files            []DataFile        `json:"files"`
}

// TableMetadata is the Iceberg-v2-aligned durable table metadata committed atomically in FMeta.
type TableMetadata struct {
	FormatVersion     int                     `json:"format-version"`
	TableUUID         string                  `json:"table-uuid"`
	Namespace         string                  `json:"namespace"`
	Name              string                  `json:"name"`
	Location          string                  `json:"location"`
	Version           int64                   `json:"version"`
	LastUpdatedMS     int64                   `json:"last-updated-ms"`
	LastColumnID      int                     `json:"last-column-id"`
	Schema            []columnar.ColumnSchema `json:"schema"`
	PartitionCols     []string                `json:"partition-cols,omitempty"`
	CurrentSnapshotID int64                   `json:"current-snapshot-id"`
	Snapshots         []Snapshot              `json:"snapshots"`
	Properties        map[string]string       `json:"properties,omitempty"`
}

// Predicate represents a pushdown filter `Column Op Value` for Partition + Zone Map + Bloom pruning.
type Predicate struct {
	Column string
	Op     string // "=", "!=", "<", "<=", ">", ">="
	Value  columnar.Value
}

// ScanPlan summarizes files selected vs pruned by Partition + Zone Map + Bloom filters.
type ScanPlan struct {
	Meta         TableMetadata
	Snapshot     Snapshot
	Selected     []DataFile
	TotalFiles   int
	PrunedByPart int
	PrunedByStat int
}

type cachedTableMeta struct {
	raw  []byte
	meta TableMetadata
}

// Catalog implements an ACID Lakehouse Metadata Catalog backed directly by FStore FMeta CAS
// (zero external MySQL/PostgreSQL required) with Apache Iceberg v2 semantics, Time Travel,
// Partition/Zone-Map/Bloom pruning, Cold EC OPTIMIZE compaction, and physical VACUUM GC.
type Catalog struct {
	backend   storage.Backend
	nsGroup   storage.Group
	fileCache *lru.Cache[uint64, columnar.Batch]
	metaCache *lru.Cache[string, cachedTableMeta] // "ns.table" -> (raw bytes, parsed TableMetadata)

	reqSeq         atomic.Uint64
	commitsTotal   atomic.Uint64
	conflictsTotal atomic.Uint64
	filesPruned    atomic.Uint64
	filesScanned   atomic.Uint64
	compactions    atomic.Uint64
	vacuums        atomic.Uint64
}

func New(backend storage.Backend) *Catalog {
	c := &Catalog{
		backend:   backend,
		nsGroup:   backend.Group([]byte("lake-ns")),
		fileCache: lru.New[uint64, columnar.Batch](256, 128<<20),
		metaCache: lru.New[string, cachedTableMeta](512, 64<<20),
	}
	_ = c.CreateNamespace(context.Background(), "default", map[string]string{"owner": "fstore-lake"})
	return c
}

func (c *Catalog) Backend() storage.Backend { return c.backend }

func (c *Catalog) nextReq(op string) string {
	return fmt.Sprintf("lake-%s-%d-%d", op, time.Now().UnixNano(), c.reqSeq.Add(1))
}

func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]), hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]), hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]))
}

func (c *Catalog) tableGroup(ns, name string) storage.Group {
	return c.backend.Group([]byte("lake:" + strings.ToLower(ns) + "." + strings.ToLower(name)))
}

func (c *Catalog) tableIndexGroup(ns string) storage.Group {
	return c.backend.Group([]byte("lake-idx:" + strings.ToLower(ns)))
}

// --- Namespace Management ---

func (c *Catalog) CreateNamespace(ctx context.Context, ns string, props map[string]string) error {
	ns = strings.ToLower(strings.TrimSpace(ns))
	if ns == "" || strings.ContainsAny(ns, "/.") {
		return errors.New("catalog: invalid namespace name")
	}
	if props == nil {
		props = map[string]string{}
	}
	raw, _ := json.Marshal(props)
	res, err := c.nsGroup.ConditionalWrite(ctx, c.nextReq("ns-create"),
		[]storage.Compare{{Key: []byte("ns/" + ns), Exists: storage.BoolPtr(false)}},
		[]storage.Mutation{{Key: []byte("ns/" + ns), Value: raw}},
		nil,
	)
	if err != nil {
		return err
	}
	if !res.Matched {
		return ErrNamespaceExists
	}
	return nil
}

func (c *Catalog) DropNamespace(ctx context.Context, ns string) error {
	ns = strings.ToLower(strings.TrimSpace(ns))
	if ns == "default" {
		return errors.New("catalog: cannot drop default namespace")
	}
	tbls, err := c.ListTables(ctx, ns)
	if err == nil && len(tbls) > 0 {
		return fmt.Errorf("catalog: namespace %q is not empty (%d tables)", ns, len(tbls))
	}
	_, err = c.nsGroup.Write(ctx, c.nextReq("ns-drop"), []storage.Mutation{{Key: []byte("ns/" + ns), Delete: true}})
	return err
}

func (c *Catalog) ListNamespaces(ctx context.Context) ([]string, error) {
	rows, err := c.nsGroup.Scan(ctx, storage.ScanOptions{Prefix: []byte("ns/"), Limit: 1024})
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, strings.TrimPrefix(string(r.Key), "ns/"))
	}
	sort.Strings(out)
	return out, nil
}

func (c *Catalog) NamespaceProperties(ctx context.Context, ns string) (map[string]string, error) {
	ns = strings.ToLower(strings.TrimSpace(ns))
	raw, ok, err := c.nsGroup.Get(ctx, []byte("ns/"+ns))
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrNamespaceNotFound
	}
	var props map[string]string
	_ = json.Unmarshal(raw, &props)
	return props, nil
}

// --- Table Lifecycle & ACID CAS Commits ---

func (c *Catalog) CreateTable(ctx context.Context, ns, name string, schema []columnar.ColumnSchema, partCols []string, props map[string]string) (TableMetadata, error) {
	ns = strings.ToLower(strings.TrimSpace(ns))
	name = strings.ToLower(strings.TrimSpace(name))
	if ns == "" {
		ns = "default"
	}
	if name == "" || strings.ContainsAny(name, "/.") {
		return TableMetadata{}, errors.New("catalog: invalid table name")
	}
	_ = c.CreateNamespace(ctx, ns, nil)

	normSchema := make([]columnar.ColumnSchema, len(schema))
	seenCol := make(map[string]bool)
	for i, col := range schema {
		cn := strings.ToLower(strings.TrimSpace(col.Name))
		if cn == "" || seenCol[cn] {
			return TableMetadata{}, fmt.Errorf("catalog: duplicate or empty column %q", col.Name)
		}
		seenCol[cn] = true
		normSchema[i] = columnar.ColumnSchema{ID: i + 1, Name: cn, Type: col.Type, Nullable: true}
	}
	normPart := make([]string, 0, len(partCols))
	for _, pc := range partCols {
		p := strings.ToLower(strings.TrimSpace(pc))
		if !seenCol[p] {
			return TableMetadata{}, fmt.Errorf("catalog: partition column %q not in schema", pc)
		}
		normPart = append(normPart, p)
	}
	now := time.Now().UnixMilli()
	snapID := now*1000 + int64(c.reqSeq.Add(1)%1000)
	if props == nil {
		props = map[string]string{}
	}
	meta := TableMetadata{
		FormatVersion:     2,
		TableUUID:         newUUID(),
		Namespace:         ns,
		Name:              name,
		Location:          fmt.Sprintf("fstore://%s/%s", ns, name),
		Version:           1,
		LastUpdatedMS:     now,
		LastColumnID:      len(normSchema),
		Schema:            normSchema,
		PartitionCols:     normPart,
		CurrentSnapshotID: snapID,
		Snapshots: []Snapshot{{
			SnapshotID:  snapID,
			Version:     1,
			TimestampMS: now,
			Operation:   "create",
			Summary:     map[string]string{"total-records": "0", "total-data-files": "0"},
		}},
		Properties: props,
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return TableMetadata{}, err
	}
	res, err := c.tableGroup(ns, name).ConditionalWrite(ctx, c.nextReq("tbl-create"),
		[]storage.Compare{{Key: []byte("current"), Exists: storage.BoolPtr(false)}},
		[]storage.Mutation{{Key: []byte("current"), Value: raw}},
		nil,
	)
	if err != nil {
		return TableMetadata{}, err
	}
	if !res.Matched {
		return TableMetadata{}, ErrTableExists
	}
	_, _ = c.tableIndexGroup(ns).Write(ctx, c.nextReq("tbl-idx"), []storage.Mutation{
		{Key: []byte("tbl/" + name), Value: []byte(meta.TableUUID)},
	})
	c.metaCache.Put(ns+"."+name, cachedTableMeta{raw: raw, meta: meta}, int64(len(raw)*2))
	c.commitsTotal.Add(1)
	return meta, nil
}

func (c *Catalog) DropTable(ctx context.Context, ns, name string, purgeBlobs bool) error {
	ns = strings.ToLower(strings.TrimSpace(ns))
	name = strings.ToLower(strings.TrimSpace(name))
	if ns == "" {
		ns = "default"
	}
	meta, err := c.LoadTable(ctx, ns, name)
	if err != nil {
		return err
	}
	if _, err := c.tableGroup(ns, name).Write(ctx, c.nextReq("tbl-drop"), []storage.Mutation{
		{Key: []byte("current"), Delete: true},
	}); err != nil {
		return err
	}
	c.metaCache.Delete(ns + "." + name)
	_, _ = c.tableIndexGroup(ns).Write(ctx, c.nextReq("tbl-unidx"), []storage.Mutation{
		{Key: []byte("tbl/" + name), Delete: true},
	})
	if purgeBlobs {
		seen := make(map[uint64]storage.Tier)
		for _, snap := range meta.Snapshots {
			for _, f := range snap.Files {
				seen[f.BlobSeqID] = f.Tier
			}
		}
		for seq, tier := range seen {
			c.fileCache.Delete(seq)
			_ = c.backend.DeleteBlob(ctx, tier, seq)
		}
	}
	return nil
}

func (c *Catalog) ListTables(ctx context.Context, ns string) ([]string, error) {
	ns = strings.ToLower(strings.TrimSpace(ns))
	if ns == "" {
		ns = "default"
	}
	rows, err := c.tableIndexGroup(ns).Scan(ctx, storage.ScanOptions{Prefix: []byte("tbl/"), Limit: 1024})
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, strings.TrimPrefix(string(r.Key), "tbl/"))
	}
	sort.Strings(out)
	return out, nil
}

func (c *Catalog) LoadTable(ctx context.Context, ns, name string) (TableMetadata, error) {
	ns = strings.ToLower(strings.TrimSpace(ns))
	name = strings.ToLower(strings.TrimSpace(name))
	if ns == "" {
		ns = "default"
	}
	raw, ok, err := c.tableGroup(ns, name).Get(ctx, []byte("current"))
	if err != nil {
		return TableMetadata{}, err
	}
	if !ok {
		c.metaCache.Delete(ns + "." + name)
		return TableMetadata{}, ErrTableNotFound
	}
	ck := ns + "." + name
	if cached, hit := c.metaCache.Get(ck); hit && bytes.Equal(cached.raw, raw) {
		return cached.meta, nil
	}
	var meta TableMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		return TableMetadata{}, err
	}
	c.metaCache.Put(ck, cachedTableMeta{raw: raw, meta: meta}, int64(len(raw)*2))
	return meta, nil
}

// commitTable atomically mutates TableMetadata using FStore FMeta CAS (optimistic concurrency control).
func (c *Catalog) commitTable(ctx context.Context, ns, name string, mutate func(meta *TableMetadata) error) (TableMetadata, error) {
	ns = strings.ToLower(strings.TrimSpace(ns))
	name = strings.ToLower(strings.TrimSpace(name))
	if ns == "" {
		ns = "default"
	}
	g := c.tableGroup(ns, name)
	for attempt := 0; attempt < 8; attempt++ {
		raw, ok, err := g.Get(ctx, []byte("current"))
		if err != nil {
			return TableMetadata{}, err
		}
		if !ok {
			return TableMetadata{}, ErrTableNotFound
		}
		var meta TableMetadata
		if err := json.Unmarshal(raw, &meta); err != nil {
			return TableMetadata{}, err
		}
		if err := mutate(&meta); err != nil {
			return TableMetadata{}, err
		}
		meta.Version++
		meta.LastUpdatedMS = time.Now().UnixMilli()
		nextRaw, err := json.Marshal(meta)
		if err != nil {
			return TableMetadata{}, err
		}
		res, err := g.ConditionalWrite(ctx, c.nextReq("cas-commit"),
			[]storage.Compare{{Key: []byte("current"), Exists: storage.BoolPtr(true), Value: raw, CompareValue: true}},
			[]storage.Mutation{{Key: []byte("current"), Value: nextRaw}},
			nil,
		)
		if err != nil {
			return TableMetadata{}, err
		}
		if res.Matched {
			c.metaCache.Put(ns+"."+name, cachedTableMeta{raw: nextRaw, meta: meta}, int64(len(nextRaw)*2))
			c.commitsTotal.Add(1)
			return meta, nil
		}
		c.conflictsTotal.Add(1)
	}
	return TableMetadata{}, ErrCommitConflict
}

// AddColumn performs ACID schema evolution (existing files return NULL for the new column).
func (c *Catalog) AddColumn(ctx context.Context, ns, name, colName string, dt columnar.DataType) (TableMetadata, error) {
	colName = strings.ToLower(strings.TrimSpace(colName))
	return c.commitTable(ctx, ns, name, func(meta *TableMetadata) error {
		for _, col := range meta.Schema {
			if col.Name == colName {
				return fmt.Errorf("catalog: column %q already exists", colName)
			}
		}
		meta.LastColumnID++
		meta.Schema = append(meta.Schema, columnar.ColumnSchema{
			ID:       meta.LastColumnID,
			Name:     colName,
			Type:     dt,
			Nullable: true,
		})
		cur := currentSnapshot(*meta)
		snapID := time.Now().UnixMilli()*1000 + int64(c.reqSeq.Add(1)%1000)
		meta.CurrentSnapshotID = snapID
		meta.Snapshots = append(meta.Snapshots, Snapshot{
			SnapshotID:       snapID,
			ParentSnapshotID: cur.SnapshotID,
			Version:          meta.Version + 1,
			TimestampMS:      time.Now().UnixMilli(),
			Operation:        "schema",
			Summary:          map[string]string{"added-column": colName},
			Files:            append([]DataFile(nil), cur.Files...),
		})
		return nil
	})
}

// RollbackToVersion atomically rolls the table back to any historical Snapshot version (Time Travel recovery).
func (c *Catalog) RollbackToVersion(ctx context.Context, ns, name string, targetVersion int64) (TableMetadata, error) {
	return c.commitTable(ctx, ns, name, func(meta *TableMetadata) error {
		var target *Snapshot
		for i := range meta.Snapshots {
			if meta.Snapshots[i].Version == targetVersion {
				target = &meta.Snapshots[i]
				break
			}
		}
		if target == nil {
			return fmt.Errorf("catalog: version %d not found", targetVersion)
		}
		cur := currentSnapshot(*meta)
		snapID := time.Now().UnixMilli()*1000 + int64(c.reqSeq.Add(1)%1000)
		meta.CurrentSnapshotID = snapID
		meta.Snapshots = append(meta.Snapshots, Snapshot{
			SnapshotID:       snapID,
			ParentSnapshotID: cur.SnapshotID,
			Version:          meta.Version + 1,
			TimestampMS:      time.Now().UnixMilli(),
			Operation:        "rollback",
			Summary:          map[string]string{"rollback-to-version": strconv.FormatInt(targetVersion, 10)},
			Files:            append([]DataFile(nil), target.Files...),
		})
		return nil
	})
}

// AppendRows writes typed rows partitioned by TableMetadata.PartitionCols into immutable FLK1
// FStore Hot Blobs and atomically commits a new ACID Snapshot via FMeta CAS.
func (c *Catalog) AppendRows(ctx context.Context, ns, name string, rows [][]columnar.Value, coldTier bool) (TableMetadata, int, error) {
	if len(rows) == 0 {
		m, err := c.LoadTable(ctx, ns, name)
		return m, 0, err
	}
	meta, err := c.LoadTable(ctx, ns, name)
	if err != nil {
		return TableMetadata{}, 0, err
	}
	colIdx := make(map[string]int, len(meta.Schema))
	for i, col := range meta.Schema {
		colIdx[col.Name] = i
	}

	// Group rows by partition tuple so each FLK1 file belongs to exactly one partition.
	type partGroup struct {
		partMap map[string]string
		rows    [][]columnar.Value
	}
	groups := make(map[string]*partGroup)
	for _, r := range rows {
		if len(r) != len(meta.Schema) {
			return TableMetadata{}, 0, fmt.Errorf("catalog: expected %d columns, got %d", len(meta.Schema), len(r))
		}
		casted := make([]columnar.Value, len(meta.Schema))
		for i, col := range meta.Schema {
			cv, cerr := columnar.CastValue(r[i], col.Type)
			if cerr != nil {
				return TableMetadata{}, 0, fmt.Errorf("column %s: %w", col.Name, cerr)
			}
			casted[i] = cv
		}
		pm := make(map[string]string, len(meta.PartitionCols))
		var keyParts []string
		for _, pc := range meta.PartitionCols {
			val := casted[colIdx[pc]].String()
			pm[pc] = val
			keyParts = append(keyParts, pc+"="+val)
		}
		pk := strings.Join(keyParts, "/")
		g := groups[pk]
		if g == nil {
			g = &partGroup{partMap: pm}
			groups[pk] = g
		}
		g.rows = append(g.rows, casted)
	}

	tier := storage.TierHot
	if coldTier && c.backend.HasColdTier() {
		tier = storage.TierCold
	}

	var newFiles []DataFile
	for pk, g := range groups {
		cols := make([][]columnar.Value, len(meta.Schema))
		for ci := range meta.Schema {
			cols[ci] = make([]columnar.Value, len(g.rows))
			for ri := range g.rows {
				cols[ci][ri] = g.rows[ri][ci]
			}
		}
		batch := columnar.Batch{Schema: meta.Schema, NumRows: len(g.rows), Columns: cols}
		encoded, stats, err := columnar.EncodeBatch(batch)
		if err != nil {
			return TableMetadata{}, 0, err
		}
		fid := fmt.Sprintf("flk-%s-%s-%d-%d", meta.Namespace, meta.Name, time.Now().UnixNano(), c.reqSeq.Add(1))
		seqID, err := c.backend.PutImmutableBlob(ctx, tier, fid, fid, encoded)
		if err != nil {
			for _, nf := range newFiles {
				_ = c.backend.DeleteBlob(ctx, nf.Tier, nf.BlobSeqID)
			}
			return TableMetadata{}, 0, err
		}
		statMap := make(map[string]columnar.ColumnStats, len(stats))
		for _, st := range stats {
			statMap[st.Name] = st
		}
		_ = pk
		c.fileCache.Put(seqID, batch, int64(len(encoded)*2))
		newFiles = append(newFiles, DataFile{
			FileID:      fid,
			BlobSeqID:   seqID,
			Tier:        tier,
			FileFormat:  "FLK1",
			ByteLength:  uint64(len(encoded)),
			RowCount:    int64(len(g.rows)),
			Partition:   g.partMap,
			ColumnStats: statMap,
			AddedAtMS:   time.Now().UnixMilli(),
		})
	}

	updated, err := c.commitTable(ctx, ns, name, func(m *TableMetadata) error {
		cur := currentSnapshot(*m)
		allFiles := append(append([]DataFile(nil), cur.Files...), newFiles...)
		var totalRows int64
		for _, f := range allFiles {
			totalRows += f.RowCount
		}
		snapID := time.Now().UnixMilli()*1000 + int64(c.reqSeq.Add(1)%1000)
		m.CurrentSnapshotID = snapID
		m.Snapshots = append(m.Snapshots, Snapshot{
			SnapshotID:       snapID,
			ParentSnapshotID: cur.SnapshotID,
			Version:          m.Version + 1,
			TimestampMS:      time.Now().UnixMilli(),
			Operation:        "append",
			Summary: map[string]string{
				"added-data-files": strconv.Itoa(len(newFiles)),
				"added-records":    strconv.Itoa(len(rows)),
				"total-records":    strconv.FormatInt(totalRows, 10),
				"total-data-files": strconv.Itoa(len(allFiles)),
			},
			Files: allFiles,
		})
		return nil
	})
	if err != nil {
		for _, nf := range newFiles {
			c.fileCache.Delete(nf.BlobSeqID)
			_ = c.backend.DeleteBlob(ctx, nf.Tier, nf.BlobSeqID)
		}
		return TableMetadata{}, 0, err
	}
	return updated, len(rows), nil
}

// OptimizeTable merges small FLK1 data files per partition into compacted Cold RS EC (or Hot)
// blobs and atomically commits a "replace" Snapshot via FMeta CAS.
func (c *Catalog) OptimizeTable(ctx context.Context, ns, name string, coldTier bool) (TableMetadata, int, int, error) {
	meta, err := c.LoadTable(ctx, ns, name)
	if err != nil {
		return TableMetadata{}, 0, 0, err
	}
	cur := currentSnapshot(meta)
	if len(cur.Files) <= 1 && !(coldTier && len(cur.Files) == 1 && cur.Files[0].Tier != storage.TierCold && c.backend.HasColdTier()) {
		return meta, len(cur.Files), len(cur.Files), nil
	}

	// Group active files by partition key
	byPart := make(map[string][]DataFile)
	var partOrder []string
	for _, f := range cur.Files {
		pk := partitionKey(f.Partition)
		if _, ok := byPart[pk]; !ok {
			partOrder = append(partOrder, pk)
		}
		byPart[pk] = append(byPart[pk], f)
	}
	sort.Strings(partOrder)

	tier := storage.TierHot
	if coldTier && c.backend.HasColdTier() {
		tier = storage.TierCold
	}

	var compactedFiles []DataFile
	for _, pk := range partOrder {
		files := byPart[pk]
		var mergedRows [][]columnar.Value
		for _, f := range files {
			batch, err := c.ReadDataFile(ctx, f, meta.Schema, nil)
			if err != nil {
				return TableMetadata{}, 0, 0, err
			}
			for r := 0; r < batch.NumRows; r++ {
				row := make([]columnar.Value, len(meta.Schema))
				for ci := range meta.Schema {
					row[ci] = batch.Columns[ci][r]
				}
				mergedRows = append(mergedRows, row)
			}
		}
		cols := make([][]columnar.Value, len(meta.Schema))
		for ci := range meta.Schema {
			cols[ci] = make([]columnar.Value, len(mergedRows))
			for ri := range mergedRows {
				cols[ci][ri] = mergedRows[ri][ci]
			}
		}
		batch := columnar.Batch{Schema: meta.Schema, NumRows: len(mergedRows), Columns: cols}
		encoded, stats, err := columnar.EncodeBatch(batch)
		if err != nil {
			return TableMetadata{}, 0, 0, err
		}
		fid := fmt.Sprintf("flk-opt-%s-%s-%d-%d", meta.Namespace, meta.Name, time.Now().UnixNano(), c.reqSeq.Add(1))
		seqID, err := c.backend.PutImmutableBlob(ctx, tier, fid, fid, encoded)
		if err != nil {
			return TableMetadata{}, 0, 0, err
		}
		statMap := make(map[string]columnar.ColumnStats, len(stats))
		for _, st := range stats {
			statMap[st.Name] = st
		}
		c.fileCache.Put(seqID, batch, int64(len(encoded)*2))
		compactedFiles = append(compactedFiles, DataFile{
			FileID:      fid,
			BlobSeqID:   seqID,
			Tier:        tier,
			FileFormat:  "FLK1",
			ByteLength:  uint64(len(encoded)),
			RowCount:    int64(len(mergedRows)),
			Partition:   files[0].Partition,
			ColumnStats: statMap,
			AddedAtMS:   time.Now().UnixMilli(),
		})
	}

	beforeCount := len(cur.Files)
	updated, err := c.commitTable(ctx, ns, name, func(m *TableMetadata) error {
		latest := currentSnapshot(*m)
		var totalRows int64
		for _, f := range compactedFiles {
			totalRows += f.RowCount
		}
		snapID := time.Now().UnixMilli()*1000 + int64(c.reqSeq.Add(1)%1000)
		m.CurrentSnapshotID = snapID
		m.Snapshots = append(m.Snapshots, Snapshot{
			SnapshotID:       snapID,
			ParentSnapshotID: latest.SnapshotID,
			Version:          m.Version + 1,
			TimestampMS:      time.Now().UnixMilli(),
			Operation:        "replace",
			Summary: map[string]string{
				"compacted-from-files": strconv.Itoa(beforeCount),
				"compacted-to-files":   strconv.Itoa(len(compactedFiles)),
				"target-tier":          string(tier),
				"total-records":        strconv.FormatInt(totalRows, 10),
			},
			Files: compactedFiles,
		})
		return nil
	})
	if err != nil {
		for _, cf := range compactedFiles {
			c.fileCache.Delete(cf.BlobSeqID)
			_ = c.backend.DeleteBlob(ctx, cf.Tier, cf.BlobSeqID)
		}
		return TableMetadata{}, 0, 0, err
	}
	c.compactions.Add(1)
	return updated, beforeCount, len(compactedFiles), nil
}

// VacuumTable expires historical Snapshots beyond retainVersions and physically deletes
// unreferenced FStore Hot/Cold Blobs so reclaimed storage is returned to FStore.
func (c *Catalog) VacuumTable(ctx context.Context, ns, name string, retainVersions int) (expiredSnaps int, deletedBlobs int, err error) {
	if retainVersions < 1 {
		retainVersions = 1
	}
	var orphanBlobs []DataFile
	_, err = c.commitTable(ctx, ns, name, func(m *TableMetadata) error {
		if len(m.Snapshots) <= retainVersions {
			return nil
		}
		cut := len(m.Snapshots) - retainVersions
		expired := m.Snapshots[:cut]
		kept := m.Snapshots[cut:]
		expiredSnaps = len(expired)

		liveSeq := make(map[uint64]bool)
		for _, s := range kept {
			for _, f := range s.Files {
				liveSeq[f.BlobSeqID] = true
			}
		}
		seenOrphan := make(map[uint64]bool)
		for _, s := range expired {
			for _, f := range s.Files {
				if !liveSeq[f.BlobSeqID] && !seenOrphan[f.BlobSeqID] {
					seenOrphan[f.BlobSeqID] = true
					orphanBlobs = append(orphanBlobs, f)
				}
			}
		}
		m.Snapshots = append([]Snapshot(nil), kept...)
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	for _, f := range orphanBlobs {
		c.fileCache.Delete(f.BlobSeqID)
		if derr := c.backend.DeleteBlob(ctx, f.Tier, f.BlobSeqID); derr == nil {
			deletedBlobs++
		}
	}
	c.vacuums.Add(1)
	return expiredSnaps, deletedBlobs, nil
}

// --- Time Travel, Pruning & Columnar Projection Reads ---

func currentSnapshot(m TableMetadata) Snapshot {
	for i := len(m.Snapshots) - 1; i >= 0; i-- {
		if m.Snapshots[i].SnapshotID == m.CurrentSnapshotID {
			return m.Snapshots[i]
		}
	}
	if len(m.Snapshots) > 0 {
		return m.Snapshots[len(m.Snapshots)-1]
	}
	return Snapshot{}
}

func resolveSnapshot(m TableMetadata, version int64, asOfTS int64) (Snapshot, error) {
	if version > 0 {
		for i := range m.Snapshots {
			if m.Snapshots[i].Version == version {
				return m.Snapshots[i], nil
			}
		}
		return Snapshot{}, fmt.Errorf("catalog: table %s.%s version %d not found", m.Namespace, m.Name, version)
	}
	if asOfTS > 0 {
		var best *Snapshot
		for i := range m.Snapshots {
			if m.Snapshots[i].TimestampMS <= asOfTS {
				best = &m.Snapshots[i]
			}
		}
		if best == nil {
			return Snapshot{}, fmt.Errorf("catalog: no snapshot at or before timestamp %d", asOfTS)
		}
		return *best, nil
	}
	return currentSnapshot(m), nil
}

// PlanScan resolves Time Travel snapshot and prunes data files using Partition metadata,
// Column Min/Max Zone Maps, and 512-bit Equality Bloom Filters before reading any Blob!
func (c *Catalog) PlanScan(ctx context.Context, ns, name string, version, asOfTS int64, preds []Predicate) (ScanPlan, error) {
	meta, err := c.LoadTable(ctx, ns, name)
	if err != nil {
		return ScanPlan{}, err
	}
	snap, err := resolveSnapshot(meta, version, asOfTS)
	if err != nil {
		return ScanPlan{}, err
	}
	plan := ScanPlan{
		Meta:       meta,
		Snapshot:   snap,
		TotalFiles: len(snap.Files),
	}
	for _, f := range snap.Files {
		prunedPart := false
		prunedStat := false
		for _, p := range preds {
			col := strings.ToLower(p.Column)
			// 1. Partition pruning
			if pv, ok := f.Partition[col]; ok {
				if p.Op == "=" && pv != p.Value.String() {
					prunedPart = true
					break
				}
				if p.Op == "!=" && pv == p.Value.String() {
					prunedPart = true
					break
				}
			}
			// 2. Column Zone Map + 512-bit Bloom filter pruning
			if st, ok := f.ColumnStats[col]; ok {
				if columnar.CanPruneByStats(st, p.Op, p.Value) {
					prunedStat = true
					break
				}
			}
		}
		if prunedPart {
			plan.PrunedByPart++
			c.filesPruned.Add(1)
			continue
		}
		if prunedStat {
			plan.PrunedByStat++
			c.filesPruned.Add(1)
			continue
		}
		plan.Selected = append(plan.Selected, f)
		c.filesScanned.Add(1)
	}
	return plan, nil
}

// ReadDataFile reads a DataFile aligned to tableSchema (filling NULL for schema-evolved columns),
// using LRU cache or per-column FLK1 ReadBlobRange projection pushdown!
func (c *Catalog) ReadDataFile(ctx context.Context, f DataFile, tableSchema []columnar.ColumnSchema, neededCols []string) (columnar.Batch, error) {
	var rawBatch columnar.Batch
	var err error
	if cached, ok := c.fileCache.Get(f.BlobSeqID); ok {
		rawBatch = cached
	} else if len(neededCols) > 0 && len(neededCols) < len(tableSchema) && f.ByteLength > 16<<10 {
		// Projection pushdown: read ONLY the footer + needed column byte ranges via ReadBlobRange!
		rawBatch, err = columnar.ReadBatchProjected(ctx, c.backend, f.Tier, f.BlobSeqID, f.ByteLength, neededCols)
		if err != nil {
			return columnar.Batch{}, err
		}
	} else {
		raw, rerr := c.backend.ReadBlob(ctx, f.Tier, f.BlobSeqID)
		if rerr != nil {
			return columnar.Batch{}, rerr
		}
		rawBatch, err = columnar.DecodeBatch(raw, nil)
		if err != nil {
			return columnar.Batch{}, err
		}
		c.fileCache.Put(f.BlobSeqID, rawBatch, int64(len(raw)*2))
	}

	// Align batch columns to requested schema (handles schema evolution ADD COLUMN cleanly).
	byName := make(map[string][]columnar.Value, len(rawBatch.Schema))
	for i, cs := range rawBatch.Schema {
		byName[strings.ToLower(cs.Name)] = rawBatch.Columns[i]
	}
	wantCols := tableSchema
	if len(neededCols) > 0 {
		wantSet := make(map[string]bool, len(neededCols))
		for _, nc := range neededCols {
			wantSet[strings.ToLower(nc)] = true
		}
		wantCols = nil
		for _, cs := range tableSchema {
			if wantSet[strings.ToLower(cs.Name)] {
				wantCols = append(wantCols, cs)
			}
		}
	}
	outCols := make([][]columnar.Value, len(wantCols))
	for i, cs := range wantCols {
		if col, ok := byName[strings.ToLower(cs.Name)]; ok {
			outCols[i] = col
		} else {
			nulls := make([]columnar.Value, rawBatch.NumRows)
			for r := range nulls {
				nulls[r] = columnar.Value{Null: true, Type: cs.Type}
			}
			outCols[i] = nulls
		}
	}
	return columnar.Batch{Schema: wantCols, NumRows: rawBatch.NumRows, Columns: outCols}, nil
}

func partitionKey(m map[string]string) string {
	if len(m) == 0 {
		return "_default"
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		parts = append(parts, k+"="+m[k])
	}
	return strings.Join(parts, "/")
}

type Stats struct {
	CommitsTotal   uint64    `json:"commits_total"`
	ConflictsTotal uint64    `json:"conflicts_total"`
	FilesPruned    uint64    `json:"files_pruned"`
	FilesScanned   uint64    `json:"files_scanned"`
	Compactions    uint64    `json:"compactions"`
	Vacuums        uint64    `json:"vacuums"`
	CacheStats     lru.Stats `json:"cache_stats"`
}

func (c *Catalog) Stats() Stats {
	return Stats{
		CommitsTotal:   c.commitsTotal.Load(),
		ConflictsTotal: c.conflictsTotal.Load(),
		FilesPruned:    c.filesPruned.Load(),
		FilesScanned:   c.filesScanned.Load(),
		Compactions:    c.compactions.Load(),
		Vacuums:        c.vacuums.Load(),
		CacheStats:     c.fileCache.Stats(),
	}
}
