package sql

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/youyou-myheart/fstore-lake/internal/catalog"
	"github.com/youyou-myheart/fstore-lake/internal/columnar"
)

// ResultSet is the tabular output of executing a SQL statement.
type ResultSet struct {
	Columns  []columnar.ColumnSchema `json:"columns"`
	Rows     [][]columnar.Value      `json:"-"`
	RawRows  [][]any                 `json:"rows"`
	Message  string                  `json:"message,omitempty"`
	RowCount int                     `json:"row_count"`
}

func (r *ResultSet) finalize() ResultSet {
	r.RowCount = len(r.Rows)
	r.RawRows = make([][]any, len(r.Rows))
	for i, row := range r.Rows {
		rr := make([]any, len(row))
		for j, v := range row {
			rr[j] = v.RawGo()
		}
		r.RawRows[i] = rr
	}
	return *r
}

// Engine executes Hive/ANSI SQL queries against *catalog.Catalog and FStore ecosystem TVFs.
type Engine struct {
	cat          *catalog.Catalog
	fed          FederationConfig
	queriesTotal atomic.Uint64
}

func NewEngine(cat *catalog.Catalog, fed FederationConfig) *Engine {
	return &Engine{cat: cat, fed: fed}
}

func (e *Engine) QueriesTotal() uint64 { return e.queriesTotal.Load() }

// Execute parses and runs one SQL statement.
func (e *Engine) Execute(ctx context.Context, sqlText string) (ResultSet, error) {
	e.queriesTotal.Add(1)
	stmt, err := Parse(sqlText)
	if err != nil {
		return ResultSet{}, err
	}
	res, err := e.execStmt(ctx, stmt, nil)
	if err != nil {
		return ResultSet{}, err
	}
	return res.finalize(), nil
}

func (e *Engine) execStmt(ctx context.Context, s Stmt, ctes map[string]ResultSet) (ResultSet, error) {
	switch st := s.(type) {
	case *CreateDBStmt:
		err := e.cat.CreateNamespace(ctx, st.Name, nil)
		if errors.Is(err, catalog.ErrNamespaceExists) && st.IfNotExists {
			return ResultSet{Message: "OK (already exists)"}, nil
		}
		if err != nil {
			return ResultSet{}, err
		}
		return ResultSet{Message: fmt.Sprintf("DATABASE %s CREATED", st.Name)}, nil

	case *DropDBStmt:
		err := e.cat.DropNamespace(ctx, st.Name)
		if err != nil && st.IfExists {
			return ResultSet{Message: "OK"}, nil
		}
		if err != nil {
			return ResultSet{}, err
		}
		return ResultSet{Message: fmt.Sprintf("DATABASE %s DROPPED", st.Name)}, nil

	case *ShowDBsStmt:
		dbs, err := e.cat.ListNamespaces(ctx)
		if err != nil {
			return ResultSet{}, err
		}
		rows := make([][]columnar.Value, len(dbs))
		for i, d := range dbs {
			rows[i] = []columnar.Value{columnar.StringVal(d)}
		}
		return ResultSet{Columns: []columnar.ColumnSchema{{Name: "database_name", Type: columnar.TypeString}}, Rows: rows}, nil

	case *CreateTableStmt:
		if st.AsSelect != nil {
			selRes, err := e.execSelect(ctx, st.AsSelect, ctes)
			if err != nil {
				return ResultSet{}, err
			}
			_, err = e.cat.CreateTable(ctx, st.Namespace, st.Name, selRes.Columns, st.PartCols, nil)
			if errors.Is(err, catalog.ErrTableExists) && st.IfNotExists {
				return ResultSet{Message: "OK (already exists)"}, nil
			}
			if err != nil {
				return ResultSet{}, err
			}
			_, n, err := e.cat.AppendRows(ctx, st.Namespace, st.Name, selRes.Rows, false)
			if err != nil {
				return ResultSet{}, err
			}
			return ResultSet{Message: fmt.Sprintf("TABLE %s.%s CREATED WITH %d ROWS", st.Namespace, st.Name, n)}, nil
		}
		_, err := e.cat.CreateTable(ctx, st.Namespace, st.Name, st.Columns, st.PartCols, nil)
		if errors.Is(err, catalog.ErrTableExists) && st.IfNotExists {
			return ResultSet{Message: "OK (already exists)"}, nil
		}
		if err != nil {
			return ResultSet{}, err
		}
		return ResultSet{Message: fmt.Sprintf("TABLE %s.%s CREATED", st.Namespace, st.Name)}, nil

	case *DropTableStmt:
		err := e.cat.DropTable(ctx, st.Namespace, st.Name, st.Purge)
		if errors.Is(err, catalog.ErrTableNotFound) && st.IfExists {
			return ResultSet{Message: "OK"}, nil
		}
		if err != nil {
			return ResultSet{}, err
		}
		return ResultSet{Message: fmt.Sprintf("TABLE %s.%s DROPPED", st.Namespace, st.Name)}, nil

	case *AlterTableAddColStmt:
		_, err := e.cat.AddColumn(ctx, st.Namespace, st.Name, st.Column.Name, st.Column.Type)
		if err != nil {
			return ResultSet{}, err
		}
		return ResultSet{Message: fmt.Sprintf("ADDED COLUMN %s %s", st.Column.Name, st.Column.Type)}, nil

	case *ShowTablesStmt:
		tbls, err := e.cat.ListTables(ctx, st.Namespace)
		if err != nil {
			return ResultSet{}, err
		}
		rows := make([][]columnar.Value, len(tbls))
		for i, t := range tbls {
			rows[i] = []columnar.Value{columnar.StringVal(st.Namespace), columnar.StringVal(t)}
		}
		return ResultSet{
			Columns: []columnar.ColumnSchema{
				{Name: "namespace", Type: columnar.TypeString},
				{Name: "table_name", Type: columnar.TypeString},
			},
			Rows: rows,
		}, nil

	case *DescribeTableStmt:
		meta, err := e.cat.LoadTable(ctx, st.Namespace, st.Name)
		if err != nil {
			return ResultSet{}, err
		}
		partSet := make(map[string]bool)
		for _, pc := range meta.PartitionCols {
			partSet[pc] = true
		}
		rows := make([][]columnar.Value, len(meta.Schema))
		for i, col := range meta.Schema {
			rows[i] = []columnar.Value{
				columnar.StringVal(col.Name),
				columnar.StringVal(string(col.Type)),
				columnar.BoolVal(partSet[col.Name]),
			}
		}
		return ResultSet{
			Columns: []columnar.ColumnSchema{
				{Name: "col_name", Type: columnar.TypeString},
				{Name: "data_type", Type: columnar.TypeString},
				{Name: "is_partition", Type: columnar.TypeBool},
			},
			Rows: rows,
		}, nil

	case *ShowPartitionsStmt:
		plan, err := e.cat.PlanScan(ctx, st.Namespace, st.Name, 0, 0, nil)
		if err != nil {
			return ResultSet{}, err
		}
		partCounts := make(map[string]int64)
		for _, f := range plan.Selected {
			var ks []string
			for k := range f.Partition {
				ks = append(ks, k)
			}
			sort.Strings(ks)
			var ps []string
			for _, k := range ks {
				ps = append(ps, k+"="+f.Partition[k])
			}
			pk := strings.Join(ps, "/")
			if pk == "" {
				pk = "_unpartitioned"
			}
			partCounts[pk] += f.RowCount
		}
		var keys []string
		for k := range partCounts {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		rows := make([][]columnar.Value, len(keys))
		for i, k := range keys {
			rows[i] = []columnar.Value{columnar.StringVal(k), columnar.IntVal(partCounts[k])}
		}
		return ResultSet{
			Columns: []columnar.ColumnSchema{
				{Name: "partition", Type: columnar.TypeString},
				{Name: "row_count", Type: columnar.TypeInt64},
			},
			Rows: rows,
		}, nil

	case *ShowSnapshotsStmt:
		meta, err := e.cat.LoadTable(ctx, st.Namespace, st.Name)
		if err != nil {
			return ResultSet{}, err
		}
		rows := make([][]columnar.Value, len(meta.Snapshots))
		for i, snap := range meta.Snapshots {
			rows[i] = []columnar.Value{
				columnar.IntVal(snap.Version),
				columnar.IntVal(snap.SnapshotID),
				columnar.StringVal(snap.Operation),
				columnar.IntVal(int64(len(snap.Files))),
				columnar.TimestampVal(snap.TimestampMS),
			}
		}
		return ResultSet{
			Columns: []columnar.ColumnSchema{
				{Name: "version", Type: columnar.TypeInt64},
				{Name: "snapshot_id", Type: columnar.TypeInt64},
				{Name: "operation", Type: columnar.TypeString},
				{Name: "file_count", Type: columnar.TypeInt64},
				{Name: "timestamp", Type: columnar.TypeTimestamp},
			},
			Rows: rows,
		}, nil

	case *OptimizeTableStmt:
		meta, before, after, err := e.cat.OptimizeTable(ctx, st.Namespace, st.Name, st.ColdTier)
		if err != nil {
			return ResultSet{}, err
		}
		return ResultSet{
			Columns: []columnar.ColumnSchema{
				{Name: "version", Type: columnar.TypeInt64},
				{Name: "files_before", Type: columnar.TypeInt64},
				{Name: "files_after", Type: columnar.TypeInt64},
			},
			Rows:    [][]columnar.Value{{columnar.IntVal(meta.Version), columnar.IntVal(int64(before)), columnar.IntVal(int64(after))}},
			Message: fmt.Sprintf("OPTIMIZED %s.%s (%d -> %d files)", st.Namespace, st.Name, before, after),
		}, nil

	case *VacuumTableStmt:
		exp, del, err := e.cat.VacuumTable(ctx, st.Namespace, st.Name, st.RetainVersions)
		if err != nil {
			return ResultSet{}, err
		}
		return ResultSet{
			Columns: []columnar.ColumnSchema{
				{Name: "expired_snapshots", Type: columnar.TypeInt64},
				{Name: "deleted_blobs", Type: columnar.TypeInt64},
			},
			Rows:    [][]columnar.Value{{columnar.IntVal(int64(exp)), columnar.IntVal(int64(del))}},
			Message: fmt.Sprintf("VACUUMED %s.%s (expired=%d, deleted_blobs=%d)", st.Namespace, st.Name, exp, del),
		}, nil

	case *RollbackTableStmt:
		meta, err := e.cat.RollbackToVersion(ctx, st.Namespace, st.Name, st.Version)
		if err != nil {
			return ResultSet{}, err
		}
		return ResultSet{Message: fmt.Sprintf("ROLLED BACK %s.%s TO VERSION %d (new version=%d)", st.Namespace, st.Name, st.Version, meta.Version)}, nil

	case *InsertStmt:
		return e.execInsert(ctx, st, ctes)

	case *ExplainStmt:
		return e.execExplain(ctx, st.Query)

	case *SelectStmt:
		return e.execSelect(ctx, st, ctes)

	default:
		return ResultSet{}, fmt.Errorf("sql: unsupported statement %T", s)
	}
}

func (e *Engine) execInsert(ctx context.Context, st *InsertStmt, ctes map[string]ResultSet) (ResultSet, error) {
	meta, err := e.cat.LoadTable(ctx, st.Namespace, st.Name)
	if err != nil {
		return ResultSet{}, err
	}
	var srcRows [][]columnar.Value
	if st.Select != nil {
		res, err := e.execSelect(ctx, st.Select, ctes)
		if err != nil {
			return ResultSet{}, err
		}
		srcRows = res.Rows
	} else {
		for _, exprRow := range st.Values {
			row := make([]columnar.Value, len(exprRow))
			for i, ex := range exprRow {
				v, err := evalScalarExpr(ex, nil, nil)
				if err != nil {
					return ResultSet{}, err
				}
				row[i] = v
			}
			srcRows = append(srcRows, row)
		}
	}

	// Map named target columns if provided (missing columns default to NULL)
	if len(st.Columns) > 0 {
		colPos := make(map[string]int, len(meta.Schema))
		for i, c := range meta.Schema {
			colPos[c.Name] = i
		}
		aligned := make([][]columnar.Value, len(srcRows))
		for rIdx, sr := range srcRows {
			if len(sr) != len(st.Columns) {
				return ResultSet{}, fmt.Errorf("sql: INSERT column count mismatch (%d vs %d)", len(st.Columns), len(sr))
			}
			full := make([]columnar.Value, len(meta.Schema))
			for i := range full {
				full[i] = columnar.NullVal()
			}
			for ci, cname := range st.Columns {
				pos, ok := colPos[cname]
				if !ok {
					return ResultSet{}, fmt.Errorf("sql: unknown column %q", cname)
				}
				full[pos] = sr[ci]
			}
			aligned[rIdx] = full
		}
		srcRows = aligned
	}

	updated, n, err := e.cat.AppendRows(ctx, st.Namespace, st.Name, srcRows, false)
	if err != nil {
		return ResultSet{}, err
	}
	return ResultSet{
		Message: fmt.Sprintf("INSERTED %d ROWS (version=%d)", n, updated.Version),
	}, nil
}

func (e *Engine) execExplain(ctx context.Context, sel *SelectStmt) (ResultSet, error) {
	var lines []string
	if sel.From == nil {
		lines = append(lines, "LiteralProjection (no table scan)")
	} else if sel.From.TVFName != "" {
		lines = append(lines, fmt.Sprintf("FederatedTVFScan(%s)", sel.From.TVFName))
	} else {
		preds := extractPushdownPredicates(sel.Where, sel.From.Alias)
		plan, err := e.cat.PlanScan(ctx, sel.From.Namespace, sel.From.Name, sel.From.Version, sel.From.AsOfTS, preds)
		if err != nil {
			return ResultSet{}, err
		}
		needed := collectNeededColumns(sel)
		lines = append(lines, fmt.Sprintf("TableScan(%s.%s, version=%d, total_files=%d, pruned_partition=%d, pruned_zonemap_bloom=%d, selected_files=%d)",
			plan.Meta.Namespace, plan.Meta.Name, plan.Snapshot.Version, plan.TotalFiles, plan.PrunedByPart, plan.PrunedByStat, len(plan.Selected)))
		if len(needed) > 0 {
			lines = append(lines, fmt.Sprintf("ColumnarProjectionPushdown(columns=%v)", needed))
		}
	}
	for _, j := range sel.Joins {
		lines = append(lines, fmt.Sprintf("HashJoin(%s JOIN %s.%s)", j.Type, j.Right.Namespace, j.Right.Name))
	}
	if len(sel.GroupBy) > 0 {
		lines = append(lines, fmt.Sprintf("HashAggregate(group_by=%d)", len(sel.GroupBy)))
	}
	if len(sel.OrderBy) > 0 {
		lines = append(lines, fmt.Sprintf("Sort(keys=%d)", len(sel.OrderBy)))
	}
	if sel.Limit >= 0 {
		lines = append(lines, fmt.Sprintf("Limit(%d, offset=%d)", sel.Limit, sel.Offset))
	}
	rows := make([][]columnar.Value, len(lines))
	for i, l := range lines {
		rows[i] = []columnar.Value{columnar.StringVal(l)}
	}
	return ResultSet{Columns: []columnar.ColumnSchema{{Name: "plan", Type: columnar.TypeString}}, Rows: rows}, nil
}

// --- Row Scope for Expression Evaluation ---

type rowSchema struct {
	cols     []columnar.ColumnSchema
	byName   map[string]int
	byQual   map[string]int // "alias.col" -> idx
	qualPref []string       // table/alias per column
}

func makeRowSchema(cols []columnar.ColumnSchema, tableAlias string) *rowSchema {
	rs := &rowSchema{
		cols:     cols,
		byName:   make(map[string]int, len(cols)),
		byQual:   make(map[string]int, len(cols)),
		qualPref: make([]string, len(cols)),
	}
	for i, c := range cols {
		ln := strings.ToLower(c.Name)
		if _, exists := rs.byName[ln]; !exists {
			rs.byName[ln] = i
		}
		if tableAlias != "" {
			rs.qualPref[i] = strings.ToLower(tableAlias)
			rs.byQual[strings.ToLower(tableAlias)+"."+ln] = i
		}
	}
	return rs
}

func mergeRowSchema(left, right *rowSchema) *rowSchema {
	total := len(left.cols) + len(right.cols)
	rs := &rowSchema{
		cols:     make([]columnar.ColumnSchema, 0, total),
		byName:   make(map[string]int, total),
		byQual:   make(map[string]int, total),
		qualPref: make([]string, 0, total),
	}
	for i, c := range left.cols {
		rs.cols = append(rs.cols, c)
		rs.qualPref = append(rs.qualPref, left.qualPref[i])
		ln := strings.ToLower(c.Name)
		if _, exists := rs.byName[ln]; !exists {
			rs.byName[ln] = i
		}
		if left.qualPref[i] != "" {
			rs.byQual[left.qualPref[i]+"."+ln] = i
		}
	}
	off := len(left.cols)
	for i, c := range right.cols {
		idx := off + i
		rs.cols = append(rs.cols, c)
		rs.qualPref = append(rs.qualPref, right.qualPref[i])
		ln := strings.ToLower(c.Name)
		if _, exists := rs.byName[ln]; !exists {
			rs.byName[ln] = idx
		}
		if right.qualPref[i] != "" {
			rs.byQual[right.qualPref[i]+"."+ln] = idx
		}
	}
	return rs
}

func (rs *rowSchema) lookup(table, name string) (int, bool) {
	if rs == nil {
		return -1, false
	}
	ln := strings.ToLower(name)
	if table != "" {
		if idx, ok := rs.byQual[strings.ToLower(table)+"."+ln]; ok {
			return idx, true
		}
	}
	idx, ok := rs.byName[ln]
	return idx, ok
}

// --- Predicate & Projection Pushdown ---

func extractPushdownPredicates(where Expr, tableAlias string) []catalog.Predicate {
	if where == nil {
		return nil
	}
	var out []catalog.Predicate
	var walk func(ex Expr)
	walk = func(ex Expr) {
		be, ok := ex.(*BinaryExpr)
		if !ok {
			return
		}
		if be.Op == "AND" {
			walk(be.Left)
			walk(be.Right)
			return
		}
		switch be.Op {
		case "=", "!=", "<", "<=", ">", ">=":
			if cr, ok := be.Left.(*ColRefExpr); ok {
				if lit, ok := be.Right.(*LiteralExpr); ok {
					if cr.Table == "" || tableAlias == "" || strings.EqualFold(cr.Table, tableAlias) {
						out = append(out, catalog.Predicate{Column: cr.Name, Op: be.Op, Value: lit.Val})
					}
				}
			}
		}
	}
	walk(where)
	return out
}

func collectNeededColumns(sel *SelectStmt) []string {
	// If SELECT * or joins exist, load all columns safely
	if len(sel.Joins) > 0 {
		return nil
	}
	for _, it := range sel.Items {
		if it.Star {
			return nil
		}
	}
	seen := make(map[string]bool)
	var walk func(ex Expr)
	walk = func(ex Expr) {
		if ex == nil {
			return
		}
		switch x := ex.(type) {
		case *ColRefExpr:
			seen[x.Name] = true
		case *BinaryExpr:
			walk(x.Left)
			walk(x.Right)
		case *UnaryExpr:
			walk(x.Expr)
		case *IsNullExpr:
			walk(x.Expr)
		case *InExpr:
			walk(x.Expr)
			for _, l := range x.List {
				walk(l)
			}
		case *BetweenExpr:
			walk(x.Expr)
			walk(x.Low)
			walk(x.High)
		case *CaseExpr:
			for _, w := range x.Whens {
				walk(w.Cond)
				walk(w.Then)
			}
			walk(x.Else)
		case *FuncExpr:
			for _, a := range x.Args {
				walk(a)
			}
			if x.Over != nil {
				for _, pe := range x.Over.PartitionBy {
					walk(pe)
				}
				for _, oe := range x.Over.OrderBy {
					walk(oe.Expr)
				}
			}
		}
	}
	for _, it := range sel.Items {
		walk(it.Expr)
	}
	walk(sel.Where)
	for _, g := range sel.GroupBy {
		walk(g)
	}
	walk(sel.Having)
	for _, o := range sel.OrderBy {
		walk(o.Expr)
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (e *Engine) loadTableRef(ctx context.Context, tr TableRef, ctes map[string]ResultSet, preds []catalog.Predicate, neededCols []string) (*rowSchema, [][]columnar.Value, error) {
	alias := tr.Alias
	if alias == "" {
		alias = tr.Name
		if tr.TVFName != "" {
			alias = tr.TVFName
		}
	}
	if tr.TVFName != "" {
		res, err := e.evalTVF(ctx, tr)
		if err != nil {
			return nil, nil, err
		}
		return makeRowSchema(res.Columns, alias), res.Rows, nil
	}
	if tr.Namespace == "default" {
		if cteRes, ok := ctes[tr.Name]; ok {
			return makeRowSchema(cteRes.Columns, alias), cteRes.Rows, nil
		}
	}
	plan, err := e.cat.PlanScan(ctx, tr.Namespace, tr.Name, tr.Version, tr.AsOfTS, preds)
	if err != nil {
		return nil, nil, err
	}

	// Determine effective schema (projected or full)
	outSchema := plan.Meta.Schema
	if len(neededCols) > 0 {
		want := make(map[string]bool, len(neededCols))
		for _, nc := range neededCols {
			want[strings.ToLower(nc)] = true
		}
		var proj []columnar.ColumnSchema
		for _, c := range plan.Meta.Schema {
			if want[strings.ToLower(c.Name)] {
				proj = append(proj, c)
			}
		}
		if len(proj) > 0 {
			outSchema = proj
		} else {
			neededCols = nil
		}
	}
	if len(plan.Selected) == 0 {
		return makeRowSchema(outSchema, alias), nil, nil
	}

	// Parallel scan across selected FLK1 files (bounded concurrency)
	batches := make([]columnar.Batch, len(plan.Selected))
	var firstErr error
	var errMu sync.Mutex
	workers := 4
	if workers > len(plan.Selected) {
		workers = len(plan.Selected)
	}
	ch := make(chan int, len(plan.Selected))
	for i := range plan.Selected {
		ch <- i
	}
	close(ch)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range ch {
				b, rerr := e.cat.ReadDataFile(ctx, plan.Selected[idx], plan.Meta.Schema, neededCols)
				if rerr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = rerr
					}
					errMu.Unlock()
					return
				}
				batches[idx] = b
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, nil, firstErr
	}

	totalRows := 0
	for _, b := range batches {
		totalRows += b.NumRows
	}
	rows := make([][]columnar.Value, 0, totalRows)
	for _, b := range batches {
		for r := 0; r < b.NumRows; r++ {
			row := make([]columnar.Value, len(b.Schema))
			for c := range b.Schema {
				row[c] = b.Columns[c][r]
			}
			rows = append(rows, row)
		}
	}
	return makeRowSchema(outSchema, alias), rows, nil
}

// --- SELECT Execution Pipeline ---

func (e *Engine) execSelect(ctx context.Context, sel *SelectStmt, parentCTEs map[string]ResultSet) (ResultSet, error) {
	ctes := make(map[string]ResultSet, len(parentCTEs)+len(sel.CTEs))
	for k, v := range parentCTEs {
		ctes[k] = v
	}
	for _, cte := range sel.CTEs {
		res, err := e.execSelect(ctx, cte.Query, ctes)
		if err != nil {
			return ResultSet{}, err
		}
		ctes[cte.Name] = res
	}

	// SELECT without FROM (e.g. SELECT 1+1, SELECT version())
	if sel.From == nil {
		cols := make([]columnar.ColumnSchema, len(sel.Items))
		row := make([]columnar.Value, len(sel.Items))
		for i, it := range sel.Items {
			v, err := evalScalarExpr(it.Expr, nil, nil)
			if err != nil {
				return ResultSet{}, err
			}
			name := it.Alias
			if name == "" {
				name = exprDefaultName(it.Expr, i)
			}
			dt := v.Type
			if dt == "" {
				dt = columnar.TypeString
			}
			cols[i] = columnar.ColumnSchema{Name: name, Type: dt}
			row[i] = v
		}
		return ResultSet{Columns: cols, Rows: [][]columnar.Value{row}}, nil
	}

	preds := extractPushdownPredicates(sel.Where, sel.From.Alias)
	needed := collectNeededColumns(sel)
	rs, rows, err := e.loadTableRef(ctx, *sel.From, ctes, preds, needed)
	if err != nil {
		return ResultSet{}, err
	}

	// Execute JOINs (Hash Join for equi-join ON a = b, Nested Loop fallback for non-equi)
	for _, jc := range sel.Joins {
		rrs, rrows, err := e.loadTableRef(ctx, jc.Right, ctes, nil, nil)
		if err != nil {
			return ResultSet{}, err
		}
		rs, rows, err = execJoin(jc.Type, rs, rows, rrs, rrows, jc.On)
		if err != nil {
			return ResultSet{}, err
		}
	}

	// WHERE filter
	if sel.Where != nil {
		filtered := rows[:0]
		for _, row := range rows {
			v, err := evalScalarExpr(sel.Where, rs, row)
			if err != nil {
				return ResultSet{}, err
			}
			if !v.Null && v.Bool {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}

	// Determine whether query uses GROUP BY / Aggregates or Window Functions
	hasAgg := len(sel.GroupBy) > 0
	hasWin := false
	for _, it := range sel.Items {
		if containsAggregate(it.Expr) {
			hasAgg = true
		}
		if containsWindow(it.Expr) {
			hasWin = true
		}
	}

	var outCols []columnar.ColumnSchema
	var outRows [][]columnar.Value
	var outSchema *rowSchema

	if hasAgg {
		outCols, outRows, err = execAggregate(sel, rs, rows)
		if err != nil {
			return ResultSet{}, err
		}
		outSchema = makeRowSchema(outCols, "")
		if hasWin {
			winVals, err := evalWindowFunctions(sel.Items, outSchema, outRows)
			if err != nil {
				return ResultSet{}, err
			}
			for ri, row := range outRows {
				for ci, it := range sel.Items {
					if !containsWindow(it.Expr) {
						continue
					}
					v, err := evalScalarWithWindows(it.Expr, outSchema, row, ri, winVals)
					if err != nil {
						return ResultSet{}, err
					}
					row[ci] = v
				}
			}
		}
	} else {
		var winVals map[*FuncExpr][]columnar.Value
		if hasWin {
			winVals, err = evalWindowFunctions(sel.Items, rs, rows)
			if err != nil {
				return ResultSet{}, err
			}
		}
		// Build projection columns
		for idx, it := range sel.Items {
			if it.Star {
				outCols = append(outCols, rs.cols...)
				continue
			}
			name := it.Alias
			if name == "" {
				name = exprDefaultName(it.Expr, idx)
			}
			outCols = append(outCols, columnar.ColumnSchema{Name: name, Type: inferExprType(it.Expr, rs)})
		}
		outRows = make([][]columnar.Value, len(rows))
		for ri, row := range rows {
			prow := make([]columnar.Value, 0, len(outCols))
			for _, it := range sel.Items {
				if it.Star {
					prow = append(prow, row...)
					continue
				}
				v, err := evalScalarWithWindows(it.Expr, rs, row, ri, winVals)
				if err != nil {
					return ResultSet{}, err
				}
				prow = append(prow, v)
			}
			outRows[ri] = prow
		}
		outSchema = makeRowSchema(outCols, "")
	}

	// DISTINCT
	if sel.Distinct {
		seen := make(map[string]bool, len(outRows))
		dedup := outRows[:0]
		for _, row := range outRows {
			k := rowTupleKey(row)
			if !seen[k] {
				seen[k] = true
				dedup = append(dedup, row)
			}
		}
		outRows = dedup
	}

	// ORDER BY (evaluates against projected schema, falling back to pre-projection if needed)
	if len(sel.OrderBy) > 0 {
		sort.SliceStable(outRows, func(i, j int) bool {
			for _, oi := range sel.OrderBy {
				vi, _ := evalScalarExpr(oi.Expr, outSchema, outRows[i])
				vj, _ := evalScalarExpr(oi.Expr, outSchema, outRows[j])
				cmp := columnar.CompareValues(vi, vj)
				if cmp != 0 {
					if oi.Desc {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return false
		})
	}

	// OFFSET & LIMIT
	if sel.Offset > 0 {
		if sel.Offset >= len(outRows) {
			outRows = nil
		} else {
			outRows = outRows[sel.Offset:]
		}
	}
	if sel.Limit >= 0 && len(outRows) > sel.Limit {
		outRows = outRows[:sel.Limit]
	}

	return ResultSet{Columns: outCols, Rows: outRows}, nil
}

// --- Hash Join & Nested Loop Join ---

func execJoin(joinType string, lrs *rowSchema, lrows [][]columnar.Value, rrs *rowSchema, rrows [][]columnar.Value, on Expr) (*rowSchema, [][]columnar.Value, error) {
	merged := mergeRowSchema(lrs, rrs)
	nullRight := make([]columnar.Value, len(rrs.cols))
	for i, c := range rrs.cols {
		nullRight[i] = columnar.Value{Null: true, Type: c.Type}
	}
	nullLeft := make([]columnar.Value, len(lrs.cols))
	for i, c := range lrs.cols {
		nullLeft[i] = columnar.Value{Null: true, Type: c.Type}
	}

	// Fast-path Hash Join for equi-join ON leftCol = rightCol
	if be, ok := on.(*BinaryExpr); ok && be.Op == "=" {
		if lc, ok1 := be.Left.(*ColRefExpr); ok1 {
			if rc, ok2 := be.Right.(*ColRefExpr); ok2 {
				lIdx, lOk := lrs.lookup(lc.Table, lc.Name)
				rIdx, rOk := rrs.lookup(rc.Table, rc.Name)
				if !(lOk && rOk) {
					lIdx, lOk = lrs.lookup(rc.Table, rc.Name)
					rIdx, rOk = rrs.lookup(lc.Table, lc.Name)
				}
				if lOk && rOk {
					hashTbl := make(map[string][]int, len(rrows))
					for ri, rr := range rrows {
						if !rr[rIdx].Null {
							k := rr[rIdx].String()
							hashTbl[k] = append(hashTbl[k], ri)
						}
					}
					var out [][]columnar.Value
					rightMatched := make([]bool, len(rrows))
					for _, lr := range lrows {
						matched := false
						if !lr[lIdx].Null {
							for _, ri := range hashTbl[lr[lIdx].String()] {
								if columnar.CompareValues(lr[lIdx], rrows[ri][rIdx]) == 0 {
									comb := make([]columnar.Value, 0, len(lr)+len(rrows[ri]))
									comb = append(comb, lr...)
									comb = append(comb, rrows[ri]...)
									out = append(out, comb)
									rightMatched[ri] = true
									matched = true
								}
							}
						}
						if !matched && joinType == "LEFT" {
							comb := make([]columnar.Value, 0, len(lr)+len(nullRight))
							comb = append(comb, lr...)
							comb = append(comb, nullRight...)
							out = append(out, comb)
						}
					}
					if joinType == "RIGHT" {
						for ri, rr := range rrows {
							if !rightMatched[ri] {
								comb := make([]columnar.Value, 0, len(nullLeft)+len(rr))
								comb = append(comb, nullLeft...)
								comb = append(comb, rr...)
								out = append(out, comb)
							}
						}
					}
					return merged, out, nil
				}
			}
		}
	}

	// Fallback Nested Loop Join for general ON predicates
	var out [][]columnar.Value
	rightMatched := make([]bool, len(rrows))
	for _, lr := range lrows {
		matched := false
		for ri, rr := range rrows {
			comb := make([]columnar.Value, 0, len(lr)+len(rr))
			comb = append(comb, lr...)
			comb = append(comb, rr...)
			v, err := evalScalarExpr(on, merged, comb)
			if err != nil {
				return nil, nil, err
			}
			if !v.Null && v.Bool {
				out = append(out, comb)
				rightMatched[ri] = true
				matched = true
			}
		}
		if !matched && joinType == "LEFT" {
			comb := make([]columnar.Value, 0, len(lr)+len(nullRight))
			comb = append(comb, lr...)
			comb = append(comb, nullRight...)
			out = append(out, comb)
		}
	}
	if joinType == "RIGHT" {
		for ri, rr := range rrows {
			if !rightMatched[ri] {
				comb := make([]columnar.Value, 0, len(nullLeft)+len(rr))
				comb = append(comb, nullLeft...)
				comb = append(comb, rr...)
				out = append(out, comb)
			}
		}
	}
	return merged, out, nil
}

// --- Aggregation & Window Functions ---

func isAggName(name string) bool {
	switch strings.ToUpper(name) {
	case "COUNT", "SUM", "AVG", "MIN", "MAX":
		return true
	}
	return false
}

func containsAggregate(ex Expr) bool {
	if ex == nil {
		return false
	}
	switch x := ex.(type) {
	case *FuncExpr:
		if x.Over != nil {
			return false
		}
		if isAggName(x.Name) {
			return true
		}
		for _, a := range x.Args {
			if containsAggregate(a) {
				return true
			}
		}
	case *BinaryExpr:
		return containsAggregate(x.Left) || containsAggregate(x.Right)
	case *UnaryExpr:
		return containsAggregate(x.Expr)
	case *CaseExpr:
		for _, w := range x.Whens {
			if containsAggregate(w.Cond) || containsAggregate(w.Then) {
				return true
			}
		}
		return containsAggregate(x.Else)
	}
	return false
}

func containsWindow(ex Expr) bool {
	if ex == nil {
		return false
	}
	switch x := ex.(type) {
	case *FuncExpr:
		return x.Over != nil
	case *BinaryExpr:
		return containsWindow(x.Left) || containsWindow(x.Right)
	case *UnaryExpr:
		return containsWindow(x.Expr)
	}
	return false
}

func execAggregate(sel *SelectStmt, rs *rowSchema, rows [][]columnar.Value) ([]columnar.ColumnSchema, [][]columnar.Value, error) {
	type groupBucket struct {
		rows [][]columnar.Value
	}
	var order []string
	buckets := make(map[string]*groupBucket)
	if len(sel.GroupBy) == 0 {
		buckets[""] = &groupBucket{rows: rows}
		order = []string{""}
	} else {
		for _, row := range rows {
			vals := make([]columnar.Value, len(sel.GroupBy))
			for i, ge := range sel.GroupBy {
				v, err := evalScalarExpr(ge, rs, row)
				if err != nil {
					return nil, nil, err
				}
				vals[i] = v
			}
			k := rowTupleKey(vals)
			b := buckets[k]
			if b == nil {
				b = &groupBucket{}
				buckets[k] = b
				order = append(order, k)
			}
			b.rows = append(b.rows, row)
		}
	}

	cols := make([]columnar.ColumnSchema, len(sel.Items))
	for i, it := range sel.Items {
		name := it.Alias
		if name == "" {
			name = exprDefaultName(it.Expr, i)
		}
		cols[i] = columnar.ColumnSchema{Name: name, Type: inferExprType(it.Expr, rs)}
	}

	var outRows [][]columnar.Value
	for _, k := range order {
		grpRows := buckets[k].rows
		if sel.Having != nil {
			hv, err := evalAggExpr(sel.Having, rs, grpRows)
			if err != nil {
				return nil, nil, err
			}
			if hv.Null || !hv.Bool {
				continue
			}
		}
		row := make([]columnar.Value, len(sel.Items))
		for i, it := range sel.Items {
			if containsWindow(it.Expr) {
				row[i] = columnar.NullVal()
				continue
			}
			v, err := evalAggExpr(it.Expr, rs, grpRows)
			if err != nil {
				return nil, nil, err
			}
			row[i] = v
		}
		outRows = append(outRows, row)
	}
	return cols, outRows, nil
}

func evalAggExpr(ex Expr, rs *rowSchema, grpRows [][]columnar.Value) (columnar.Value, error) {
	switch x := ex.(type) {
	case *FuncExpr:
		if x.Over == nil && isAggName(x.Name) {
			return computeAggFunc(x, rs, grpRows)
		}
		args := make([]columnar.Value, len(x.Args))
		for i, a := range x.Args {
			v, err := evalAggExpr(a, rs, grpRows)
			if err != nil {
				return columnar.NullVal(), err
			}
			args[i] = v
		}
		return evalScalarFunc(x.Name, args)
	case *BinaryExpr:
		l, err := evalAggExpr(x.Left, rs, grpRows)
		if err != nil {
			return columnar.NullVal(), err
		}
		r, err := evalAggExpr(x.Right, rs, grpRows)
		if err != nil {
			return columnar.NullVal(), err
		}
		return evalBinaryVals(x.Op, l, r)
	case *UnaryExpr:
		v, err := evalAggExpr(x.Expr, rs, grpRows)
		if err != nil {
			return columnar.NullVal(), err
		}
		return evalUnaryVal(x.Op, v)
	default:
		if len(grpRows) == 0 {
			return columnar.NullVal(), nil
		}
		return evalScalarExpr(ex, rs, grpRows[0])
	}
}

func computeAggFunc(fn *FuncExpr, rs *rowSchema, grpRows [][]columnar.Value) (columnar.Value, error) {
	switch fn.Name {
	case "COUNT":
		if fn.Star {
			return columnar.IntVal(int64(len(grpRows))), nil
		}
		seen := make(map[string]bool)
		var cnt int64
		for _, r := range grpRows {
			v, err := evalScalarExpr(fn.Args[0], rs, r)
			if err != nil {
				return columnar.NullVal(), err
			}
			if v.Null {
				continue
			}
			if fn.Distinct {
				k := v.String()
				if seen[k] {
					continue
				}
				seen[k] = true
			}
			cnt++
		}
		return columnar.IntVal(cnt), nil

	case "SUM", "AVG":
		var sum float64
		var cnt int64
		allInt := true
		var intSum int64
		for _, r := range grpRows {
			v, err := evalScalarExpr(fn.Args[0], rs, r)
			if err != nil {
				return columnar.NullVal(), err
			}
			if v.Null {
				continue
			}
			if v.Type == columnar.TypeInt64 {
				intSum += v.I64
				sum += float64(v.I64)
			} else if f, ok := v.AsFloat(); ok {
				allInt = false
				sum += f
			}
			cnt++
		}
		if cnt == 0 {
			return columnar.NullVal(), nil
		}
		if fn.Name == "AVG" {
			return columnar.FloatVal(sum / float64(cnt)), nil
		}
		if allInt {
			return columnar.IntVal(intSum), nil
		}
		return columnar.FloatVal(sum), nil

	case "MIN", "MAX":
		var best columnar.Value
		has := false
		for _, r := range grpRows {
			v, err := evalScalarExpr(fn.Args[0], rs, r)
			if err != nil {
				return columnar.NullVal(), err
			}
			if v.Null {
				continue
			}
			if !has {
				best = v
				has = true
			} else {
				cmp := columnar.CompareValues(v, best)
				if (fn.Name == "MIN" && cmp < 0) || (fn.Name == "MAX" && cmp > 0) {
					best = v
				}
			}
		}
		if !has {
			return columnar.NullVal(), nil
		}
		return best, nil
	}
	return columnar.NullVal(), fmt.Errorf("sql: unknown aggregate %s", fn.Name)
}

func evalWindowFunctions(items []SelectItem, rs *rowSchema, rows [][]columnar.Value) (map[*FuncExpr][]columnar.Value, error) {
	result := make(map[*FuncExpr][]columnar.Value)
	var collect func(ex Expr)
	var funcs []*FuncExpr
	collect = func(ex Expr) {
		switch x := ex.(type) {
		case *FuncExpr:
			if x.Over != nil {
				funcs = append(funcs, x)
			}
		case *BinaryExpr:
			collect(x.Left)
			collect(x.Right)
		case *UnaryExpr:
			collect(x.Expr)
		}
	}
	for _, it := range items {
		collect(it.Expr)
	}
	for _, fn := range funcs {
		vals := make([]columnar.Value, len(rows))
		// Partition row indices
		parts := make(map[string][]int)
		for ri, row := range rows {
			var pvals []columnar.Value
			for _, pe := range fn.Over.PartitionBy {
				v, err := evalScalarExpr(pe, rs, row)
				if err != nil {
					return nil, err
				}
				pvals = append(pvals, v)
			}
			pk := rowTupleKey(pvals)
			parts[pk] = append(parts[pk], ri)
		}
		for _, idxs := range parts {
			if len(fn.Over.OrderBy) > 0 {
				sort.SliceStable(idxs, func(a, b int) bool {
					for _, oi := range fn.Over.OrderBy {
						va, _ := evalScalarExpr(oi.Expr, rs, rows[idxs[a]])
						vb, _ := evalScalarExpr(oi.Expr, rs, rows[idxs[b]])
						cmp := columnar.CompareValues(va, vb)
						if cmp != 0 {
							if oi.Desc {
								return cmp > 0
							}
							return cmp < 0
						}
					}
					return false
				})
			}
			switch fn.Name {
			case "ROW_NUMBER":
				for pos, ri := range idxs {
					vals[ri] = columnar.IntVal(int64(pos + 1))
				}
			case "RANK":
				rank := 1
				for pos, ri := range idxs {
					if pos > 0 && len(fn.Over.OrderBy) > 0 {
						same := true
						for _, oi := range fn.Over.OrderBy {
							vp, _ := evalScalarExpr(oi.Expr, rs, rows[idxs[pos-1]])
							vc, _ := evalScalarExpr(oi.Expr, rs, rows[ri])
							if columnar.CompareValues(vp, vc) != 0 {
								same = false
								break
							}
						}
						if !same {
							rank = pos + 1
						}
					}
					vals[ri] = columnar.IntVal(int64(rank))
				}
			case "SUM", "AVG", "COUNT":
				partRows := make([][]columnar.Value, len(idxs))
				for p, ri := range idxs {
					partRows[p] = rows[ri]
				}
				aggVal, err := computeAggFunc(fn, rs, partRows)
				if err != nil {
					return nil, err
				}
				for _, ri := range idxs {
					vals[ri] = aggVal
				}
			}
		}
		result[fn] = vals
	}
	return result, nil
}

// --- Scalar Expression Evaluator ---

func evalScalarExpr(ex Expr, rs *rowSchema, row []columnar.Value) (columnar.Value, error) {
	return evalScalarWithWindows(ex, rs, row, 0, nil)
}

func evalScalarWithWindows(ex Expr, rs *rowSchema, row []columnar.Value, rowIdx int, winVals map[*FuncExpr][]columnar.Value) (columnar.Value, error) {
	switch x := ex.(type) {
	case *LiteralExpr:
		return x.Val, nil
	case *ColRefExpr:
		idx, ok := rs.lookup(x.Table, x.Name)
		if !ok {
			return columnar.NullVal(), fmt.Errorf("sql: unknown column %q", x.Name)
		}
		return row[idx], nil
	case *UnaryExpr:
		v, err := evalScalarWithWindows(x.Expr, rs, row, rowIdx, winVals)
		if err != nil {
			return columnar.NullVal(), err
		}
		return evalUnaryVal(x.Op, v)
	case *IsNullExpr:
		v, err := evalScalarWithWindows(x.Expr, rs, row, rowIdx, winVals)
		if err != nil {
			return columnar.NullVal(), err
		}
		res := v.Null
		if x.Not {
			res = !res
		}
		return columnar.BoolVal(res), nil
	case *InExpr:
		v, err := evalScalarWithWindows(x.Expr, rs, row, rowIdx, winVals)
		if err != nil {
			return columnar.NullVal(), err
		}
		if v.Null {
			return columnar.BoolVal(false), nil
		}
		found := false
		for _, item := range x.List {
			iv, err := evalScalarWithWindows(item, rs, row, rowIdx, winVals)
			if err != nil {
				return columnar.NullVal(), err
			}
			if !iv.Null && columnar.CompareValues(v, iv) == 0 {
				found = true
				break
			}
		}
		if x.Not {
			found = !found
		}
		return columnar.BoolVal(found), nil
	case *BetweenExpr:
		v, err := evalScalarWithWindows(x.Expr, rs, row, rowIdx, winVals)
		if err != nil {
			return columnar.NullVal(), err
		}
		lo, err := evalScalarWithWindows(x.Low, rs, row, rowIdx, winVals)
		if err != nil {
			return columnar.NullVal(), err
		}
		hi, err := evalScalarWithWindows(x.High, rs, row, rowIdx, winVals)
		if err != nil {
			return columnar.NullVal(), err
		}
		in := !v.Null && columnar.CompareValues(v, lo) >= 0 && columnar.CompareValues(v, hi) <= 0
		if x.Not {
			in = !in
		}
		return columnar.BoolVal(in), nil
	case *CaseExpr:
		for _, w := range x.Whens {
			cv, err := evalScalarWithWindows(w.Cond, rs, row, rowIdx, winVals)
			if err != nil {
				return columnar.NullVal(), err
			}
			if !cv.Null && cv.Bool {
				return evalScalarWithWindows(w.Then, rs, row, rowIdx, winVals)
			}
		}
		if x.Else != nil {
			return evalScalarWithWindows(x.Else, rs, row, rowIdx, winVals)
		}
		return columnar.NullVal(), nil
	case *BinaryExpr:
		if x.Op == "AND" {
			lv, err := evalScalarWithWindows(x.Left, rs, row, rowIdx, winVals)
			if err != nil || lv.Null || !lv.Bool {
				return columnar.BoolVal(false), err
			}
			rv, err := evalScalarWithWindows(x.Right, rs, row, rowIdx, winVals)
			if err != nil {
				return columnar.NullVal(), err
			}
			return columnar.BoolVal(!rv.Null && rv.Bool), nil
		}
		if x.Op == "OR" {
			lv, err := evalScalarWithWindows(x.Left, rs, row, rowIdx, winVals)
			if err != nil {
				return columnar.NullVal(), err
			}
			if !lv.Null && lv.Bool {
				return columnar.BoolVal(true), nil
			}
			rv, err := evalScalarWithWindows(x.Right, rs, row, rowIdx, winVals)
			if err != nil {
				return columnar.NullVal(), err
			}
			return columnar.BoolVal(!rv.Null && rv.Bool), nil
		}
		lv, err := evalScalarWithWindows(x.Left, rs, row, rowIdx, winVals)
		if err != nil {
			return columnar.NullVal(), err
		}
		rv, err := evalScalarWithWindows(x.Right, rs, row, rowIdx, winVals)
		if err != nil {
			return columnar.NullVal(), err
		}
		return evalBinaryVals(x.Op, lv, rv)
	case *FuncExpr:
		if x.Over != nil && winVals != nil {
			if arr, ok := winVals[x]; ok && rowIdx < len(arr) {
				return arr[rowIdx], nil
			}
		}
		args := make([]columnar.Value, len(x.Args))
		for i, a := range x.Args {
			v, err := evalScalarWithWindows(a, rs, row, rowIdx, winVals)
			if err != nil {
				return columnar.NullVal(), err
			}
			args[i] = v
		}
		return evalScalarFunc(x.Name, args)
	default:
		return columnar.NullVal(), fmt.Errorf("sql: unsupported expr %T", ex)
	}
}

func evalUnaryVal(op string, v columnar.Value) (columnar.Value, error) {
	if v.Null {
		return columnar.NullVal(), nil
	}
	switch op {
	case "NOT":
		return columnar.BoolVal(!v.Bool), nil
	case "-":
		if v.Type == columnar.TypeInt64 {
			return columnar.IntVal(-v.I64), nil
		}
		if f, ok := v.AsFloat(); ok {
			return columnar.FloatVal(-f), nil
		}
	}
	return columnar.NullVal(), fmt.Errorf("sql: invalid unary op %s", op)
}

func evalBinaryVals(op string, l, r columnar.Value) (columnar.Value, error) {
	if op == "||" {
		return columnar.StringVal(l.String() + r.String()), nil
	}
	if l.Null || r.Null {
		return columnar.NullVal(), nil
	}
	switch op {
	case "=":
		return columnar.BoolVal(columnar.CompareValues(l, r) == 0), nil
	case "!=":
		return columnar.BoolVal(columnar.CompareValues(l, r) != 0), nil
	case "<":
		return columnar.BoolVal(columnar.CompareValues(l, r) < 0), nil
	case "<=":
		return columnar.BoolVal(columnar.CompareValues(l, r) <= 0), nil
	case ">":
		return columnar.BoolVal(columnar.CompareValues(l, r) > 0), nil
	case ">=":
		return columnar.BoolVal(columnar.CompareValues(l, r) >= 0), nil
	case "LIKE":
		return columnar.BoolVal(matchLike(l.String(), r.String())), nil
	case "+", "-", "*", "/", "%":
		if l.Type == columnar.TypeInt64 && r.Type == columnar.TypeInt64 {
			switch op {
			case "+":
				return columnar.IntVal(l.I64 + r.I64), nil
			case "-":
				return columnar.IntVal(l.I64 - r.I64), nil
			case "*":
				return columnar.IntVal(l.I64 * r.I64), nil
			case "/":
				if r.I64 == 0 {
					return columnar.NullVal(), nil
				}
				return columnar.FloatVal(float64(l.I64) / float64(r.I64)), nil
			case "%":
				if r.I64 == 0 {
					return columnar.NullVal(), nil
				}
				return columnar.IntVal(l.I64 % r.I64), nil
			}
		}
		lf, lok := l.AsFloat()
		rf, rok := r.AsFloat()
		if !lok || !rok {
			return columnar.NullVal(), nil
		}
		switch op {
		case "+":
			return columnar.FloatVal(lf + rf), nil
		case "-":
			return columnar.FloatVal(lf - rf), nil
		case "*":
			return columnar.FloatVal(lf * rf), nil
		case "/":
			if rf == 0 {
				return columnar.NullVal(), nil
			}
			return columnar.FloatVal(lf / rf), nil
		case "%":
			if rf == 0 {
				return columnar.NullVal(), nil
			}
			return columnar.FloatVal(math.Mod(lf, rf)), nil
		}
	}
	return columnar.NullVal(), fmt.Errorf("sql: unknown binary operator %s", op)
}

func matchLike(s, pattern string) bool {
	var re strings.Builder
	re.WriteString("^")
	for i := 0; i < len(pattern); i++ {
		switch pattern[i] {
		case '%':
			re.WriteString(".*")
		case '_':
			re.WriteByte('.')
		default:
			re.WriteString(regexp.QuoteMeta(string(pattern[i])))
		}
	}
	re.WriteString("$")
	ok, _ := regexp.MatchString(re.String(), s)
	return ok
}

func evalScalarFunc(name string, args []columnar.Value) (columnar.Value, error) {
	switch name {
	case "VERSION":
		return columnar.StringVal("FStore-Lake 0.1.0 (PostgreSQL 15 compatible, Apache Iceberg v2)"), nil
	case "CURRENT_DATABASE", "CURRENT_SCHEMA":
		return columnar.StringVal("default"), nil
	case "UPPER":
		if len(args) > 0 && !args[0].Null {
			return columnar.StringVal(strings.ToUpper(args[0].String())), nil
		}
		return columnar.NullVal(), nil
	case "LOWER":
		if len(args) > 0 && !args[0].Null {
			return columnar.StringVal(strings.ToLower(args[0].String())), nil
		}
		return columnar.NullVal(), nil
	case "LENGTH", "CHAR_LENGTH":
		if len(args) > 0 && !args[0].Null {
			return columnar.IntVal(int64(len([]rune(args[0].String())))), nil
		}
		return columnar.NullVal(), nil
	case "COALESCE":
		for _, a := range args {
			if !a.Null {
				return a, nil
			}
		}
		return columnar.NullVal(), nil
	case "ABS":
		if len(args) > 0 && !args[0].Null {
			if f, ok := args[0].AsFloat(); ok {
				return columnar.FloatVal(math.Abs(f)), nil
			}
		}
		return columnar.NullVal(), nil
	case "ROUND":
		if len(args) > 0 && !args[0].Null {
			if f, ok := args[0].AsFloat(); ok {
				prec := int64(0)
				if len(args) > 1 {
					prec, _ = args[1].AsInt()
				}
				pow := math.Pow(10, float64(prec))
				return columnar.FloatVal(math.Round(f*pow) / pow), nil
			}
		}
		return columnar.NullVal(), nil
	case "SUBSTR", "SUBSTRING":
		if len(args) >= 2 && !args[0].Null {
			runes := []rune(args[0].String())
			start, _ := args[1].AsInt()
			if start < 1 {
				start = 1
			}
			sIdx := int(start - 1)
			if sIdx >= len(runes) {
				return columnar.StringVal(""), nil
			}
			end := len(runes)
			if len(args) >= 3 {
				l, _ := args[2].AsInt()
				if sIdx+int(l) < end {
					end = sIdx + int(l)
				}
			}
			return columnar.StringVal(string(runes[sIdx:end])), nil
		}
		return columnar.NullVal(), nil
	case "CONCAT":
		var b strings.Builder
		for _, a := range args {
			if !a.Null {
				b.WriteString(a.String())
			}
		}
		return columnar.StringVal(b.String()), nil
	default:
		return columnar.NullVal(), fmt.Errorf("sql: unknown function %s", name)
	}
}

func exprDefaultName(ex Expr, idx int) string {
	switch x := ex.(type) {
	case *ColRefExpr:
		return x.Name
	case *FuncExpr:
		return strings.ToLower(x.Name)
	default:
		return "col_" + strconv.Itoa(idx)
	}
}

func inferExprType(ex Expr, rs *rowSchema) columnar.DataType {
	switch x := ex.(type) {
	case *ColRefExpr:
		if idx, ok := rs.lookup(x.Table, x.Name); ok {
			return rs.cols[idx].Type
		}
	case *LiteralExpr:
		if x.Val.Type != "" {
			return x.Val.Type
		}
	case *FuncExpr:
		switch x.Name {
		case "COUNT", "ROW_NUMBER", "RANK", "LENGTH":
			return columnar.TypeInt64
		case "AVG", "ABS", "ROUND":
			return columnar.TypeFloat64
		case "SUM":
			if len(x.Args) > 0 && inferExprType(x.Args[0], rs) == columnar.TypeInt64 {
				return columnar.TypeInt64
			}
			return columnar.TypeFloat64
		case "MIN", "MAX":
			if len(x.Args) > 0 {
				return inferExprType(x.Args[0], rs)
			}
		}
	}
	return columnar.TypeString
}

func rowTupleKey(vals []columnar.Value) string {
	var b strings.Builder
	for i, v := range vals {
		if i > 0 {
			b.WriteByte('\x1f')
		}
		if v.Null {
			b.WriteString("\x00NULL")
		} else {
			b.WriteString(v.String())
		}
	}
	return b.String()
}
