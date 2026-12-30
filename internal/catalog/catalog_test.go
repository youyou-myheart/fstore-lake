package catalog

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/youyou-myheart/fstore-lake/internal/columnar"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestCatalogACIDTimeTravelOptimizeVacuumAndIcebergREST(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	cat := New(mem)
	schema := []columnar.ColumnSchema{
		{Name: "id", Type: columnar.TypeInt64},
		{Name: "dt", Type: columnar.TypeString},
		{Name: "val", Type: columnar.TypeFloat64},
	}
	meta, err := cat.CreateTable(ctx, "analytics", "events", schema, []string{"dt"}, nil)
	if err != nil || meta.Version != 1 {
		t.Fatalf("create table failed: %+v err=%v", meta, err)
	}

	// Append 3 small batches (versions 2, 3, 4) across 2 partitions
	_, _, err = cat.AppendRows(ctx, "analytics", "events", [][]columnar.Value{
		{columnar.IntVal(1), columnar.StringVal("2026-12-01"), columnar.FloatVal(10.0)},
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = cat.AppendRows(ctx, "analytics", "events", [][]columnar.Value{
		{columnar.IntVal(2), columnar.StringVal("2026-12-01"), columnar.FloatVal(20.0)},
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = cat.AppendRows(ctx, "analytics", "events", [][]columnar.Value{
		{columnar.IntVal(3), columnar.StringVal("2026-12-02"), columnar.FloatVal(30.0)},
	}, false)
	if err != nil {
		t.Fatal(err)
	}

	// Partition pruning: dt = '2026-12-02' prunes the 2 files from 2026-12-01!
	plan, err := cat.PlanScan(ctx, "analytics", "events", 0, 0, []Predicate{
		{Column: "dt", Op: "=", Value: columnar.StringVal("2026-12-02")},
	})
	if err != nil || len(plan.Selected) != 1 || plan.PrunedByPart != 2 {
		t.Fatalf("partition pruning mismatch: %+v err=%v", plan, err)
	}

	// Time travel to version 2 -> only 1 file exists
	planV2, err := cat.PlanScan(ctx, "analytics", "events", 2, 0, nil)
	if err != nil || len(planV2.Selected) != 1 {
		t.Fatalf("time travel v2 failed: %+v err=%v", planV2, err)
	}

	// Schema evolution ADD COLUMN
	if _, err := cat.AddColumn(ctx, "analytics", "events", "note", columnar.TypeString); err != nil {
		t.Fatal(err)
	}

	// OPTIMIZE merges 3 hot files -> 2 cold EC files (1 per partition)
	optMeta, before, after, err := cat.OptimizeTable(ctx, "analytics", "events", true)
	if err != nil || before != 3 || after != 2 {
		t.Fatalf("optimize failed: before=%d after=%d err=%v", before, after, err)
	}
	if optMeta.Snapshots[len(optMeta.Snapshots)-1].Files[0].Tier != storage.TierCold {
		t.Fatalf("expected optimized files in TierCold")
	}

	// VACUUM retaining only latest version physically deletes the 3 superseded hot blobs!
	exp, del, err := cat.VacuumTable(ctx, "analytics", "events", 1)
	if err != nil || exp < 4 || del != 3 {
		t.Fatalf("vacuum mismatch: exp=%d del=%d err=%v", exp, del, err)
	}

	// Iceberg REST Catalog HTTP API check
	mux := http.NewServeMux()
	cat.RegisterIcebergREST(mux)

	req := httptest.NewRequest(http.MethodGet, "/v1/namespaces/analytics/tables/events", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"format-version":2`)) {
		t.Fatalf("Iceberg REST LoadTable failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// Create table via Iceberg REST POST
	createBody, _ := json.Marshal(map[string]any{
		"name": "ice_tbl",
		"schema": map[string]any{
			"fields": []map[string]any{{"id": 1, "name": "k", "type": "long", "required": true}},
		},
	})
	creq := httptest.NewRequest(http.MethodPost, "/v1/namespaces/analytics/tables", bytes.NewReader(createBody))
	crec := httptest.NewRecorder()
	mux.ServeHTTP(crec, creq)
	if crec.Code != http.StatusOK {
		t.Fatalf("Iceberg REST CreateTable failed: code=%d body=%s", crec.Code, crec.Body.String())
	}
}
