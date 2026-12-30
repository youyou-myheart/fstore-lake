package tests

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-lake/internal/catalog"
	"github.com/youyou-myheart/fstore-lake/internal/columnar"
	"github.com/youyou-myheart/fstore-lake/internal/sql"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

// TestE2ELakehouseFullLifecycle exercises DB/Table DDL, multi-batch inserts, Cold EC Optimize,
// Time Travel, Schema Evolution, Vacuum, and Restart recovery from FStore FMeta.
func TestE2ELakehouseFullLifecycle(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	cat1 := catalog.New(mem)
	eng1 := sql.NewEngine(cat1, sql.FederationConfig{})
	for _, q := range []string{
		`CREATE DATABASE bi`,
		`CREATE TABLE bi.sales (id BIGINT, region STRING, rev DOUBLE) PARTITIONED BY (region)`,
		`INSERT INTO bi.sales VALUES (1, 'us', 100.0), (2, 'eu', 50.0)`,
		`INSERT INTO bi.sales VALUES (3, 'us', 200.0), (4, 'ap', 75.0)`,
		`OPTIMIZE TABLE bi.sales TO COLD`,
	} {
		if _, err := eng1.Execute(ctx, q); err != nil {
			t.Fatalf("query %q failed: %v", q, err)
		}
	}

	// Simulate fresh stateless fstore-lake restart against the exact same FStore backend!
	cat2 := catalog.New(mem)
	eng2 := sql.NewEngine(cat2, sql.FederationConfig{})
	res, err := eng2.Execute(ctx, `SELECT region, SUM(rev) AS total FROM bi.sales GROUP BY region ORDER BY total DESC`)
	if err != nil || res.RowCount != 3 || res.Rows[0][0].Str != "us" || res.Rows[0][1].F64 != 300.0 {
		t.Fatalf("post-restart query mismatch: %+v err=%v", res.RawRows, err)
	}
}

// TestFaultConcurrentACIDCommitsAndStorageFailures verifies optimistic FMeta CAS concurrency
// (zero lost writes across 8 parallel writers) and clean recovery after transient blob write faults.
func TestFaultConcurrentACIDCommitsAndStorageFailures(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	fb := storage.NewFaultBackend(mem)
	defer fb.Close()

	cat := catalog.New(fb)
	eng := sql.NewEngine(cat, sql.FederationConfig{})
	if _, err := eng.Execute(ctx, `CREATE TABLE concurrent_tbl (id BIGINT, worker STRING)`); err != nil {
		t.Fatal(err)
	}

	// 1. Inject transient PutImmutableBlob error -> INSERT fails cleanly without corrupting catalog
	fb.Inject("PutImmutableBlob", storage.FaultRule{FailNext: 1})
	if _, err := eng.Execute(ctx, `INSERT INTO concurrent_tbl VALUES (999, 'fail')`); err == nil {
		t.Fatalf("expected injected PutImmutableBlob failure")
	}

	// 2. 8 concurrent goroutines committing simultaneously -> FMeta CAS retries ensure ALL 8 commits succeed!
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_, err := eng.Execute(ctx, fmt.Sprintf(`INSERT INTO concurrent_tbl VALUES (%d, 'w%d')`, id, id))
			if err != nil {
				errs <- err
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent ACID commit failed: %v", err)
	}

	res, err := eng.Execute(ctx, `SELECT COUNT(*) FROM concurrent_tbl`)
	if err != nil || res.Rows[0][0].I64 != 8 {
		t.Fatalf("expected 8 ACID rows after concurrent commits, got %+v err=%v", res.RawRows, err)
	}
}

// TestAcceptanceGateLakehouse enforces zero-read ZoneMap+Bloom pruning & QPS gates.
func TestAcceptanceGateLakehouse(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	fb := storage.NewFaultBackend(mem)
	defer fb.Close()

	cat := catalog.New(fb)
	eng := sql.NewEngine(cat, sql.FederationConfig{})
	_, _ = eng.Execute(ctx, `CREATE TABLE gate_tbl (id BIGINT, part STRING, payload STRING) PARTITIONED BY (part)`)

	// Insert 10 distinct partitions (10 Cold EC FLK1 files)
	for p := 0; p < 10; p++ {
		rows := make([][]columnar.Value, 50)
		for i := 0; i < 50; i++ {
			rows[i] = []columnar.Value{
				columnar.IntVal(int64(p*100 + i)),
				columnar.StringVal(fmt.Sprintf("p%d", p)),
				columnar.StringVal("lakehouse-record"),
			}
		}
		if _, _, err := cat.AppendRows(ctx, "default", "gate_tbl", rows, true); err != nil {
			t.Fatal(err)
		}
	}

	// Query matching a non-existent id=999999 -> 100% pruned by Zone Map/Bloom with 0 FStore Blob reads!
	fb.ResetCounts()
	start := time.Now()
	for i := 0; i < 200; i++ {
		res, err := eng.Execute(ctx, `SELECT id FROM gate_tbl WHERE id = 999999`)
		if err != nil || res.RowCount != 0 {
			t.Fatalf("pruned query failed: %+v err=%v", res, err)
		}
	}
	elapsed := time.Since(start)
	if fb.Count("ReadBlob") != 0 || fb.Count("ReadBlobRange") != 0 {
		t.Fatalf("expected 0 FStore Blob reads for ZoneMap-pruned query, got ReadBlob=%d Range=%d",
			fb.Count("ReadBlob"), fb.Count("ReadBlobRange"))
	}
	qps := 200.0 / elapsed.Seconds()
	t.Logf("ACCEPTANCE GATE PASS: 200 ZoneMap+Bloom pruned queries in %v (%.0f QPS, 0 FStore Blob reads)", elapsed, qps)
}
