package sql

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/youyou-myheart/fstore-lake/internal/catalog"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestHiveANSISQLEndToEndJoinWindowCTECtasTimeTravelAndFederation(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	// Mock sibling FStore ecosystem services for federated SQL TVF testing!
	mockFStream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"records": []map[string]any{
				{"offset": 0, "timestamp_ms": 1700000001000, "key": []byte("u1"), "value": []byte("click")},
				{"offset": 1, "timestamp_ms": 1700000002000, "key": []byte("u2"), "value": []byte("buy")},
			},
		})
	}))
	defer mockFStream.Close()

	mockFTSDB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/loki/") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"result": []map[string]any{{
						"stream":  map[string]string{"service": "fos"},
						"entries": []map[string]any{{"ts_ns": 100, "line": "chunk timeout"}},
					}},
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"result": []map[string]any{{
					"labels":  map[string]string{"__name__": "fstore_qps", "node": "n1"},
					"samples": []map[string]any{{"t": 1000, "v": 420.5}},
				}},
			},
		})
	}))
	defer mockFTSDB.Close()

	mockIndexer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"citations": []map[string]any{
				{"rank": 1, "bucket": "docs", "key": "u1", "chunk_index": 0, "final_score": 0.95, "snippet": "FStore EC design"},
			},
		})
	}))
	defer mockIndexer.Close()

	cat := catalog.New(mem)
	eng := NewEngine(cat, FederationConfig{
		FStreamURL: mockFStream.URL,
		FTSDBURL:   mockFTSDB.URL,
		IndexerURL: mockIndexer.URL,
	})

	exec := func(q string) ResultSet {
		t.Helper()
		res, err := eng.Execute(ctx, q)
		if err != nil {
			t.Fatalf("SQL failed [%s]: %v", q, err)
		}
		return res
	}

	// 1. Hive DDL + Partitioned Table + Inserts
	exec(`CREATE DATABASE IF NOT EXISTS shop`)
	exec(`CREATE TABLE shop.users (uid BIGINT, name STRING, tier STRING)`)
	exec(`INSERT INTO shop.users VALUES (1, 'Alice', 'gold'), (2, 'Bob', 'silver'), (3, 'Cara', 'gold')`)

	exec(`CREATE TABLE shop.orders (oid BIGINT, uid BIGINT, amount DOUBLE, dt STRING) PARTITIONED BY (dt)`)
	exec(`INSERT INTO shop.orders VALUES (101, 1, 120.5, '2026-12-01'), (102, 2, 45.0, '2026-12-01')`)
	exec(`INSERT INTO shop.orders VALUES (103, 1, 80.0, '2026-12-02'), (104, 3, 200.0, '2026-12-02')`)

	// 2. Hash Join + Group By + Having + Order By
	res := exec(`
		SELECT u.tier, COUNT(*) AS cnt, SUM(o.amount) AS total
		FROM shop.orders o
		INNER JOIN shop.users u ON o.uid = u.uid
		GROUP BY u.tier
		HAVING SUM(o.amount) > 50
		ORDER BY total DESC
	`)
	if res.RowCount != 1 || res.Rows[0][0].Str != "gold" || res.Rows[0][1].I64 != 3 || res.Rows[0][2].F64 != 400.5 {
		t.Fatalf("join+agg mismatch: %+v", res.RawRows)
	}

	// 3. CTE + Window Function ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)
	winRes := exec(`
		WITH ranked AS (
			SELECT uid, amount, ROW_NUMBER() OVER (PARTITION BY uid ORDER BY amount DESC) AS rn
			FROM shop.orders
		)
		SELECT uid, amount, rn FROM ranked WHERE rn = 1 ORDER BY uid ASC
	`)
	if winRes.RowCount != 3 || winRes.Rows[0][1].F64 != 120.5 {
		t.Fatalf("CTE+Window mismatch: %+v", winRes.RawRows)
	}

	// 3b. GROUP BY combined with post-aggregation Window Function
	gbWin := exec(`SELECT dt, SUM(amount) AS total, ROW_NUMBER() OVER (ORDER BY dt) AS rn FROM shop.orders GROUP BY dt ORDER BY dt`)
	if gbWin.RowCount != 2 || gbWin.Rows[0][0].Str != "2026-12-01" || gbWin.Rows[0][1].F64 != 165.5 || gbWin.Rows[1][2].I64 != 2 {
		t.Fatalf("GROUP BY + Window mismatch: %+v", gbWin.RawRows)
	}

	// 4. Time Travel (FOR VERSION AS OF 2 only had 2 orders) + ROLLBACK
	ttRes := exec(`SELECT COUNT(*) AS c FROM shop.orders FOR VERSION AS OF 2`)
	if ttRes.Rows[0][0].I64 != 2 {
		t.Fatalf("Time Travel v2 expected 2 rows, got %+v", ttRes.RawRows)
	}

	// 5. EXPLAIN confirms partition pruning
	exp := exec(`EXPLAIN SELECT oid, amount FROM shop.orders WHERE dt = '2026-12-02'`)
	if !strings.Contains(exp.Rows[0][0].Str, "pruned_partition=1") {
		t.Fatalf("expected partition pruning in EXPLAIN, got %+v", exp.RawRows)
	}

	// 6. CTAS + ALTER TABLE ADD COLUMN + OPTIMIZE TO COLD + VACUUM
	exec(`CREATE TABLE shop.gold_orders AS SELECT oid, amount FROM shop.orders WHERE amount >= 100`)
	exec(`ALTER TABLE shop.gold_orders ADD COLUMN tag STRING`)
	opt := exec(`OPTIMIZE TABLE shop.orders TO COLD`)
	if opt.RowCount != 1 {
		t.Fatalf("optimize failed: %+v", opt)
	}
	exec(`VACUUM TABLE shop.orders RETAIN 2 VERSIONS`)

	// 7. Full Ecosystem Federation: Stream-to-Lake ETL + PromQL + LogQL + Vector Multimodal Join!
	exec(`CREATE TABLE shop.stream_ingest (off BIGINT, k STRING, val STRING)`)
	exec(`INSERT INTO shop.stream_ingest SELECT offset, key, value FROM fstream_topic('clicks', 0, 0, 100)`)
	stRes := exec(`SELECT COUNT(*) FROM shop.stream_ingest`)
	if stRes.Rows[0][0].I64 != 2 {
		t.Fatalf("stream-to-lake ETL expected 2 rows, got %+v", stRes.RawRows)
	}
	promRes := exec(`SELECT metric, value FROM ftsdb_query('fstore_qps', 0, 5000)`)
	if promRes.RowCount != 1 || promRes.Rows[0][1].F64 != 420.5 {
		t.Fatalf("ftsdb_query federation failed: %+v", promRes.RawRows)
	}
	logRes := exec(`SELECT service, line FROM ftsdb_logs('{service="fos"}')`)
	if logRes.RowCount != 1 || !strings.Contains(logRes.Rows[0][1].Str, "timeout") {
		t.Fatalf("ftsdb_logs federation failed: %+v", logRes.RawRows)
	}
	vecJoin := exec(`
		SELECT s.k, v.score, v.snippet
		FROM shop.stream_ingest s
		INNER JOIN vecdb_search('FStore EC', 5) v ON s.k = v.key
	`)
	if vecJoin.RowCount != 1 || vecJoin.Rows[0][0].Str != "u1" {
		t.Fatalf("multimodal SQL+Vector join failed: %+v", vecJoin.RawRows)
	}
}
