package sql_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/youyou-myheart/fstore-lake/internal/catalog"
	"github.com/youyou-myheart/fstore-lake/internal/columnar"
	"github.com/youyou-myheart/fstore-lake/internal/sql"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func BenchmarkSQLZoneMapAndPartitionPruning(b *testing.B) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()
	cat := catalog.New(mem)
	eng := sql.NewEngine(cat, sql.FederationConfig{})

	_, _ = eng.Execute(ctx, `CREATE TABLE bench_events (id BIGINT, part STRING, score DOUBLE) PARTITIONED BY (part)`)
	for p := 0; p < 20; p++ {
		rows := make([][]columnar.Value, 100)
		for i := 0; i < 100; i++ {
			rows[i] = []columnar.Value{
				columnar.IntVal(int64(p*1000 + i)),
				columnar.StringVal(fmt.Sprintf("p%02d", p)),
				columnar.FloatVal(float64(i) * 0.5),
			}
		}
		_, _, _ = cat.AppendRows(ctx, "default", "bench_events", rows, true)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := eng.Execute(ctx, `SELECT COUNT(*), SUM(score) FROM bench_events WHERE part = 'p15' AND id >= 15050`)
		if err != nil || res.RowCount != 1 {
			b.Fatalf("query failed: %+v err=%v", res, err)
		}
	}
}

func BenchmarkSQLHashJoinAndGroupBy(b *testing.B) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()
	cat := catalog.New(mem)
	eng := sql.NewEngine(cat, sql.FederationConfig{})

	_, _ = eng.Execute(ctx, `CREATE TABLE dim_users (uid BIGINT, grp STRING)`)
	urows := make([][]columnar.Value, 100)
	for i := 0; i < 100; i++ {
		urows[i] = []columnar.Value{columnar.IntVal(int64(i)), columnar.StringVal(fmt.Sprintf("g%d", i%5))}
	}
	_, _, _ = cat.AppendRows(ctx, "default", "dim_users", urows, false)

	_, _ = eng.Execute(ctx, `CREATE TABLE fact_orders (oid BIGINT, uid BIGINT, amt DOUBLE)`)
	orows := make([][]columnar.Value, 1000)
	for i := 0; i < 1000; i++ {
		orows[i] = []columnar.Value{columnar.IntVal(int64(i)), columnar.IntVal(int64(i % 100)), columnar.FloatVal(float64(i%50) + 1.0)}
	}
	_, _, _ = cat.AppendRows(ctx, "default", "fact_orders", orows, false)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := eng.Execute(ctx, `SELECT u.grp, COUNT(*), SUM(o.amt) FROM fact_orders o JOIN dim_users u ON o.uid = u.uid GROUP BY u.grp`)
		if err != nil || res.RowCount != 5 {
			b.Fatalf("join benchmark failed: %+v err=%v", res, err)
		}
	}
}
