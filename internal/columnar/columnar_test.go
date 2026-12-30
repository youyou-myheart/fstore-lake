package columnar

import (
	"context"
	"fmt"
	"testing"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestFLK1EncodeDecodeZoneMapBloomAndProjectionPushdown(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	schema := []ColumnSchema{
		{ID: 1, Name: "id", Type: TypeInt64, Nullable: false},
		{ID: 2, Name: "region", Type: TypeString, Nullable: false},
		{ID: 3, Name: "amount", Type: TypeFloat64, Nullable: true},
		{ID: 4, Name: "active", Type: TypeBool, Nullable: false},
	}
	n := 200
	c0 := make([]Value, n)
	c1 := make([]Value, n)
	c2 := make([]Value, n)
	c3 := make([]Value, n)
	regions := []string{"us-east", "eu-west", "ap-south"}
	for i := 0; i < n; i++ {
		c0[i] = IntVal(int64(1000 + i))
		c1[i] = StringVal(regions[i%len(regions)])
		if i%10 == 0 {
			c2[i] = NullVal()
		} else {
			c2[i] = FloatVal(float64(i) * 1.5)
		}
		c3[i] = BoolVal(i%2 == 0)
	}
	batch := Batch{Schema: schema, NumRows: n, Columns: [][]Value{c0, c1, c2, c3}}
	raw, stats, err := EncodeBatch(batch)
	if err != nil {
		t.Fatal(err)
	}

	// Zone Map & Bloom pruning checks
	if !CanPruneByStats(stats[0], "<", IntVal(1000)) {
		t.Fatalf("expected id < 1000 pruned by Min=1000")
	}
	if !CanPruneByStats(stats[0], ">", IntVal(1199)) {
		t.Fatalf("expected id > 1199 pruned by Max=1199")
	}
	if CanPruneByStats(stats[0], "=", IntVal(1050)) {
		t.Fatalf("id = 1050 must NOT be pruned")
	}
	if !CanPruneByStats(stats[1], "=", StringVal("cn-north")) {
		t.Fatalf("expected missing region pruned by Bloom filter")
	}
	if stats[2].NullCount != 20 {
		t.Fatalf("expected 20 nulls in amount, got %d", stats[2].NullCount)
	}

	// Projection pushdown directly from FStore Blob via ReadBlobRange!
	seq, err := mem.PutImmutableBlob(ctx, storage.TierCold, "flk-proj", "flk-proj", raw)
	if err != nil {
		t.Fatal(err)
	}
	proj, err := ReadBatchProjected(ctx, mem, storage.TierCold, seq, uint64(len(raw)), []string{"id", "region"})
	if err != nil {
		t.Fatal(err)
	}
	if len(proj.Schema) != 2 || proj.NumRows != n || proj.Columns[0][199].I64 != 1199 || proj.Columns[1][1].Str != "eu-west" {
		t.Fatalf("projected batch mismatch: schema=%v rows=%d", proj.Schema, proj.NumRows)
	}

	// Full decode check
	full, err := DecodeBatch(raw, nil)
	if err != nil || full.NumRows != n || !full.Columns[2][0].Null || full.Columns[2][1].F64 != 1.5 {
		t.Fatalf("full decode mismatch: err=%v", err)
	}
	_ = fmt.Sprint(full.Schema)
}
