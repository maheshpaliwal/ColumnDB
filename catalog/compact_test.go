package catalog_test

import (
	"cmp"
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	"coldb/catalog"
	"coldb/engine"
	"coldb/objstore"
	"coldb/segment"
)

var schema = segment.Schema{
	{Name: "ts", Type: segment.Int64},
	{Name: "outlet", Type: segment.Int64},
	{Name: "event", Type: segment.String},
	{Name: "price", Type: segment.Float64},
}

// load appends `batches` small batches whose ts values interleave, so a
// merge has to re-sort.
func load(t *testing.T, st objstore.Store, opts catalog.Options, batches, rows int) {
	t.Helper()
	ctx := context.Background()
	if err := catalog.Create(ctx, st, "ev", schema, opts); err != nil {
		t.Fatal(err)
	}
	events := []string{"pick", "putaway", "audit"}
	for b := range batches {
		cols := []segment.Column{{Type: segment.Int64}, {Type: segment.Int64}, {Type: segment.String}, {Type: segment.Float64}}
		for r := range rows {
			i := r*batches + b
			cols[0].Ints = append(cols[0].Ints, int64(i))
			cols[1].Ints = append(cols[1].Ints, int64(i%20))
			cols[2].Strs = append(cols[2].Strs, events[i%3])
			cols[3].Floats = append(cols[3].Floats, float64(i%9))
		}
		if err := catalog.Append(ctx, st, "ev", cols, 0); err != nil {
			t.Fatal(err)
		}
	}
}

func mustLoad(t *testing.T, st objstore.Store) *catalog.Manifest {
	t.Helper()
	m, _, err := catalog.Load(context.Background(), st, "ev")
	if err != nil {
		t.Fatalf("load manifest: %v", err)
	}
	return m
}

func segmentFiles(t *testing.T, st objstore.Store) []string {
	t.Helper()
	keys, err := st.List(context.Background(), "tables/ev/seg/")
	if err != nil {
		t.Fatalf("list segment files: %v", err)
	}
	return keys
}

func queries(t *testing.T, st objstore.Store) [][][]any {
	t.Helper()
	var out [][][]any
	for _, q := range []engine.Query{
		{Table: "ev", GroupBy: []string{"event"}, Aggs: []engine.Agg{{Func: engine.Count}, {Func: engine.Sum, Col: "price"}, {Func: engine.Min, Col: "ts"}}},
		{Table: "ev", Where: []engine.Pred{{Col: "ts", Op: engine.Ge, Val: 3000}, {Col: "ts", Op: engine.Lt, Val: 3050}}, Select: []string{"ts", "event"}},
		{Table: "ev", Where: []engine.Pred{{Col: "outlet", Op: engine.Eq, Val: 7}}, Aggs: []engine.Agg{{Func: engine.Count}, {Func: engine.Max, Col: "ts"}}},
	} {
		res, err := (&engine.Engine{Store: st}).Run(context.Background(), q)
		if err != nil {
			t.Fatal(err)
		}
		// Row queries have no ORDER BY, so compare them as sets.
		if len(q.Select) > 0 {
			slices.SortFunc(res.Rows, func(a, b []any) int { return cmp.Compare(a[0].(int64), b[0].(int64)) })
		}
		out = append(out, res.Rows)
	}
	return out
}

func TestCompact(t *testing.T) {
	ctx := context.Background()
	st := objstore.NewMem()
	load(t, st, catalog.Options{SortKey: "ts"}, 12, 1000)
	before := queries(t, st)
	if len(before[1]) != 50 {
		t.Fatalf("range query returned %d rows before compaction", len(before[1]))
	}

	stats, err := catalog.Compact(ctx, st, "ev", catalog.CompactOptions{TargetRows: 100_000, MinSegments: 4})
	if err != nil || stats != (catalog.CompactStats{Merged: 12, Created: 1}) {
		t.Fatalf("compact: %+v, %v", stats, err)
	}
	m := mustLoad(t, st)
	if len(m.Segments) != 1 || m.Rows != 12000 || m.Segments[0].Rows != 12000 || !m.Segments[0].Sorted || len(m.Garbage) != 12 {
		t.Fatalf("manifest after compaction: %d segments, %d rows, %d garbage", len(m.Segments), m.Rows, len(m.Garbage))
	}
	ts, _ := m.Segments[0].Column("ts")
	if ts.MinI != 0 || ts.MaxI != 11999 {
		t.Errorf("merged ts range %d..%d", ts.MinI, ts.MaxI)
	}
	if after := queries(t, st); !reflect.DeepEqual(after, before) {
		t.Errorf("query results changed after compaction:\n%v\n%v", before, after)
	}
	// Replaced files stay for the grace period, for queries still using
	// the old manifest.
	if keys := segmentFiles(t, st); len(keys) != 13 {
		t.Errorf("%d segment files right after compaction, want 13", len(keys))
	}

	// Nothing left to merge; after the grace period the old files go.
	time.Sleep(1100 * time.Millisecond)
	stats, err = catalog.Compact(ctx, st, "ev", catalog.CompactOptions{TargetRows: 100_000, MinSegments: 4, Grace: time.Second})
	if err != nil || stats != (catalog.CompactStats{Deleted: 12}) {
		t.Fatalf("second compact: %+v, %v", stats, err)
	}
	m = mustLoad(t, st)
	if keys := segmentFiles(t, st); len(keys) != 1 || len(m.Garbage) != 0 {
		t.Errorf("after cleanup: %d files, %d garbage entries", len(keys), len(m.Garbage))
	}
	if after := queries(t, st); !reflect.DeepEqual(after, before) {
		t.Error("query results changed after cleanup")
	}
}

func TestCompactKeepsShardsAndSplitsLargeOutput(t *testing.T) {
	ctx := context.Background()
	st := objstore.NewMem()
	load(t, st, catalog.Options{SortKey: "ts", PartitionKey: "outlet", Partitions: 4}, 10, 800)
	before := queries(t, st)
	m := mustLoad(t, st)
	rowsPerShard := map[int]int{}
	for _, s := range m.Segments {
		rowsPerShard[s.Partition] += s.Rows
	}

	// A small target forces each shard's merge to be cut into several files.
	if _, err := catalog.Compact(ctx, st, "ev", catalog.CompactOptions{TargetRows: 1500, MinSegments: 4}); err != nil {
		t.Fatal(err)
	}
	m = mustLoad(t, st)
	got := map[int]int{}
	for _, s := range m.Segments {
		got[s.Partition] += s.Rows
		if s.Rows > 1500 {
			t.Errorf("segment of %d rows exceeds the target", s.Rows)
		}
	}
	if !reflect.DeepEqual(got, rowsPerShard) || m.Rows != 8000 || len(m.Segments) >= 40 {
		t.Errorf("rows per shard %v, want %v; %d segments", got, rowsPerShard, len(m.Segments))
	}
	if after := queries(t, st); !reflect.DeepEqual(after, before) {
		t.Error("query results changed after sharded compaction")
	}
	// A shard filter still reads one shard only.
	res, err := (&engine.Engine{Store: st}).Run(ctx, engine.Query{
		Table: "ev", Where: []engine.Pred{{Col: "outlet", Op: engine.Eq, Val: 7}}, Aggs: []engine.Agg{{Func: engine.Count}},
	})
	if err != nil || res.Rows[0][0] != int64(400) || res.Stats.SegmentsScanned >= res.Stats.SegmentsTotal/2 {
		t.Errorf("shard query after compaction: %v, %+v, %v", res.Rows, res.Stats, err)
	}
}

func TestRetentionDropsOnlyFullyExpiredSegments(t *testing.T) {
	ctx := context.Background()
	st := objstore.NewMem()
	keep := catalog.Retention{Column: "ts", Unit: catalog.UnitMillis, KeepSeconds: 3600}
	if err := catalog.Create(ctx, st, "ev", schema, catalog.Options{SortKey: "ts", Retention: &keep}); err != nil {
		t.Fatalf("create: %v", err)
	}
	now := time.Now().UnixMilli()
	hour := int64(time.Hour / time.Millisecond)
	// One batch per start time; each batch becomes one segment of 3 rows
	// spaced a minute apart.
	starts := []int64{
		now - 5*hour,        // fully expired
		now - 3*hour,        // fully expired
		now - hour - 60_000, // oldest row expired, newest still inside: kept whole
		now - 10*60_000,     // recent
	}
	for _, start := range starts {
		cols := []segment.Column{{Type: segment.Int64}, {Type: segment.Int64}, {Type: segment.String}, {Type: segment.Float64}}
		for r := range int64(3) {
			cols[0].Ints = append(cols[0].Ints, start+r*60_000)
			cols[1].Ints = append(cols[1].Ints, r)
			cols[2].Strs = append(cols[2].Strs, "pick")
			cols[3].Floats = append(cols[3].Floats, 1)
		}
		if err := catalog.Append(ctx, st, "ev", cols, 0); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	stats, err := catalog.Compact(ctx, st, "ev", catalog.CompactOptions{MinSegments: 100})
	if err != nil || stats != (catalog.CompactStats{Expired: 2}) {
		t.Fatalf("compact: %+v, %v", stats, err)
	}
	m, _, err := catalog.Load(ctx, st, "ev")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if m.Rows != 6 || len(m.Segments) != 2 || len(m.Garbage) != 2 {
		t.Errorf("after retention: %d rows, %d segments, %d garbage; want 6, 2, 2", m.Rows, len(m.Segments), len(m.Garbage))
	}
	res, err := (&engine.Engine{Store: st}).Run(ctx, engine.Query{Table: "ev", Aggs: []engine.Agg{{Func: engine.Count, Col: "ts"}, {Func: engine.Min, Col: "ts"}}})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if want := []any{int64(6), now - hour - 60_000}; !reflect.DeepEqual(res.Rows[0], want) {
		t.Errorf("query after retention: %v, want %v", res.Rows[0], want)
	}
	// A second pass finds nothing more to expire.
	stats, err = catalog.Compact(ctx, st, "ev", catalog.CompactOptions{MinSegments: 100})
	if err != nil || stats != (catalog.CompactStats{}) {
		t.Errorf("second compact: %+v, %v", stats, err)
	}

	bad := []catalog.Retention{
		{Column: "event", Unit: catalog.UnitSeconds, KeepSeconds: 60},
		{Column: "ts", Unit: "minutes", KeepSeconds: 60},
		{Column: "ts", Unit: catalog.UnitSeconds},
	}
	for _, r := range bad {
		if err := catalog.Create(ctx, st, "bad", schema, catalog.Options{Retention: &r}); err == nil {
			t.Errorf("retention %+v was accepted", r)
		}
	}
}
