package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"coldb/catalog"
	"coldb/objstore"
	"coldb/segment"
)

var (
	events = []string{"putaway", "pick", "audit"}
	schema = segment.Schema{
		{Name: "ts", Type: segment.Int64},
		{Name: "outlet", Type: segment.Int64},
		{Name: "event", Type: segment.String},
		{Name: "qty", Type: segment.Int64},
		{Name: "price", Type: segment.Float64},
	}
)

const testRows = 50_000

// Row i has ts=i, outlet=i%50, event=events[i%3], qty=i%7, price=(i%11)/2.
func testCols(ids []int) []segment.Column {
	cols := []segment.Column{{Type: segment.Int64}, {Type: segment.Int64}, {Type: segment.String}, {Type: segment.Int64}, {Type: segment.Float64}}
	for _, i := range ids {
		cols[0].Ints = append(cols[0].Ints, int64(i))
		cols[1].Ints = append(cols[1].Ints, int64(i%50))
		cols[2].Strs = append(cols[2].Strs, events[i%3])
		cols[3].Ints = append(cols[3].Ints, int64(i%7))
		cols[4].Floats = append(cols[4].Floats, float64(i%11)/2)
	}
	return cols
}

func newDisk(t *testing.T) *objstore.FS {
	t.Helper()
	disk, err := objstore.NewFS(t.TempDir())
	if err != nil {
		t.Fatalf("open a disk store: %v", err)
	}
	return disk
}

func mustLoad(t *testing.T, st objstore.Store, table string) *catalog.Manifest {
	t.Helper()
	m, _, err := catalog.Load(context.Background(), st, table)
	if err != nil {
		t.Fatalf("load manifest of %s: %v", table, err)
	}
	return m
}

func newTable(t *testing.T, opts catalog.Options) (*Engine, *objstore.Metered) {
	t.Helper()
	ctx := context.Background()
	st := &objstore.Metered{Store: objstore.NewMem()}
	if err := catalog.Create(ctx, st, "ev", schema, opts); err != nil {
		t.Fatal(err)
	}
	ids := rand.New(rand.NewPCG(7, 7)).Perm(testRows) // unsorted input
	if err := catalog.Append(ctx, st, "ev", testCols(ids), 5000); err != nil {
		t.Fatal(err)
	}
	return &Engine{Store: st}, st
}

func TestAggregateWithPruning(t *testing.T) {
	e, _ := newTable(t, catalog.Options{SortKey: "ts"})
	res, err := e.Run(context.Background(), Query{
		Table:   "ev",
		Where:   []Pred{{Col: "ts", Op: Ge, Val: 10000}, {Col: "ts", Op: Lt, Val: 12000}, {Col: "outlet", Op: Eq, Val: 7}},
		GroupBy: []string{"event"},
		Aggs:    []Agg{{Func: Sum, Col: "qty"}, {Func: Count}, {Func: Avg, Col: "price"}, {Func: Min, Col: "ts"}, {Func: Max, Col: "ts"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	type acc struct {
		sum, n, lo, hi int64
		price          float64
	}
	want := map[string]*acc{}
	for i := 10000; i < 12000; i++ {
		if i%50 != 7 {
			continue
		}
		a := want[events[i%3]]
		if a == nil {
			a = &acc{lo: int64(i)}
			want[events[i%3]] = a
		}
		a.sum, a.n, a.hi, a.price = a.sum+int64(i%7), a.n+1, int64(i), a.price+float64(i%11)/2
	}
	if len(res.Rows) != len(want) {
		t.Fatalf("got %d groups, want %d", len(res.Rows), len(want))
	}
	for _, row := range res.Rows {
		a := want[row[0].(string)]
		exp := []any{row[0], a.sum, a.n, a.price / float64(a.n), a.lo, a.hi}
		if !reflect.DeepEqual(row, exp) {
			t.Errorf("row %v, want %v", row, exp)
		}
	}
	// The ts range is found by binary search: only its 2000 rows are looked at.
	if res.Stats.RowsScanned != 2000 || res.Stats.RowsMatched != 40 {
		t.Errorf("sorted range: scanned %d rows, matched %d; want 2000 and 40", res.Stats.RowsScanned, res.Stats.RowsMatched)
	}
	if res.Rows[0][0] != "audit" || res.Stats.SegmentsTotal != 10 || res.Stats.SegmentsScanned != 1 {
		t.Errorf("order or pruning wrong: first=%v stats=%+v", res.Rows[0][0], res.Stats)
	}
}

func TestSelectLimitAndPredicates(t *testing.T) {
	e, _ := newTable(t, catalog.Options{SortKey: "ts"})
	ctx := context.Background()
	// One segment at a time, so "the first rows found" are the first rows.
	e.Parallel = 1
	res, err := e.Run(ctx, Query{Table: "ev", Select: []string{"ts", "event"}, Where: []Pred{{Col: "event", Op: Eq, Val: "pick"}}, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	for k, row := range res.Rows {
		if row[0] != int64(1+3*k) || row[1] != "pick" {
			t.Errorf("row %d = %v", k, row)
		}
	}
	if len(res.Rows) != 10 {
		t.Errorf("got %d rows, want 10", len(res.Rows))
	}

	count := func(where ...Pred) int64 {
		res, err := e.Run(ctx, Query{Table: "ev", Where: where, Aggs: []Agg{{Func: Count}}})
		if err != nil {
			t.Fatal(err)
		}
		return res.Rows[0][0].(int64)
	}
	brute := func(match func(i int) bool) (n int64) {
		for i := range testRows {
			if match(i) {
				n++
			}
		}
		return n
	}
	checks := []struct {
		name  string
		got   int64
		match func(i int) bool
	}{
		{name: "ne", got: count(Pred{Col: "event", Op: Ne, Val: "pick"}), match: func(i int) bool { return i%3 != 1 }},
		{name: "string range", got: count(Pred{Col: "event", Op: Gt, Val: "b"}, Pred{Col: "event", Op: Le, Val: "pick"}), match: func(i int) bool { return i%3 == 1 }},
		{name: "float", got: count(Pred{Col: "price", Op: Ge, Val: 2.5}, Pred{Col: "qty", Op: Lt, Val: 3}), match: func(i int) bool { return i%11 >= 5 && i%7 < 3 }},
		{name: "none", got: count(Pred{Col: "ts", Op: Gt, Val: testRows}), match: func(int) bool { return false }},
	}
	for _, c := range checks {
		if want := brute(c.match); c.got != want {
			t.Errorf("%s: count %d, want %d", c.name, c.got, want)
		}
	}
	if _, err := e.Run(ctx, Query{Table: "ev", Where: []Pred{{Col: "ts", Op: Eq, Val: "x"}}}); err == nil {
		t.Error("type mismatch in predicate was accepted")
	}
}

func TestCountStarReadsOnlyManifest(t *testing.T) {
	e, st := newTable(t, catalog.Options{SortKey: "ts"})
	before := st.Gets.Load()
	res, err := e.Run(context.Background(), Query{Table: "ev", Aggs: []Agg{{Func: Count}}})
	if err != nil || res.Rows[0][0] != int64(testRows) {
		t.Fatalf("count(*) = %v, %v", res, err)
	}
	if gets := st.Gets.Load() - before; gets != 1 {
		t.Errorf("count(*) made %d GETs, want 1 (the manifest)", gets)
	}
}

func TestShardPruning(t *testing.T) {
	e, _ := newTable(t, catalog.Options{SortKey: "ts", PartitionKey: "outlet", Partitions: 8})
	res, err := e.Run(context.Background(), Query{
		Table: "ev", Where: []Pred{{Col: "outlet", Op: Eq, Val: 7}}, Aggs: []Agg{{Func: Count}, {Func: Sum, Col: "qty"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var n, sum int64
	for i := 7; i < testRows; i += 50 {
		n, sum = n+1, sum+int64(i%7)
	}
	if res.Rows[0][0] != n || res.Rows[0][1] != sum {
		t.Errorf("got %v, want [%d %d]", res.Rows[0], n, sum)
	}
	// 50 outlets over 8 shards: one shard holds a fraction of the segments.
	if s := res.Stats; s.SegmentsScanned == 0 || s.SegmentsScanned*4 > s.SegmentsTotal {
		t.Errorf("shard pruning scanned %d of %d segments", s.SegmentsScanned, s.SegmentsTotal)
	}
}

func TestConcurrentAppends(t *testing.T) {
	ctx := context.Background()
	st := objstore.NewMem()
	if err := catalog.Create(ctx, st, "ev", schema, catalog.Options{SortKey: "ts"}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ids := make([]int, 100)
			for i := range ids {
				ids[i] = w*100 + i
			}
			if err := catalog.Append(ctx, st, "ev", testCols(ids), 0); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	m, _, err := catalog.Load(ctx, st, "ev")
	if err != nil || m.Rows != 800 || len(m.Segments) != 8 || m.Version != 8 {
		t.Errorf("manifest after concurrent appends: %+v, %v", m, err)
	}
	if err := catalog.Create(ctx, st, "ev", schema, catalog.Options{}); err == nil {
		t.Error("creating an existing table succeeded")
	}
}

// slowOnce delays only the first ranged read.
type slowOnce struct {
	objstore.Store
	once sync.Once
}

func (s *slowOnce) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	slow := false
	s.once.Do(func() { slow = true })
	if slow {
		select {
		case <-time.After(2 * time.Second):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.Store.GetRange(ctx, key, off, n)
}

func TestHedgedRead(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMem()
	if _, err := mem.Put(ctx, "k", []byte("hello world")); err != nil {
		t.Fatalf("put: %v", err)
	}
	h := &objstore.Hedged{Store: &slowOnce{Store: mem}, After: 20 * time.Millisecond}
	start := time.Now()
	b, err := h.GetRange(ctx, "k", 6, 5)
	if err != nil || string(b) != "world" {
		t.Fatalf("got %q, %v", b, err)
	}
	if d := time.Since(start); d > time.Second || h.Hedges.Load() != 1 {
		t.Errorf("hedged read took %v with %d hedges", d, h.Hedges.Load())
	}
	if _, _, err := h.Get(ctx, "missing"); !errors.Is(err, objstore.ErrNotFound) {
		t.Errorf("missing key: %v", err)
	}
}

func TestCaches(t *testing.T) {
	e, st := newTable(t, catalog.Options{SortKey: "ts"})
	e.CacheBytes, e.ManifestTTL, e.ResultCacheEntries = 64<<20, time.Minute, 100
	ctx := context.Background()
	q := func(outlet int) Query {
		return Query{
			Table: "ev", Where: []Pred{{Col: "ts", Op: Lt, Val: 20000}, {Col: "outlet", Op: Eq, Val: outlet}},
			GroupBy: []string{"event"}, Aggs: []Agg{{Func: Sum, Col: "qty"}},
		}
	}
	first, err := e.Run(ctx, q(7))
	if err != nil {
		t.Fatal(err)
	}
	cold := st.Gets.Load()

	// A different query over the same columns is served from the column
	// cache: no requests to the store at all.
	if _, err := e.Run(ctx, q(8)); err != nil {
		t.Fatal(err)
	}
	// The same query again is served from the result cache.
	again, err := e.Run(ctx, q(7))
	if err != nil {
		t.Fatal(err)
	}
	if gets := st.Gets.Load() - cold; gets != 0 {
		t.Errorf("warm queries made %d GETs, want 0", gets)
	}
	if !again.Stats.ResultCached || first.Stats.ResultCached || !reflect.DeepEqual(again.Rows, first.Rows) {
		t.Errorf("result cache: cached=%v rows equal=%v", again.Stats.ResultCached, reflect.DeepEqual(again.Rows, first.Rows))
	}

	// New data changes the manifest version, so once the manifest is
	// re-read the old result is not reused.
	if err := catalog.Append(ctx, st, "ev", testCols([]int{7, 57}), 0); err != nil {
		t.Fatal(err)
	}
	e.ManifestTTL = time.Nanosecond
	fresh, err := e.Run(ctx, q(7))
	if err != nil || fresh.Stats.ResultCached || reflect.DeepEqual(fresh.Rows, first.Rows) {
		t.Errorf("after append: cached=%v, rows unchanged=%v, err=%v", fresh.Stats.ResultCached, reflect.DeepEqual(fresh.Rows, first.Rows), err)
	}

	// A tiny budget evicts instead of growing.
	small := newColCache(100)
	small.put("a", segment.Column{Type: segment.Int64, Ints: make([]int64, 10)})
	small.put("b", segment.Column{Type: segment.Int64, Ints: make([]int64, 10)})
	if _, ok := small.get("a"); ok || small.size != 80 {
		t.Errorf("eviction: size %d, a still cached=%v", small.size, ok)
	}
}

// failing rejects every write and counts reads.
type failing struct {
	objstore.Store
	fail  bool
	reads atomic.Int64
}

func (f *failing) Put(ctx context.Context, key string, data []byte) (string, error) {
	if f.fail {
		return "", errors.New("backup unavailable")
	}
	return f.Store.Put(ctx, key, data)
}

func (f *failing) Get(ctx context.Context, key string) ([]byte, string, error) {
	f.reads.Add(1)
	return f.Store.Get(ctx, key)
}

func TestTieredSurvivesLosingTheLocalDisk(t *testing.T) {
	ctx := context.Background()
	backup := &failing{Store: objstore.NewMem()}
	disk1 := newDisk(t)
	st := &objstore.Tiered{Local: disk1, Backup: backup}
	if err := catalog.Create(ctx, st, "ev", schema, catalog.Options{SortKey: "ts"}); err != nil {
		t.Fatal(err)
	}
	ids := make([]int, 20000)
	for i := range ids {
		ids[i] = i
	}
	if err := catalog.Append(ctx, st, "ev", testCols(ids), 5000); err != nil {
		t.Fatal(err)
	}
	q := Query{Table: "ev", Where: []Pred{{Col: "outlet", Op: Eq, Val: 7}}, GroupBy: []string{"event"}, Aggs: []Agg{{Func: Sum, Col: "qty"}, {Func: Count}}}
	backup.reads.Store(0) // creating the table checks the backup once
	want, err := (&Engine{Store: st}).Run(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	if n := backup.reads.Load(); n != 0 {
		t.Errorf("queries read the backup %d times; it must stay off the query path", n)
	}

	// A write the backup rejects must not become visible locally.
	backup.fail = true
	if err := catalog.Append(ctx, st, "ev", testCols([]int{7}), 0); err == nil {
		t.Error("append succeeded although the backup refused it")
	}
	backup.fail = false
	if m := mustLoad(t, st, "ev"); m.Rows != 20000 {
		t.Errorf("failed append left %d rows visible", m.Rows)
	}

	// The disk is lost. A new empty disk gives the same answers, refilled
	// from the backup, and can take writes.
	disk2 := newDisk(t)
	st2 := &objstore.Tiered{Local: disk2, Backup: backup}
	got, err := (&Engine{Store: st2}).Run(ctx, q)
	if err != nil || !reflect.DeepEqual(got.Rows, want.Rows) {
		t.Fatalf("after disk loss: %v, %v; want %v", got, err, want.Rows)
	}
	if err := catalog.Append(ctx, st2, "ev", testCols([]int{20007}), 0); err != nil {
		t.Fatal(err)
	}
	if m := mustLoad(t, st2, "ev"); m.Rows != 20001 {
		t.Errorf("after refill and append: %d rows", m.Rows)
	}

	// Restore warms a third disk completely; a second run copies nothing.
	disk3 := newDisk(t)
	st3 := &objstore.Tiered{Local: disk3, Backup: backup}
	n, err := st3.Restore(ctx, "tables/ev/")
	if err != nil || n != 6 { // manifest + 4 segments + 1 appended segment
		t.Errorf("restore copied %d objects, %v", n, err)
	}
	n, err = st3.Restore(ctx, "tables/ev/")
	if err != nil || n != 0 {
		t.Errorf("second restore copied %d objects, %v", n, err)
	}
}

func TestRollupsGiveTheSameAnswers(t *testing.T) {
	ctx := context.Background()
	st := &objstore.Metered{Store: objstore.NewMem()}
	rollup := catalog.Rollup{Name: "by_event_outlet", Dims: []string{"event", "outlet"}, Measures: []string{"qty", "price"}}
	for table, opts := range map[string]catalog.Options{
		"raw":    {SortKey: "ts"},
		"rolled": {SortKey: "ts", Rollups: []catalog.Rollup{rollup}},
	} {
		if err := catalog.Create(ctx, st, table, schema, opts); err != nil {
			t.Fatal(err)
		}
		ids := rand.New(rand.NewPCG(7, 7)).Perm(testRows)
		if err := catalog.Append(ctx, st, table, testCols(ids), 5000); err != nil {
			t.Fatal(err)
		}
	}
	e := &Engine{Store: st}
	allAggs := []Agg{{Func: Sum, Col: "qty"}, {Func: Count}, {Func: Avg, Col: "price"}, {Func: Min, Col: "qty"}, {Func: Max, Col: "price"}, {Func: Count, Col: "qty"}, {Func: Sum, Col: "price"}}
	cases := []struct {
		name        string
		q           Query
		fromRollup  int
		rollupsOnly bool
	}{
		{name: "no filter", q: Query{GroupBy: []string{"event"}, Aggs: allAggs}, fromRollup: 10, rollupsOnly: true},
		{name: "no group", q: Query{Aggs: allAggs}, fromRollup: 10, rollupsOnly: true},
		{name: "filter on a dimension", q: Query{Where: []Pred{{Col: "outlet", Op: Eq, Val: 7}, {Col: "event", Op: Ne, Val: "pick"}}, GroupBy: []string{"event", "outlet"}, Aggs: allAggs}, fromRollup: 10, rollupsOnly: true},
		// ts is not a dimension. Segments fully inside the range use the
		// rollup; the one cut by the range end is read raw.
		{name: "time range", q: Query{Where: []Pred{{Col: "ts", Op: Ge, Val: 5000}, {Col: "ts", Op: Lt, Val: 22000}}, GroupBy: []string{"outlet"}, Aggs: allAggs}, fromRollup: 3, rollupsOnly: false},
		{name: "group by a non-dimension", q: Query{Where: []Pred{{Col: "ts", Op: Lt, Val: 30}}, GroupBy: []string{"ts"}, Aggs: []Agg{{Func: Count}}}, fromRollup: 0, rollupsOnly: false},
		{name: "aggregate of a non-measure", q: Query{GroupBy: []string{"event"}, Aggs: []Agg{{Func: Max, Col: "ts"}}}, fromRollup: 0, rollupsOnly: false},
		// Pruned by min/max before any rollup is read.
		{name: "no matching rows", q: Query{Where: []Pred{{Col: "outlet", Op: Eq, Val: 999}}, Aggs: allAggs}, fromRollup: 0, rollupsOnly: false},
	}
	for _, c := range cases {
		c.q.Table = "raw"
		want, err := e.Run(ctx, c.q)
		if err != nil {
			t.Fatal(err)
		}
		c.q.Table = "rolled"
		got, err := e.Run(ctx, c.q)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got.Rows, want.Rows) {
			t.Errorf("%s: rollup answer differs\n got %v\nwant %v", c.name, got.Rows, want.Rows)
		}
		if got.Stats.SegmentsFromRollup != c.fromRollup || got.Stats.RowsMatched != want.Stats.RowsMatched {
			t.Errorf("%s: %d segments from rollup (want %d), matched %d (want %d)",
				c.name, got.Stats.SegmentsFromRollup, c.fromRollup, got.Stats.RowsMatched, want.Stats.RowsMatched)
		}
		// 3 events x 50 outlets = 150 rollup rows per 5000-row segment.
		if c.rollupsOnly && got.Stats.RowsScanned != 1500 {
			t.Errorf("%s: scanned %d rows, want 1500 rollup rows", c.name, got.Stats.RowsScanned)
		}
	}

	// Compaction rebuilds rollups for the merged segments.
	if _, err := catalog.Compact(ctx, st, "rolled", catalog.CompactOptions{TargetRows: 20000, MinSegments: 2}); err != nil {
		t.Fatal(err)
	}
	q := Query{Table: "rolled", GroupBy: []string{"event"}, Aggs: allAggs}
	got, err := e.Run(ctx, q)
	if err != nil {
		t.Fatalf("query the compacted table: %v", err)
	}
	q.Table = "raw"
	want, err := e.Run(ctx, q)
	if err != nil || !reflect.DeepEqual(got.Rows, want.Rows) || got.Stats.SegmentsFromRollup != got.Stats.SegmentsScanned || got.Stats.SegmentsScanned >= 10 {
		t.Errorf("after compaction: %v, stats %+v, err %v", got.Rows, got.Stats, err)
	}

	// A rollup that would not shrink the data is not stored, and a bad
	// definition is rejected.
	if err := catalog.Create(ctx, st, "wide", schema, catalog.Options{Rollups: []catalog.Rollup{{Name: "r", Dims: []string{"ts"}, Measures: []string{"qty"}}}}); err != nil {
		t.Fatal(err)
	}
	if err := catalog.Append(ctx, st, "wide", testCols([]int{1, 2, 3, 4, 5, 6}), 0); err != nil {
		t.Fatalf("append: %v", err)
	}
	if m := mustLoad(t, st, "wide"); len(m.Segments) != 1 || len(m.Segments[0].Rollups) != 0 {
		t.Errorf("useless rollup was stored: %+v", m.Segments)
	}
	if err := catalog.Create(ctx, st, "bad", schema, catalog.Options{Rollups: []catalog.Rollup{{Name: "r", Dims: []string{"price"}}}}); err == nil {
		t.Error("rollup on a float dimension was accepted")
	}
}

func TestLimitsAndCancellation(t *testing.T) {
	e, st := newTable(t, catalog.Options{SortKey: "ts"}) // 10 segments of 5000 rows
	ctx := context.Background()
	pick := []Pred{{Col: "event", Op: Eq, Val: "pick"}}

	// LIMIT stops reading: with one scan at a time, only the first segment
	// is touched.
	e.Parallel = 1
	before := st.Gets.Load()
	res, err := e.Run(ctx, Query{Table: "ev", Select: []string{"ts"}, Where: pick, Limit: 10})
	if err != nil || len(res.Rows) != 10 || res.Stats.RowsScanned != 5000 {
		t.Errorf("limit 10: %d rows, scanned %d, %v; want 10 rows from one 5000-row segment", len(res.Rows), res.Stats.RowsScanned, err)
	}
	if gets := st.Gets.Load() - before; gets != 2 { // the manifest and one segment
		t.Errorf("limit 10 made %d reads, want 2", gets)
	}
	// In parallel the scans share the limit: exactly that many rows come
	// back, all of them matching.
	e.Parallel = 64
	res, err = e.Run(ctx, Query{Table: "ev", Select: []string{"ts", "event"}, Where: pick, Limit: 7000})
	if err != nil || len(res.Rows) != 7000 {
		t.Fatalf("limit 7000: %d rows, %v", len(res.Rows), err)
	}
	for _, row := range res.Rows {
		if row[1] != "pick" {
			t.Fatalf("limit 7000 returned a non-matching row: %v", row)
		}
	}

	// MaxRows refuses a query that would return too much, and allows the
	// same query once it is bounded.
	e.MaxRows = 1000
	cases := []struct {
		name string
		q    Query
		ok   bool
	}{
		{name: "rows without a limit", q: Query{Table: "ev", Select: []string{"ts"}, Where: pick}, ok: false},
		{name: "limit above the cap", q: Query{Table: "ev", Select: []string{"ts"}, Limit: 1001}, ok: false},
		{name: "limit at the cap", q: Query{Table: "ev", Select: []string{"ts"}, Limit: 1000}, ok: true},
		{name: "few rows without a limit", q: Query{Table: "ev", Select: []string{"ts"}, Where: []Pred{{Col: "ts", Op: Lt, Val: 500}}}, ok: true},
		{name: "too many groups", q: Query{Table: "ev", GroupBy: []string{"ts"}, Aggs: []Agg{{Func: Count}}}, ok: false},
		{name: "groups with a limit", q: Query{Table: "ev", GroupBy: []string{"ts"}, Aggs: []Agg{{Func: Count}}, Limit: 5}, ok: true},
		{name: "few groups", q: Query{Table: "ev", GroupBy: []string{"event"}, Aggs: []Agg{{Func: Count}}}, ok: true},
	}
	for _, c := range cases {
		_, err := e.Run(ctx, c.q)
		if c.ok && err != nil || !c.ok && !errors.Is(err, ErrBadQuery) {
			t.Errorf("%s: %v, want ok=%v", c.name, err, c.ok)
		}
	}

	// A cancelled query stops instead of scanning on.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := e.Run(cancelled, Query{Table: "ev", Aggs: []Agg{{Func: Sum, Col: "qty"}}}); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled query: %v", err)
	}
}

func TestOrderBy(t *testing.T) {
	e, st := newTable(t, catalog.Options{SortKey: "ts"}) // 10 sorted segments of 5000 rows
	ctx := context.Background()
	ints := func(vals ...int) [][]any {
		rows := make([][]any, len(vals))
		for i, v := range vals {
			rows[i] = []any{int64(v)}
		}
		return rows
	}
	cases := []struct {
		name     string
		q        Query
		want     [][]any
		segments int // segments read; 0 = do not check
	}{
		{
			name:     "latest rows read only the newest segment",
			q:        Query{Select: []string{"ts"}, OrderBy: []Order{{Col: "ts", Desc: true}}, Limit: 5},
			want:     ints(49999, 49998, 49997, 49996, 49995),
			segments: 1,
		},
		{
			name:     "earliest rows with a filter",
			q:        Query{Select: []string{"ts"}, Where: []Pred{{Col: "outlet", Op: Eq, Val: 7}}, OrderBy: []Order{{Col: "ts"}}, Limit: 3},
			want:     ints(7, 57, 107),
			segments: 1,
		},
		{
			name:     "limit spanning two segments",
			q:        Query{Select: []string{"ts"}, Where: []Pred{{Col: "ts", Op: Lt, Val: 45002}}, OrderBy: []Order{{Col: "ts", Desc: true}}, Limit: 4},
			want:     ints(45001, 45000, 44999, 44998),
			segments: 3, // batches of 1 then 2
		},
		{
			name: "order by a column that is not the sort key, with a tie-break",
			q:    Query{Select: []string{"ts"}, OrderBy: []Order{{Col: "qty", Desc: true}, {Col: "ts"}}, Limit: 4},
			want: ints(6, 13, 20, 27),
		},
		{
			name: "order column not selected, string order",
			q:    Query{Select: []string{"ts"}, OrderBy: []Order{{Col: "event"}, {Col: "ts"}}, Limit: 2},
			want: ints(2, 5), // "audit" rows
		},
		{
			name: "no limit",
			q:    Query{Select: []string{"ts"}, Where: []Pred{{Col: "ts", Op: Lt, Val: 8}}, OrderBy: []Order{{Col: "qty", Desc: true}, {Col: "ts", Desc: true}}},
			want: ints(6, 5, 4, 3, 2, 1, 7, 0), // qty = ts % 7
		},
		{
			name: "fewer rows than the limit",
			q:    Query{Select: []string{"ts"}, Where: []Pred{{Col: "ts", Op: Ge, Val: 49998}}, OrderBy: []Order{{Col: "ts"}}, Limit: 10},
			want: ints(49998, 49999),
		},
	}
	for _, c := range cases {
		c.q.Table = "ev"
		res, err := e.Run(ctx, c.q)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if !reflect.DeepEqual(res.Rows, c.want) {
			t.Errorf("%s:\n got %v\nwant %v", c.name, res.Rows, c.want)
		}
		if c.segments > 0 && res.Stats.SegmentsScanned != c.segments {
			t.Errorf("%s: read %d segments, want %d", c.name, res.Stats.SegmentsScanned, c.segments)
		}
	}

	// "Latest rows" costs the manifest and one segment read.
	before := st.Gets.Load()
	if _, err := e.Run(ctx, Query{Table: "ev", Select: []string{"ts", "event"}, OrderBy: []Order{{Col: "ts", Desc: true}}, Limit: 100}); err != nil {
		t.Fatalf("latest 100: %v", err)
	}
	if gets := st.Gets.Load() - before; gets != 2 {
		t.Errorf("latest 100 made %d reads, want 2", gets)
	}

	// The result cap applies to what is returned, not to what matches.
	e.MaxRows = 1000
	if res, err := e.Run(ctx, Query{Table: "ev", Select: []string{"ts"}, OrderBy: []Order{{Col: "qty"}}, Limit: 1000}); err != nil || len(res.Rows) != 1000 {
		t.Errorf("ordered with a limit at the cap: %v", err)
	}
	if _, err := e.Run(ctx, Query{Table: "ev", Select: []string{"ts"}, OrderBy: []Order{{Col: "qty"}}}); !errors.Is(err, ErrBadQuery) {
		t.Errorf("ordered without a limit over the cap: %v", err)
	}
	if _, err := e.Run(ctx, Query{Table: "ev", GroupBy: []string{"event"}, Aggs: []Agg{{Func: Count}}, OrderBy: []Order{{Col: "event"}}}); !errors.Is(err, ErrBadQuery) {
		t.Errorf("OrderBy on an aggregate: %v", err)
	}
	if _, err := e.Run(ctx, Query{Table: "ev", Select: []string{"ts"}, OrderBy: []Order{{Col: "nope"}}}); !errors.Is(err, ErrBadQuery) {
		t.Errorf("OrderBy on an unknown column: %v", err)
	}
}

func TestResultCacheIsBounded(t *testing.T) {
	result := func(rows int) *Result { return &Result{Rows: make([][]any, rows)} }
	c := &resultCache{max: 3, m: map[string]*Result{}}

	c.put("big", result(maxCachedResultRows+1))
	if c.get("big") != nil || c.rows != 0 {
		t.Errorf("an oversized result was cached (%d rows held)", c.rows)
	}
	c.put("a", result(10))
	c.put("a", result(999)) // same key again: the first stays, the count does not grow
	c.put("b", result(20))
	c.put("c", result(30))
	if c.get("a") == nil || len(c.get("a").Rows) != 10 || c.rows != 60 {
		t.Errorf("three small results: %d rows held, want 60", c.rows)
	}
	c.put("d", result(5)) // over the entry limit: start again
	if c.get("a") != nil || c.get("d") == nil || c.rows != 5 {
		t.Errorf("after the entry limit: %d rows held, a cached=%v", c.rows, c.get("a") != nil)
	}

	// The row budget empties the cache before it can be exceeded.
	c = &resultCache{max: 1 << 30, m: map[string]*Result{}}
	for i := range resultCacheRowBudget/maxCachedResultRows + 5 {
		c.put(fmt.Sprint(i), result(maxCachedResultRows))
		if c.rows > resultCacheRowBudget {
			t.Fatalf("cache holds %d rows, over the budget of %d", c.rows, resultCacheRowBudget)
		}
	}
	if len(c.m) != 5 {
		t.Errorf("%d entries after passing the budget, want 5", len(c.m))
	}
}
