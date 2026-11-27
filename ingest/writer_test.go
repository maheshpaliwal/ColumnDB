package ingest

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"coldb/catalog"
	"coldb/engine"
	"coldb/objstore"
	"coldb/segment"
)

var schema = segment.Schema{
	{Name: "ts", Type: segment.Int64},
	{Name: "event", Type: segment.String},
	{Name: "price", Type: segment.Float64},
}

func setup(t testing.TB, st objstore.Store, opts Options) *Writer {
	t.Helper()
	ctx := context.Background()
	if err := catalog.Create(ctx, st, "ev", schema, catalog.Options{SortKey: "ts"}); err != nil {
		t.Fatal(err)
	}
	w, err := New(ctx, st, "ev", opts)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func mustWrite(t *testing.T, w *Writer, row ...any) {
	t.Helper()
	if err := w.Write(row...); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func appendToFile(t *testing.T, path string, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatalf("append to %s: %v", path, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

func state(t testing.TB, st objstore.Store) (rows int64, segments int) {
	t.Helper()
	m, _, err := catalog.Load(context.Background(), st, "ev")
	if err != nil {
		t.Fatal(err)
	}
	return m.Rows, len(m.Segments)
}

func TestWindowBatchesRows(t *testing.T) {
	ctx := context.Background()
	st := objstore.NewMem()
	w := setup(t, st, Options{Window: 30 * time.Millisecond})

	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 500 {
				if err := w.Write(g*500+i, "pick", 1.5); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	// WriteSync returns only once its row is committed, along with
	// everything buffered before it.
	if err := w.WriteSync(ctx, 9999, "audit", 2); err != nil {
		t.Fatal(err)
	}
	rows, segs := state(t, st)
	if rows != 2001 || segs > 5 {
		t.Fatalf("after sync write: %d rows in %d segments", rows, segs)
	}
	res, err := (&engine.Engine{Store: st}).Run(ctx, engine.Query{
		Table: "ev", GroupBy: []string{"event"}, Aggs: []engine.Agg{{Func: engine.Count}, {Func: engine.Sum, Col: "price"}},
	})
	if err != nil || len(res.Rows) != 2 || res.Rows[0][1] != int64(1) || res.Rows[0][2] != 2.0 || res.Rows[1][1] != int64(2000) {
		t.Errorf("query after ingest: %v, %v", res, err)
	}

	if err := w.Write("not a number", "x", 1.0); err == nil {
		t.Error("wrong type accepted")
	}
	if err := w.Write(1, "x"); err == nil {
		t.Error("short row accepted")
	}
	mustWrite(t, w, 10000, "pick", 1.0)
	if err := w.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if rows, _ := state(t, st); rows != 2002 {
		t.Errorf("after close: %d rows, want 2002 (bad rows must not be half-written)", rows)
	}
	if err := w.Write(1, "x", 1.0); !errors.Is(err, ErrClosed) {
		t.Errorf("write after close: %v", err)
	}
}

func TestMaxRowsFlushesEarly(t *testing.T) {
	st := objstore.NewMem()
	w := setup(t, st, Options{Window: time.Hour, MaxRows: 100})
	defer w.Close(context.Background())
	for i := range 100 {
		mustWrite(t, w, i, "pick", 1.0)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if rows, _ := state(t, st); rows == 100 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Error("reaching MaxRows did not trigger a flush")
}

// failingPuts fails the first n segment uploads.
type failingPuts struct {
	objstore.Store
	left atomic.Int64
}

func (f *failingPuts) Put(ctx context.Context, key string, data []byte) (string, error) {
	if f.left.Add(-1) >= 0 {
		return "", errors.New("store unavailable")
	}
	return f.Store.Put(ctx, key, data)
}

func TestFailedFlushKeepsRows(t *testing.T) {
	ctx := context.Background()
	st := &failingPuts{Store: objstore.NewMem()}
	var failures atomic.Int64
	w := setup(t, st, Options{Window: 20 * time.Millisecond, OnError: func(error) { failures.Add(1) }})
	st.left.Store(2)
	for i := range 50 {
		mustWrite(t, w, i, "pick", 1.0)
	}
	if err := w.WriteSync(ctx, 50, "pick", 1.0); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(ctx); err != nil {
		t.Fatal(err)
	}
	rows, _ := state(t, st)
	if rows != 51 || failures.Load() != 2 {
		t.Errorf("%d rows after %d failed flushes, want 51 rows after 2", rows, failures.Load())
	}
	res, err := (&engine.Engine{Store: st}).Run(ctx, engine.Query{Table: "ev", Aggs: []engine.Agg{{Func: engine.Sum, Col: "ts"}}})
	if err != nil || res.Rows[0][0] != int64(50*51/2) {
		t.Errorf("rows were lost or duplicated: %v, %v", res, err)
	}
}

// BenchmarkWrite measures rows per second through Write plus the flush that
// builds and stores the segments (in-memory store, no network).
func BenchmarkWrite(b *testing.B) {
	st := objstore.NewMem()
	w := setup(b, st, Options{Window: time.Hour, MaxRows: 1 << 30})
	events := []string{"putaway", "pick", "audit", "transfer"}
	b.ResetTimer()
	for i := range b.N {
		if err := w.Write(i, events[i%4], float64(i%1000)/10); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(context.Background()); err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "rows/s")
}

func rowsAndSum(t testing.TB, st objstore.Store) (int64, int64) {
	t.Helper()
	res, err := (&engine.Engine{Store: st}).Run(context.Background(), engine.Query{
		Table: "ev", Aggs: []engine.Agg{{Func: engine.Count, Col: "ts"}, {Func: engine.Sum, Col: "ts"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return res.Rows[0][0].(int64), res.Rows[0][1].(int64)
}

func TestWALRecoversBufferedRowsAfterCrash(t *testing.T) {
	ctx := context.Background()
	st := objstore.NewMem()
	dir := t.TempDir()
	w1 := setup(t, st, Options{Window: time.Hour, WALDir: dir})
	for i := range 100 {
		if err := w1.Write(i, "pick", 1.0); err != nil {
			t.Fatal(err)
		}
	}
	if err := w1.WriteDurable(ctx, 100, "pick", 1.0); err != nil {
		t.Fatal(err)
	}
	// "Crash": w1 is abandoned without Close. Nothing was committed.
	if rows, _ := state(t, st); rows != 0 {
		t.Fatalf("%d rows committed before the crash", rows)
	}
	// A crash can also leave half a record at the end of the log.
	appendToFile(t, walName(dir, "ev", "w0", 1), []byte{30, 1, 2, 3})

	w2, err := New(ctx, st, "ev", Options{Window: time.Hour, WALDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, w2, 101, "audit", 2.0)
	if err := w2.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if n, sum := rowsAndSum(t, st); n != 102 || sum != 101*102/2 {
		t.Errorf("after recovery: %d rows, sum %d; want 102 rows, sum %d", n, sum, 101*102/2)
	}
	left, err := listWAL(dir, "ev", "w0")
	if err != nil || len(left) != 0 {
		t.Errorf("log files left after a clean close: %v, %v", left, err)
	}
	// The abandoned writer still holds the same batch. Committing it now
	// must be a no-op, not a duplicate.
	if err := w1.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if n, _ := rowsAndSum(t, st); n != 102 {
		t.Errorf("stale writer duplicated rows: %d", n)
	}
}

func TestWALLeftoverOfCommittedBatchIsNotReplayed(t *testing.T) {
	ctx := context.Background()
	st := objstore.NewMem()
	dir := t.TempDir()
	w1 := setup(t, st, Options{Window: time.Hour, WALDir: dir})
	for i := range 20 {
		if err := w1.WriteDurable(ctx, i, "pick", 1.0); err != nil {
			t.Fatal(err)
		}
	}
	path := walName(dir, "ev", "w0", 1)
	saved, err := os.ReadFile(path)
	if err != nil || len(saved) == 0 {
		t.Fatalf("log not on disk after WriteDurable: %d bytes, %v", len(saved), err)
	}
	if err := w1.Close(ctx); err != nil {
		t.Fatal(err)
	}
	// Crash between the commit and the log delete: the log is still there.
	if err := os.WriteFile(path, saved, 0o644); err != nil {
		t.Fatalf("restore the log file: %v", err)
	}
	w2, err := New(ctx, st, "ev", Options{Window: time.Hour, WALDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if n, _ := rowsAndSum(t, st); n != 20 {
		t.Errorf("%d rows, want 20", n)
	}
}

// lostResponse commits the first manifest update but reports failure.
type lostResponse struct {
	objstore.Store
	left atomic.Int64
}

func (l *lostResponse) PutIfMatch(ctx context.Context, key string, data []byte, etag string) (string, error) {
	e, err := l.Store.PutIfMatch(ctx, key, data, etag)
	if err == nil && etag != "" && l.left.Add(-1) >= 0 {
		return "", errors.New("connection reset")
	}
	return e, err
}

func TestRetryAfterLostResponseDoesNotDuplicate(t *testing.T) {
	ctx := context.Background()
	st := &lostResponse{Store: objstore.NewMem()}
	w := setup(t, st, Options{Window: time.Hour})
	st.left.Store(1)
	for i := range 30 {
		mustWrite(t, w, i, "pick", 1.0)
	}
	if err := w.Flush(ctx); err == nil {
		t.Fatal("flush reported success despite the lost response")
	}
	mustWrite(t, w, 30, "pick", 1.0)
	if err := w.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if n, sum := rowsAndSum(t, st); n != 31 || sum != 30*31/2 {
		t.Errorf("%d rows, sum %d; want 31 rows, sum %d", n, sum, 30*31/2)
	}
}

func BenchmarkWriteWAL(b *testing.B) {
	st := objstore.NewMem()
	w := setup(b, st, Options{Window: time.Hour, MaxRows: 1 << 30, WALDir: b.TempDir()})
	events := []string{"putaway", "pick", "audit", "transfer"}
	b.ResetTimer()
	for i := range b.N {
		if err := w.Write(i, events[i%4], float64(i%1000)/10); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(context.Background()); err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "rows/s")
}
