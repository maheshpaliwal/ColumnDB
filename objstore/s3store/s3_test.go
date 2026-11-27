package s3store_test

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"coldb/catalog"
	"coldb/engine"
	"coldb/ingest"
	"coldb/objstore"
	"coldb/objstore/s3store"
	"coldb/objstore/storetest"
	"coldb/segment"
)

// These tests need a running S3-compatible server. Point them at one with:
//
//	COLDB_S3_ENDPOINT=http://127.0.0.1:9000 COLDB_S3_BUCKET=coldb-test \
//	COLDB_S3_ACCESS_KEY=... COLDB_S3_SECRET_KEY=... go test ./objstore/s3store
func newStore(t *testing.T) *s3store.Store {
	t.Helper()
	endpoint := os.Getenv("COLDB_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("COLDB_S3_ENDPOINT is not set; skipping tests against an S3-compatible server")
	}
	st, err := s3store.New(context.Background(), s3store.Config{
		Bucket:    os.Getenv("COLDB_S3_BUCKET"),
		Region:    "us-east-1",
		Endpoint:  endpoint,
		PathStyle: true,
		AccessKey: os.Getenv("COLDB_S3_ACCESS_KEY"),
		SecretKey: os.Getenv("COLDB_S3_SECRET_KEY"),
		// A fresh prefix per test keeps runs independent.
		Prefix: fmt.Sprintf("%s-%d/", t.Name(), time.Now().UnixNano()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateBucket(context.Background()); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestS3Conformance(t *testing.T) {
	storetest.Conformance(t, newStore(t))
}

// The approved setup end to end: local disk serves queries, S3 is the
// backup, rows arrive through the windowed writer, and the disk is lost.
func TestLocalDiskWithS3Backup(t *testing.T) {
	ctx := context.Background()
	backup := newStore(t)
	disk1, err := objstore.NewFS(t.TempDir())
	if err != nil {
		t.Fatalf("open a disk store: %v", err)
	}
	st := &objstore.Tiered{Local: disk1, Backup: backup}

	schema := segment.Schema{
		{Name: "ts", Type: segment.Int64},
		{Name: "event", Type: segment.String},
		{Name: "qty", Type: segment.Int64},
	}
	if err := catalog.Create(ctx, st, "ev", schema, catalog.Options{SortKey: "ts"}); err != nil {
		t.Fatal(err)
	}
	w, err := ingest.New(ctx, st, "ev", ingest.Options{Window: 50 * time.Millisecond, WALDir: t.TempDir(), SegRows: 2000})
	if err != nil {
		t.Fatal(err)
	}
	events := []string{"pick", "putaway", "audit"}
	for i := range 10000 {
		if err := w.Write(i, events[i%3], i%7); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(ctx); err != nil {
		t.Fatal(err)
	}

	q := engine.Query{
		Table: "ev", Where: []engine.Pred{{Col: "ts", Op: engine.Ge, Val: 2500}},
		GroupBy: []string{"event"}, Aggs: []engine.Agg{{Func: engine.Sum, Col: "qty"}, {Func: engine.Count}},
	}
	want, err := (&engine.Engine{Store: st}).Run(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, row := range want.Rows {
		total += row[2].(int64)
	}
	if len(want.Rows) != 3 || total != 7500 {
		t.Fatalf("query on the first disk: %v", want.Rows)
	}
	keys, err := backup.List(ctx, "tables/ev/")
	if err != nil || len(keys) < 2 {
		t.Fatalf("backup holds %d objects, %v", len(keys), err)
	}

	// Lose the disk. A new one refills from S3 and answers the same.
	disk2, err := objstore.NewFS(t.TempDir())
	if err != nil {
		t.Fatalf("open a disk store: %v", err)
	}
	st2 := &objstore.Tiered{Local: disk2, Backup: backup}
	n, err := st2.Restore(ctx, "tables/ev/")
	if err != nil || n != len(keys) {
		t.Fatalf("restore copied %d of %d objects, %v", n, len(keys), err)
	}
	got, err := (&engine.Engine{Store: st2}).Run(ctx, q)
	if err != nil || !reflect.DeepEqual(got.Rows, want.Rows) {
		t.Errorf("after restore: %v, %v; want %v", got, err, want.Rows)
	}
	// And it keeps taking writes.
	w2, err := ingest.New(ctx, st2, "ev", ingest.Options{Window: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if err := w2.Write(10000, "pick", 1); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if m, _, err := catalog.Load(ctx, st2, "ev"); err != nil || m.Rows != 10001 {
		t.Errorf("after a write on the new disk: %+v rows, %v", m, err)
	}
}
