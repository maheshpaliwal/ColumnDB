package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"coldb/catalog"
	"coldb/objstore"
)

type harness struct {
	t   *testing.T
	srv *Server
	web *httptest.Server
}

// start opens a server over the given directories and serves it on a
// loopback port.
func start(t *testing.T, dataDir, walDir string, window time.Duration) *harness {
	t.Helper()
	st, err := objstore.NewFS(dataDir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	srv, err := Open(context.Background(), st, Options{
		Window: window, WALDir: walDir, CacheBytes: 16 << 20,
		Compact: catalog.CompactOptions{MinSegments: 2},
	})
	if err != nil {
		t.Fatalf("open server: %v", err)
	}
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(web.Close)
	return &harness{t: t, srv: srv, web: web}
}

// call sends a request and decodes the JSON response into out.
func (h *harness) call(method, path, body string, out any) int {
	h.t.Helper()
	req, err := http.NewRequest(method, h.web.URL+path, strings.NewReader(body))
	if err != nil {
		h.t.Fatalf("build request: %v", err)
	}
	resp, err := h.web.Client().Do(req)
	if err != nil {
		h.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		h.t.Fatalf("read response: %v", err)
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			h.t.Fatalf("%s %s: decode %q: %v", method, path, data, err)
		}
	}
	return resp.StatusCode
}

func (h *harness) query(sql string) queryResponse {
	h.t.Helper()
	var out queryResponse
	if status := h.call(http.MethodPost, "/query", sql, &out); status != http.StatusOK {
		h.t.Fatalf("query %q: status %d", sql, status)
	}
	return out
}

const createEvents = `{
	"name": "events",
	"columns": [
		{"name": "ts", "type": "int64"},
		{"name": "event", "type": "string"},
		{"name": "qty", "type": "int64"},
		{"name": "price", "type": "float64"}
	],
	"sort_key": "ts",
	"rollups": [{"name": "by_event", "dims": ["event"], "measures": ["qty"]}]
}`

func TestCreateWriteQuery(t *testing.T) {
	// wait=commit returns at the next window, so keep the window short.
	h := start(t, t.TempDir(), t.TempDir(), 20*time.Millisecond)

	var table tableResponse
	if status := h.call(http.MethodPost, "/tables", createEvents, &table); status != http.StatusCreated {
		t.Fatalf("create: status %d", status)
	}
	if table.Name != "events" || len(table.Columns) != 4 || table.SortKey != "ts" || len(table.Rollups) != 1 {
		t.Errorf("create response: %+v", table)
	}

	// A JSON array, waiting until the rows are queryable.
	var wrote writeResponse
	rows := `[
		{"ts": 1, "event": "pick", "qty": 2, "price": 1.5},
		{"ts": 2, "event": "putaway", "qty": 3, "price": 2},
		{"ts": 3, "event": "pick", "qty": 4, "price": 0.5}
	]`
	if status := h.call(http.MethodPost, "/tables/events/rows?wait=commit", rows, &wrote); status != http.StatusOK || wrote.Rows != 3 {
		t.Fatalf("write: status %d, %+v", status, wrote)
	}
	// Newline-delimited objects, also committed.
	ndjson := `{"ts": 4, "event": "audit", "qty": 1, "price": 9}` + "\n" + `{"ts": 5, "event": "pick", "qty": 5, "price": 3}`
	if status := h.call(http.MethodPost, "/tables/events/rows?wait=commit", ndjson, &wrote); status != http.StatusOK || wrote.Rows != 2 {
		t.Fatalf("ndjson write: status %d, %+v", status, wrote)
	}

	got := h.query("select event, sum(qty) as total, count(*) from events group by event order by total desc")
	wantRows := [][]any{{"pick", 11.0, 3.0}, {"putaway", 3.0, 1.0}, {"audit", 1.0, 1.0}} // JSON numbers decode as float64
	if !reflect.DeepEqual(got.Columns, []string{"event", "total", "count(*)"}) || !reflect.DeepEqual(got.Rows, wantRows) {
		t.Errorf("group query: %v %v", got.Columns, got.Rows)
	}
	if got.Stats.SegmentsFromRollup != 0 {
		// Two tiny segments: a rollup of 2-3 rows is not smaller, so none is stored.
		t.Errorf("unexpected rollup use: %+v", got.Stats)
	}
	got = h.query("select ts, price from events where ts between 2 and 4 order by ts desc")
	if !reflect.DeepEqual(got.Rows, [][]any{{4.0, 9.0}, {3.0, 0.5}, {2.0, 2.0}}) {
		t.Errorf("range query: %v", got.Rows)
	}
	// The same query again is answered from the result cache; a write
	// invalidates it at once, without waiting for any TTL.
	if again := h.query("select ts, price from events where ts between 2 and 4 order by ts desc"); !again.Stats.Cached {
		t.Error("repeated query was not served from the cache")
	}
	h.call(http.MethodPost, "/tables/events/rows?wait=commit", `{"ts": 3, "event": "audit", "qty": 0, "price": 7}`, nil)
	if got = h.query("select ts, price from events where ts between 2 and 4 order by ts desc"); len(got.Rows) != 4 || got.Stats.Cached {
		t.Errorf("after a write: %d rows, cached=%v", len(got.Rows), got.Stats.Cached)
	}

	if status := h.call(http.MethodGet, "/tables/events", "", &table); status != http.StatusOK || table.Rows != 6 || table.Segments != 3 {
		t.Errorf("table info: status %d, %+v", status, table)
	}
	var list tablesResponse
	if h.call(http.MethodGet, "/tables", "", &list); !reflect.DeepEqual(list.Tables, []string{"events"}) {
		t.Errorf("table list: %v", list.Tables)
	}

	// A rollup added later shows up on the table.
	if status := h.call(http.MethodPost, "/tables/events/rollups", `{"name": "by_qty", "dims": ["qty"], "measures": ["price"]}`, &table); status != http.StatusCreated || len(table.Rollups) != 2 {
		t.Errorf("add rollup: status %d, %d rollups", status, len(table.Rollups))
	}

	// Compaction merges the three small segments and queries still agree.
	h.srv.compactAll(context.Background())
	h.call(http.MethodGet, "/tables/events", "", &table)
	got = h.query("select count(*), sum(qty) from events")
	if table.Segments != 1 || !reflect.DeepEqual(got.Rows, [][]any{{6.0, 15.0}}) {
		t.Errorf("after compaction: %d segments, %v", table.Segments, got.Rows)
	}
}

func TestErrors(t *testing.T) {
	h := start(t, t.TempDir(), t.TempDir(), time.Hour)
	h.call(http.MethodPost, "/tables", createEvents, nil)
	cases := []struct {
		name   string
		method string
		path   string
		body   string
		status int
		want   string
	}{
		{name: "duplicate table", method: http.MethodPost, path: "/tables", body: createEvents, status: http.StatusConflict, want: "already exists"},
		{name: "bad table name", method: http.MethodPost, path: "/tables", body: `{"name": "../x", "columns": [{"name": "a", "type": "int64"}]}`, status: http.StatusBadRequest, want: "must match"},
		{name: "bad column type", method: http.MethodPost, path: "/tables", body: `{"name": "t", "columns": [{"name": "a", "type": "date"}]}`, status: http.StatusBadRequest, want: "not int64"},
		{name: "bad sort key", method: http.MethodPost, path: "/tables", body: `{"name": "t", "columns": [{"name": "a", "type": "int64"}], "sort_key": "b"}`, status: http.StatusBadRequest, want: "sort key"},
		{name: "bad retention", method: http.MethodPost, path: "/tables", body: `{"name": "t", "columns": [{"name": "a", "type": "string"}], "retention": {"column": "a", "unit": "s", "keep_seconds": 60}}`, status: http.StatusBadRequest, want: "must be an int64 column"},
		{name: "duplicate rollup", method: http.MethodPost, path: "/tables/events/rollups", body: `{"name": "by_event", "dims": ["event"]}`, status: http.StatusBadRequest, want: "unique name"},
		{name: "rollup on unknown table", method: http.MethodPost, path: "/tables/nope/rollups", body: `{"name": "r", "dims": ["event"]}`, status: http.StatusNotFound, want: "not found"},
		{name: "sql syntax", method: http.MethodPost, path: "/query", body: "select from events", status: http.StatusBadRequest, want: "expected a column"},
		{name: "unknown table", method: http.MethodPost, path: "/query", body: "select * from nope", status: http.StatusNotFound, want: "not found"},
		{name: "unknown column", method: http.MethodPost, path: "/query", body: "select nope from events", status: http.StatusBadRequest, want: "unknown column"},
		{name: "type mismatch", method: http.MethodPost, path: "/query", body: "select ts from events where ts = 'x'", status: http.StatusBadRequest, want: "bad predicate"},
		{name: "write to unknown table", method: http.MethodPost, path: "/tables/nope/rows", body: `{}`, status: http.StatusNotFound, want: "not found"},
		{name: "missing column", method: http.MethodPost, path: "/tables/events/rows", body: `{"ts": 1, "event": "a", "qty": 1, "cost": 1}`, status: http.StatusBadRequest, want: `column "price" is missing`},
		{name: "wrong value type", method: http.MethodPost, path: "/tables/events/rows", body: `[{"ts": 1.5, "event": "a", "qty": 1, "price": 1}]`, status: http.StatusBadRequest, want: "not a valid int64"},
		{name: "extra field", method: http.MethodPost, path: "/tables/events/rows", body: `{"ts": 1, "event": "a", "qty": 1, "price": 1, "x": 2}`, status: http.StatusBadRequest, want: "has 5 fields"},
		{name: "bad wait", method: http.MethodPost, path: "/tables/events/rows?wait=forever", body: `[]`, status: http.StatusBadRequest, want: "wait must be"},
		{name: "table info for unknown table", method: http.MethodGet, path: "/tables/nope", status: http.StatusNotFound, want: "not found"},
	}
	for _, c := range cases {
		var out errorResponse
		status := h.call(c.method, c.path, c.body, &out)
		if status != c.status || !strings.Contains(out.Error, c.want) {
			t.Errorf("%s: status %d, error %q; want %d containing %q", c.name, status, out.Error, c.status, c.want)
		}
	}
	// A rejected write buffers nothing, including the valid rows before the bad one.
	h.call(http.MethodPost, "/tables/events/rows", `[{"ts": 1, "event": "a", "qty": 1, "price": 1}, {"ts": "bad"}]`, nil)
	if err := h.srv.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := h.srv.Close(context.Background()); err != nil {
		t.Errorf("second close: %v", err)
	}
	var out errorResponse
	if status := h.call(http.MethodPost, "/tables/events/rows", `{"ts": 1, "event": "a", "qty": 1, "price": 1}`, &out); status != http.StatusServiceUnavailable {
		t.Errorf("write after close: status %d, %q", status, out.Error)
	}
}

func TestRestartRecoversDurableRows(t *testing.T) {
	dataDir, walDir := t.TempDir(), t.TempDir()
	first := start(t, dataDir, walDir, time.Hour)
	first.call(http.MethodPost, "/tables", createEvents, nil)
	first.call(http.MethodPost, "/tables/events/rows", `{"ts": 1, "event": "pick", "qty": 1, "price": 1}`, nil)
	// Commit that row now; the one-hour window keeps the next ones buffered.
	writer, err := first.srv.writer(context.Background(), "events")
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	if err := writer.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	// Acknowledged as durable, but still only in the buffer and the log.
	var wrote writeResponse
	rows := `[{"ts": 2, "event": "pick", "qty": 2, "price": 1}, {"ts": 3, "event": "audit", "qty": 3, "price": 1}]`
	if status := first.call(http.MethodPost, "/tables/events/rows", rows, &wrote); status != http.StatusOK || wrote.Rows != 2 {
		t.Fatalf("durable write: status %d, %+v", status, wrote)
	}
	if got := first.query("select count(*) from events"); !reflect.DeepEqual(got.Rows, [][]any{{1.0}}) {
		t.Fatalf("before the crash the buffered rows should not be queryable: %v", got.Rows)
	}
	// Crash: the first server is abandoned without Close.

	second := start(t, dataDir, walDir, 20*time.Millisecond)
	deadline := time.Now().Add(5 * time.Second)
	var got queryResponse
	for time.Now().Before(deadline) {
		got = second.query("select count(*), sum(qty) from events")
		if reflect.DeepEqual(got.Rows, [][]any{{3.0, 6.0}}) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !reflect.DeepEqual(got.Rows, [][]any{{3.0, 6.0}}) {
		t.Errorf("after restart: %v, want 3 rows with qty 6", got.Rows)
	}
	if err := second.srv.Close(context.Background()); err != nil {
		t.Errorf("close: %v", err)
	}
}

func TestQueryLimits(t *testing.T) {
	st, err := objstore.NewFS(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	open := func(opts Options) *harness {
		t.Helper()
		opts.Window = 20 * time.Millisecond
		srv, err := Open(context.Background(), st, opts)
		if err != nil {
			t.Fatalf("open server: %v", err)
		}
		web := httptest.NewServer(srv.Handler())
		t.Cleanup(web.Close)
		return &harness{t: t, srv: srv, web: web}
	}
	h := open(Options{MaxResultRows: 2})
	h.call(http.MethodPost, "/tables", createEvents, nil)
	rows := `[{"ts": 1, "event": "a", "qty": 1, "price": 1}, {"ts": 2, "event": "b", "qty": 1, "price": 1}, {"ts": 3, "event": "c", "qty": 1, "price": 1}]`
	if status := h.call(http.MethodPost, "/tables/events/rows?wait=commit", rows, nil); status != http.StatusOK {
		t.Fatalf("write: status %d", status)
	}
	var out errorResponse
	if status := h.call(http.MethodPost, "/query", "select * from events", &out); status != http.StatusBadRequest || !strings.Contains(out.Error, "more than 2 rows") {
		t.Errorf("unbounded query: status %d, %q", status, out.Error)
	}
	// ORDER BY with a LIMIT inside the cap is fine however many rows match.
	if got := h.query("select ts from events order by ts desc limit 2"); !reflect.DeepEqual(got.Rows, [][]any{{3.0}, {2.0}}) {
		t.Errorf("latest two: %v", got.Rows)
	}
	if status := h.call(http.MethodPost, "/query", "select ts from events order by ts desc", &out); status != http.StatusBadRequest {
		t.Errorf("order by without a limit, over the cap: status %d, %q", status, out.Error)
	}
	if got := h.query("select ts from events limit 2"); len(got.Rows) != 2 {
		t.Errorf("limit 2: %v", got.Rows)
	}
	if got := h.query("select ts from events where ts >= 2 order by ts desc"); !reflect.DeepEqual(got.Rows, [][]any{{3.0}, {2.0}}) {
		t.Errorf("filtered to two rows: %v", got.Rows)
	}
	if err := h.srv.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}

	// A query that outlives the timeout is cut off and reported as such.
	slow := open(Options{QueryTimeout: time.Nanosecond})
	if status := slow.call(http.MethodPost, "/query", "select ts from events limit 1", &out); status != http.StatusGatewayTimeout || !strings.Contains(out.Error, "longer than") {
		t.Errorf("timed-out query: status %d, %q", status, out.Error)
	}
	if err := slow.srv.Close(context.Background()); err != nil {
		t.Errorf("close: %v", err)
	}
}
