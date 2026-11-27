// Package server exposes the database over HTTP: create tables, write rows
// through the windowed writer, and query with SQL. It also runs compaction
// on a timer. There is no authentication, so it must only be served on a
// loopback address.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"coldb/catalog"
	"coldb/engine"
	"coldb/ingest"
	"coldb/objstore"
	"coldb/segment"
	"coldb/sql"
)

const (
	defaultMaxBody       = 64 << 20
	defaultCompactEvery  = time.Minute
	defaultMaxResultRows = 1_000_000
	defaultQueryTimeout  = 30 * time.Second
	resultCacheEntries   = 10_000
	// The server invalidates the engine's manifest cache on every commit
	// and compaction it makes, so this only bounds how long a change made
	// by another process can go unseen.
	manifestTTL = 10 * time.Second

	// The orphan sweep lists every file of a table, so it runs on one
	// compaction pass in this many.
	orphanSweepEvery = 30

	waitNone    = "none"
	waitDurable = "durable"
	waitCommit  = "commit"

	manifestSuffix = "/manifest.json"
	tablesPrefix   = "tables/"
)

var tableName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

type Options struct {
	// Window is the write window. Zero means the writer's default (10s).
	Window time.Duration
	// WALDir enables the write-ahead log. Empty disables it.
	WALDir string
	// CacheBytes is the memory budget for decoded columns.
	CacheBytes int64
	// CompactEvery is the pause between compaction passes.
	CompactEvery time.Duration
	Compact      catalog.CompactOptions
	// MaxResultRows caps the rows or groups one query may return.
	MaxResultRows int
	// QueryTimeout ends a query that runs longer than this.
	QueryTimeout time.Duration
	// MaxBodyBytes bounds a request body.
	MaxBodyBytes int64
	Logger       *slog.Logger
}

type Server struct {
	st   objstore.Store
	eng  *engine.Engine
	opts Options
	log  *slog.Logger

	mu      sync.Mutex
	writers map[string]*ingest.Writer
	closed  bool

	passes atomic.Int64 // compaction passes run so far
}

// Open builds a server and opens a writer for every existing table, which
// replays any rows left in the write-ahead log by a crash.
func Open(ctx context.Context, st objstore.Store, opts Options) (*Server, error) {
	if opts.CompactEvery <= 0 {
		opts.CompactEvery = defaultCompactEvery
	}
	if opts.MaxBodyBytes <= 0 {
		opts.MaxBodyBytes = defaultMaxBody
	}
	if opts.MaxResultRows <= 0 {
		opts.MaxResultRows = defaultMaxResultRows
	}
	if opts.QueryTimeout <= 0 {
		opts.QueryTimeout = defaultQueryTimeout
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	s := &Server{
		st:      st,
		opts:    opts,
		log:     opts.Logger,
		writers: map[string]*ingest.Writer{},
		eng: &engine.Engine{
			Store: st, CacheBytes: opts.CacheBytes, MaxRows: opts.MaxResultRows,
			ManifestTTL: manifestTTL, ResultCacheEntries: resultCacheEntries,
		},
	}
	tables, err := s.tables(ctx)
	if err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}
	for _, table := range tables {
		if _, err := s.writer(ctx, table); err != nil {
			return nil, fmt.Errorf("open table %q: %w", table, err)
		}
	}
	return s, nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		s.respond(w, http.StatusOK, healthResponse{Status: "ok"})
	})
	mux.HandleFunc("POST /query", s.handleQuery)
	mux.HandleFunc("GET /tables", s.handleListTables)
	mux.HandleFunc("POST /tables", s.handleCreateTable)
	mux.HandleFunc("GET /tables/{name}", s.handleTable)
	mux.HandleFunc("POST /tables/{name}/rows", s.handleWrite)
	mux.HandleFunc("POST /tables/{name}/rollups", s.handleAddRollup)
	return mux
}

// RunCompaction compacts every table each CompactEvery until ctx is done.
func (s *Server) RunCompaction(ctx context.Context) {
	ticker := time.NewTicker(s.opts.CompactEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.compactAll(ctx)
		}
	}
}

// Close commits buffered rows and stops the writers. It is safe to call
// more than once.
func (s *Server) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	writers := s.writers
	s.writers = map[string]*ingest.Writer{}
	s.mu.Unlock()

	var errs []error
	for table, w := range writers {
		if err := w.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close table %q: %w", table, err))
		}
	}
	return errors.Join(errs...)
}

type healthResponse struct {
	Status string `json:"status"`
}

type errorResponse struct {
	Error string `json:"error"`
}

type column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type tableRequest struct {
	Name         string           `json:"name"`
	Columns      []column         `json:"columns"`
	SortKey      string           `json:"sort_key"`
	PartitionKey string           `json:"partition_key"`
	Partitions   int              `json:"partitions"`
	Rollups      []catalog.Rollup `json:"rollups"`
	// Retention is optional: absent means data is kept for ever.
	Retention *catalog.Retention `json:"retention,omitempty"`
}

type tableResponse struct {
	tableRequest
	Rows     int64 `json:"rows"`
	Segments int   `json:"segments"`
	Version  int64 `json:"version"`
}

type tablesResponse struct {
	Tables []string `json:"tables"`
}

type queryRequest struct {
	SQL string `json:"sql"`
}

type queryStats struct {
	SegmentsTotal      int     `json:"segments_total"`
	SegmentsScanned    int     `json:"segments_scanned"`
	SegmentsFromRollup int     `json:"segments_from_rollup"`
	RowsScanned        int64   `json:"rows_scanned"`
	RowsMatched        int64   `json:"rows_matched"`
	ElapsedMs          float64 `json:"elapsed_ms"`
	Cached             bool    `json:"cached"`
}

type queryResponse struct {
	Columns []string   `json:"columns"`
	Rows    [][]any    `json:"rows"`
	Stats   queryStats `json:"stats"`
}

type writeResponse struct {
	Rows int `json:"rows"`
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	body, err := s.body(w, r)
	if err != nil {
		s.fail(w, r, http.StatusBadRequest, err)
		return
	}
	text := string(body)
	if strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		var req queryRequest
		if err := json.Unmarshal(body, &req); err != nil {
			s.fail(w, r, http.StatusBadRequest, fmt.Errorf("decode request: %v", err))
			return
		}
		text = req.SQL
	}
	stmt, err := sql.Parse(text)
	if err != nil {
		s.fail(w, r, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.opts.QueryTimeout)
	defer cancel()
	res, err := stmt.Run(ctx, s.eng)
	if errors.Is(err, context.DeadlineExceeded) {
		s.fail(w, r, http.StatusGatewayTimeout, fmt.Errorf("query ran longer than %s", s.opts.QueryTimeout))
		return
	}
	if err != nil {
		s.fail(w, r, statusOf(err), err)
		return
	}
	rows := res.Rows
	if rows == nil {
		rows = [][]any{}
	}
	for _, row := range rows {
		for i, v := range row {
			// JSON has no NaN or infinity.
			if f, ok := v.(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
				row[i] = nil
			}
		}
	}
	s.respond(w, http.StatusOK, queryResponse{
		Columns: res.Columns,
		Rows:    rows,
		Stats: queryStats{
			SegmentsTotal:      res.Stats.SegmentsTotal,
			SegmentsScanned:    res.Stats.SegmentsScanned,
			SegmentsFromRollup: res.Stats.SegmentsFromRollup,
			RowsScanned:        res.Stats.RowsScanned,
			RowsMatched:        res.Stats.RowsMatched,
			ElapsedMs:          float64(res.Stats.Elapsed.Microseconds()) / 1000,
			Cached:             res.Stats.ResultCached,
		},
	})
}

func (s *Server) handleListTables(w http.ResponseWriter, r *http.Request) {
	tables, err := s.tables(r.Context())
	if err != nil {
		s.fail(w, r, statusOf(err), err)
		return
	}
	s.respond(w, http.StatusOK, tablesResponse{Tables: tables})
}

func (s *Server) handleCreateTable(w http.ResponseWriter, r *http.Request) {
	body, err := s.body(w, r)
	if err != nil {
		s.fail(w, r, http.StatusBadRequest, err)
		return
	}
	var req tableRequest
	if err := json.Unmarshal(body, &req); err != nil {
		s.fail(w, r, http.StatusBadRequest, fmt.Errorf("decode request: %v", err))
		return
	}
	if !tableName.MatchString(req.Name) {
		s.fail(w, r, http.StatusBadRequest, fmt.Errorf("table name %q must match %s", req.Name, tableName))
		return
	}
	schema := make(segment.Schema, len(req.Columns))
	for i, c := range req.Columns {
		typ, ok := segment.ParseType(c.Type)
		if !ok {
			s.fail(w, r, http.StatusBadRequest, fmt.Errorf("column %q: type %q is not int64, float64 or string", c.Name, c.Type))
			return
		}
		schema[i] = segment.Field{Name: c.Name, Type: typ}
	}
	err = catalog.Create(r.Context(), s.st, req.Name, schema, catalog.Options{
		SortKey: req.SortKey, PartitionKey: req.PartitionKey, Partitions: req.Partitions, Rollups: req.Rollups,
		Retention: req.Retention,
	})
	switch {
	case errors.Is(err, catalog.ErrExists):
		s.fail(w, r, http.StatusConflict, err)
	case err != nil:
		// Everything else Create rejects is a problem with the definition.
		s.fail(w, r, http.StatusBadRequest, err)
	default:
		s.handleTableNamed(w, r, req.Name, http.StatusCreated)
	}
}

// handleAddRollup defines a rollup on an existing table. Existing data is
// filled in by compaction over the following passes.
func (s *Server) handleAddRollup(w http.ResponseWriter, r *http.Request) {
	body, err := s.body(w, r)
	if err != nil {
		s.fail(w, r, http.StatusBadRequest, err)
		return
	}
	var rollup catalog.Rollup
	if err := json.Unmarshal(body, &rollup); err != nil {
		s.fail(w, r, http.StatusBadRequest, fmt.Errorf("decode request: %v", err))
		return
	}
	name := r.PathValue("name")
	if err := catalog.AddRollup(r.Context(), s.st, name, rollup); err != nil {
		s.fail(w, r, statusOf(err), err)
		return
	}
	s.eng.Invalidate(name)
	s.handleTableNamed(w, r, name, http.StatusCreated)
}

func (s *Server) handleTable(w http.ResponseWriter, r *http.Request) {
	s.handleTableNamed(w, r, r.PathValue("name"), http.StatusOK)
}

func (s *Server) handleTableNamed(w http.ResponseWriter, r *http.Request, name string, status int) {
	m, _, err := catalog.Load(r.Context(), s.st, name)
	if err != nil {
		s.fail(w, r, statusOf(err), err)
		return
	}
	resp := tableResponse{
		tableRequest: tableRequest{
			Name: m.Table, SortKey: m.SortKey, PartitionKey: m.PartitionKey, Partitions: m.Partitions, Rollups: m.Rollups,
			Retention: m.Retention,
		},
		Rows: m.Rows, Segments: len(m.Segments), Version: m.Version,
	}
	for _, f := range m.Schema {
		resp.Columns = append(resp.Columns, column{Name: f.Name, Type: f.Type.String()})
	}
	s.respond(w, status, resp)
}

// handleWrite accepts a JSON array of objects, or objects one after another
// (NDJSON). The whole request is checked before any row is buffered. The
// wait query parameter picks what the response waits for: "none", "durable"
// (on disk in the log; the default when the log is on) or "commit"
// (queryable).
func (s *Server) handleWrite(w http.ResponseWriter, r *http.Request) {
	wait := r.URL.Query().Get("wait")
	if wait == "" {
		wait = waitNone
		if s.opts.WALDir != "" {
			wait = waitDurable
		}
	}
	if wait != waitNone && wait != waitDurable && wait != waitCommit {
		s.fail(w, r, http.StatusBadRequest, fmt.Errorf("wait must be %s, %s or %s", waitNone, waitDurable, waitCommit))
		return
	}
	writer, err := s.writer(r.Context(), r.PathValue("name"))
	if err != nil {
		s.fail(w, r, statusOf(err), err)
		return
	}
	body, err := s.body(w, r)
	if err != nil {
		s.fail(w, r, http.StatusBadRequest, err)
		return
	}
	rows, err := decodeRows(body, writer.Schema())
	if err != nil {
		s.fail(w, r, http.StatusBadRequest, err)
		return
	}
	for i, row := range rows {
		switch {
		case i < len(rows)-1 || wait == waitNone:
			err = writer.Write(row...)
		case wait == waitDurable:
			// The log is written in order, so this covers the rows before it.
			err = writer.WriteDurable(r.Context(), row...)
		default:
			err = writer.WriteSync(r.Context(), row...)
		}
		if err != nil {
			s.fail(w, r, statusOf(err), fmt.Errorf("after %d of %d rows: %w", i, len(rows), err))
			return
		}
	}
	s.respond(w, http.StatusOK, writeResponse{Rows: len(rows)})
}

// decodeRows turns the request body into one value per schema column for
// each row.
func decodeRows(body []byte, schema segment.Schema) ([][]any, error) {
	var objects []map[string]json.RawMessage
	if trimmed := bytes.TrimLeft(body, " \t\r\n"); len(trimmed) > 0 && trimmed[0] == '[' {
		if err := json.Unmarshal(body, &objects); err != nil {
			return nil, fmt.Errorf("decode rows: %v", err)
		}
	} else {
		dec := json.NewDecoder(bytes.NewReader(body))
		for {
			var object map[string]json.RawMessage
			err := dec.Decode(&object)
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("decode row %d: %v", len(objects)+1, err)
			}
			objects = append(objects, object)
		}
	}
	rows := make([][]any, len(objects))
	for n, object := range objects {
		if len(object) != len(schema) {
			return nil, fmt.Errorf("row %d: has %d fields, the table has %d columns", n+1, len(object), len(schema))
		}
		row := make([]any, len(schema))
		for i, f := range schema {
			raw, ok := object[f.Name]
			if !ok {
				return nil, fmt.Errorf("row %d: column %q is missing", n+1, f.Name)
			}
			var err error
			switch f.Type {
			case segment.Int64:
				row[i], err = strconv.ParseInt(string(raw), 10, 64)
			case segment.Float64:
				row[i], err = strconv.ParseFloat(string(raw), 64)
			default:
				var text string
				err = json.Unmarshal(raw, &text)
				row[i] = text
			}
			if err != nil {
				return nil, fmt.Errorf("row %d: column %q is not a valid %s: %s", n+1, f.Name, f.Type, raw)
			}
		}
		rows[n] = row
	}
	return rows, nil
}

// writer returns the table's writer, opening it on first use.
func (s *Server) writer(ctx context.Context, table string) (*ingest.Writer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ingest.ErrClosed
	}
	if w, ok := s.writers[table]; ok {
		return w, nil
	}
	if !tableName.MatchString(table) {
		return nil, fmt.Errorf("table %q: %w", table, objstore.ErrNotFound)
	}
	w, err := ingest.New(ctx, s.st, table, ingest.Options{
		Window:   s.opts.Window,
		WALDir:   s.opts.WALDir,
		OnCommit: func() { s.eng.Invalidate(table) },
		OnError: func(err error) {
			s.log.Error("background write", "table", table, "error", err)
		},
	})
	if err != nil {
		return nil, err
	}
	s.writers[table] = w
	return w, nil
}

func (s *Server) tables(ctx context.Context) ([]string, error) {
	keys, err := s.st.List(ctx, tablesPrefix)
	if err != nil {
		return nil, err
	}
	tables := []string{}
	for _, key := range keys {
		name, ok := strings.CutSuffix(strings.TrimPrefix(key, tablesPrefix), manifestSuffix)
		if ok && tableName.MatchString(name) {
			tables = append(tables, name)
		}
	}
	return tables, nil
}

func (s *Server) compactAll(ctx context.Context) {
	tables, err := s.tables(ctx)
	if err != nil {
		s.log.Error("compaction: list tables", "error", err)
		return
	}
	opts := s.opts.Compact
	opts.SweepOrphans = s.passes.Add(1)%orphanSweepEvery == 0
	for _, table := range tables {
		stats, err := catalog.Compact(ctx, s.st, table, opts)
		if err != nil {
			s.log.Error("compaction", "table", table, "error", err)
			continue
		}
		if stats != (catalog.CompactStats{}) {
			s.eng.Invalidate(table)
			s.log.Info("compaction", "table", table, "merged", stats.Merged, "created", stats.Created, "deleted", stats.Deleted, "expired", stats.Expired, "orphans", stats.Orphans, "backfilled", stats.Backfilled)
		}
	}
}

func (s *Server) body(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.opts.MaxBodyBytes))
	if err != nil {
		return nil, fmt.Errorf("read request body: %v", err)
	}
	return body, nil
}

func (s *Server) respond(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		s.log.Error("write response", "error", err)
	}
}

func (s *Server) fail(w http.ResponseWriter, r *http.Request, status int, err error) {
	if status >= http.StatusInternalServerError {
		s.log.Error("request", "method", r.Method, "path", r.URL.Path, "error", err)
	}
	if status == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", "1")
	}
	s.respond(w, status, errorResponse{Error: err.Error()})
}

// statusOf maps an error from the layers below to an HTTP status. Anything
// unrecognised is a server error, so a storage failure is never reported as
// the caller's mistake.
func statusOf(err error) int {
	switch {
	case errors.Is(err, objstore.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, engine.ErrBadQuery), errors.Is(err, catalog.ErrInvalid):
		return http.StatusBadRequest
	case errors.Is(err, ingest.ErrFull):
		return http.StatusTooManyRequests
	case errors.Is(err, ingest.ErrClosed):
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}
