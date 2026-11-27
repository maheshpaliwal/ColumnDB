// Package ingest batches single-row writes. Rows collect in memory for one
// window (10 seconds by default) and are then written to the store as one
// batch of segments with a single manifest commit, which keeps the file
// count independent of the row rate.
//
// With a write-ahead log (Options.WALDir) buffered rows also survive a
// crash: they are replayed on the next start. Every batch carries a
// sequence number that the manifest records, so a batch that is retried or
// replayed is never committed twice.
package ingest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"coldb/catalog"
	"coldb/objstore"
	"coldb/segment"
)

var (
	ErrClosed = errors.New("ingest: writer is closed")
	// ErrFull means flushes are not keeping up (or the store is failing) and
	// the buffer has reached its hard cap. The caller should back off.
	ErrFull = errors.New("ingest: write buffer is full")
)

type Options struct {
	// Window is how long rows are collected before a flush. Default 10s.
	Window time.Duration
	// MaxRows triggers an early flush. The buffer refuses writes at four
	// times this. Default 1,000,000.
	MaxRows int
	// SegRows is the largest segment a flush writes. Default 1,000,000.
	SegRows int
	// OnError is called when a background flush or log sync fails. A failed
	// batch is kept and retried on the next flush.
	OnError func(error)
	// OnCommit is called after each batch is committed to the store.
	OnCommit func()
	// WALDir enables the write-ahead log, stored in this directory. Empty
	// disables it: rows buffered at the time of a crash are then lost.
	WALDir string
	// WALSync is how often the log is forced to disk. Default 20ms.
	WALSync time.Duration
	// ID names this writer. Only one live writer may use an ID for a table.
	// Default "w0".
	ID string
}

// Writer buffers rows for one table. It is safe for concurrent use.
type Writer struct {
	st     objstore.Store
	table  string
	schema segment.Schema
	opts   Options

	mu          sync.Mutex
	cur         *batch   // receiving rows
	pending     []*batch // sealed, waiting to be committed, oldest first
	buffered    int      // rows in cur and pending
	wal         *walFile // log of cur; nil when disabled
	walErr      error    // sticky: the log is broken, refuse writes
	walBuf      []byte
	syncWaiters []chan error
	closed      bool

	flushMu sync.Mutex // one flush at a time
	kick    chan struct{}
	stop    chan struct{}
	wg      sync.WaitGroup
}

type batch struct {
	seq     int64
	cols    []segment.Column
	rows    int
	waiters []chan error
	walPath string
}

func New(ctx context.Context, st objstore.Store, table string, opts Options) (*Writer, error) {
	m, _, err := catalog.Load(ctx, st, table)
	if err != nil {
		return nil, err
	}
	if opts.Window <= 0 {
		opts.Window = 10 * time.Second
	}
	if opts.MaxRows <= 0 {
		opts.MaxRows = 1_000_000
	}
	if opts.SegRows <= 0 {
		opts.SegRows = 1_000_000
	}
	if opts.WALSync <= 0 {
		opts.WALSync = 20 * time.Millisecond
	}
	if opts.ID == "" {
		opts.ID = "w0"
	}
	w := &Writer{
		st: st, table: table, schema: m.Schema, opts: opts,
		kick: make(chan struct{}, 1), stop: make(chan struct{}),
	}

	seq := m.Applied[opts.ID]
	if opts.WALDir != "" {
		if err := os.MkdirAll(opts.WALDir, 0o755); err != nil {
			return nil, err
		}
		// Recover: logs at or below the committed sequence are leftovers
		// of batches that made it; the rest hold rows that did not.
		seqs, err := listWAL(opts.WALDir, table, opts.ID)
		if err != nil {
			return nil, err
		}
		for _, s := range seqs {
			path := walName(opts.WALDir, table, opts.ID, s)
			if s <= m.Applied[opts.ID] {
				os.Remove(path)
				continue
			}
			cols, rows, err := readWAL(path, w.schema)
			if err != nil {
				return nil, err
			}
			if rows == 0 {
				os.Remove(path)
				continue
			}
			w.pending = append(w.pending, &batch{seq: s, cols: cols, rows: rows, walPath: path})
			w.buffered += rows
			seq = s
		}
	}
	if err := w.startBatch(seq + 1); err != nil {
		return nil, err
	}
	if len(w.pending) > 0 {
		w.kick <- struct{}{}
	}
	w.wg.Add(1)
	go w.flushLoop()
	if opts.WALDir != "" {
		w.wg.Add(1)
		go w.syncLoop()
	}
	return w, nil
}

// Schema returns the table's columns, in the order Write expects values.
func (w *Writer) Schema() segment.Schema { return w.schema }

// startBatch makes a new empty current batch and its log file. Called with
// mu held (or before the writer is shared).
func (w *Writer) startBatch(seq int64) error {
	b := &batch{seq: seq, cols: make([]segment.Column, len(w.schema))}
	for i, f := range w.schema {
		b.cols[i].Type = f.Type
	}
	w.cur, w.wal = b, nil
	if w.opts.WALDir == "" {
		return nil
	}
	b.walPath = walName(w.opts.WALDir, w.table, w.opts.ID, seq)
	wal, err := createWAL(b.walPath)
	if err != nil {
		w.walErr = fmt.Errorf("ingest: write-ahead log: %w", err)
		return w.walErr
	}
	w.wal = wal
	return nil
}

// Write buffers one row (one value per schema column: int or int64, float64,
// string) and returns at once. Without a log the row is lost if the process
// crashes before the next flush. With a log it can be lost only if the
// crash comes before the next log sync (Options.WALSync).
func (w *Writer) Write(row ...any) error {
	return w.add(row, nil, nil)
}

// WriteDurable buffers one row and waits until it is on disk in the
// write-ahead log, which takes at most about Options.WALSync. The row then
// survives a crash, though it becomes queryable only after the next flush.
// Without a log it behaves like WriteSync.
func (w *Writer) WriteDurable(ctx context.Context, row ...any) error {
	ch := make(chan error, 1)
	var err error
	if w.opts.WALDir == "" {
		err = w.add(row, ch, nil)
	} else {
		err = w.add(row, nil, ch)
	}
	return wait(ctx, ch, err)
}

// WriteSync buffers one row and waits until it has been committed to the
// store and is queryable.
func (w *Writer) WriteSync(ctx context.Context, row ...any) error {
	ch := make(chan error, 1)
	return wait(ctx, ch, w.add(row, ch, nil))
}

func wait(ctx context.Context, ch chan error, err error) error {
	if err != nil {
		return err
	}
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *Writer) add(row []any, committed, synced chan error) error {
	if len(row) != len(w.schema) {
		return fmt.Errorf("ingest: got %d values, table has %d columns", len(row), len(w.schema))
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.walErr != nil {
		return w.walErr
	}
	if w.buffered >= 4*w.opts.MaxRows {
		return ErrFull
	}
	// Validate the whole row before touching the buffer, so a bad value
	// cannot leave columns with different lengths.
	for i, f := range w.schema {
		ok := false
		switch row[i].(type) {
		case int, int64:
			ok = f.Type == segment.Int64 || f.Type == segment.Float64
		case float64:
			ok = f.Type == segment.Float64
		case string:
			ok = f.Type == segment.String
		}
		if !ok {
			return fmt.Errorf("ingest: column %q is %s, got %T", f.Name, f.Type, row[i])
		}
	}
	rec := w.walBuf[:0]
	for i := range w.schema {
		c := &w.cur.cols[i]
		switch c.Type {
		case segment.Int64:
			v, ok := row[i].(int64)
			if !ok {
				v = int64(row[i].(int))
			}
			c.Ints = append(c.Ints, v)
			rec = appendInt(rec, v)
		case segment.Float64:
			var v float64
			switch x := row[i].(type) {
			case float64:
				v = x
			case int:
				v = float64(x)
			case int64:
				v = float64(x)
			}
			c.Floats = append(c.Floats, v)
			rec = appendFloat(rec, v)
		default:
			v := row[i].(string)
			c.Strs = append(c.Strs, v)
			rec = appendString(rec, v)
		}
	}
	w.walBuf = rec
	if w.wal != nil {
		w.wal.append(rec)
	}
	w.cur.rows++
	w.buffered++
	if committed != nil {
		w.cur.waiters = append(w.cur.waiters, committed)
	}
	if synced != nil {
		w.syncWaiters = append(w.syncWaiters, synced)
	}
	if w.cur.rows >= w.opts.MaxRows {
		select {
		case w.kick <- struct{}{}:
		default:
		}
	}
	return nil
}

func (w *Writer) report(err error) {
	if err != nil && w.opts.OnError != nil {
		w.opts.OnError(err)
	}
}

func (w *Writer) flushLoop() {
	defer w.wg.Done()
	t := time.NewTicker(w.opts.Window)
	defer t.Stop()
	for {
		select {
		case <-w.stop:
			return
		case <-t.C:
		case <-w.kick:
		}
		w.report(w.Flush(context.Background()))
	}
}

func (w *Writer) syncLoop() {
	defer w.wg.Done()
	t := time.NewTicker(w.opts.WALSync)
	defer t.Stop()
	for {
		select {
		case <-w.stop:
			return
		case <-t.C:
		}
		w.mu.Lock()
		err := w.syncLocked()
		w.mu.Unlock()
		w.report(err)
	}
}

// syncLocked forces the current log to disk and releases WriteDurable
// callers. The lock is held across the fsync, which keeps the ordering
// between writers, syncs and batch rotation simple.
func (w *Writer) syncLocked() error {
	if w.wal == nil {
		return nil
	}
	err := w.wal.sync()
	if err != nil {
		err = fmt.Errorf("ingest: write-ahead log: %w", err)
		w.walErr = err
	}
	for _, ch := range w.syncWaiters {
		ch <- err
	}
	w.syncWaiters = nil
	return err
}

// Flush commits the buffered rows now. Batches are committed strictly in
// order; a batch that fails stays queued, unchanged, for the next flush.
func (w *Writer) Flush(ctx context.Context) error {
	w.flushMu.Lock()
	defer w.flushMu.Unlock()

	w.mu.Lock()
	var sealErr error
	if w.cur.rows > 0 {
		// Seal the current batch: its log must be complete on disk before
		// anything else, then new writes go to the next batch and log.
		sealErr = w.syncLocked()
		if w.wal != nil {
			w.wal.f.Close()
		}
		w.pending = append(w.pending, w.cur)
		if err := w.startBatch(w.cur.seq + 1); sealErr == nil {
			sealErr = err
		}
	}
	todo := append([]*batch(nil), w.pending...)
	w.mu.Unlock()

	for _, b := range todo {
		err := catalog.AppendBatch(ctx, w.st, w.table, b.cols, catalog.AppendOptions{
			SegRows: w.opts.SegRows, Writer: w.opts.ID, Seq: b.seq,
		})
		if err != nil {
			return err
		}
		w.mu.Lock()
		w.pending = w.pending[1:]
		w.buffered -= b.rows
		w.mu.Unlock()
		for _, ch := range b.waiters {
			ch <- nil
		}
		if b.walPath != "" {
			os.Remove(b.walPath)
		}
		if w.opts.OnCommit != nil {
			w.opts.OnCommit()
		}
	}
	return sealErr
}

// Close stops the background work and commits what is left. If the final
// flush fails, the rows remain in the log (when enabled) for the next start.
func (w *Writer) Close(ctx context.Context) error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return ErrClosed
	}
	w.closed = true
	w.mu.Unlock()
	close(w.stop)
	w.wg.Wait()
	err := w.Flush(ctx)

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.wal != nil {
		w.wal.close()
		if w.cur.rows == 0 {
			os.Remove(w.wal.path)
		}
		w.wal = nil
	}
	return err
}
