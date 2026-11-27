// Package catalog keeps each table's manifest: one JSON object in the store
// that lists the schema and every segment with its column offsets and
// min/max stats. Writers commit with a conditional PUT (compare-and-swap on
// the ETag), so there is no coordinator and no state outside the store.
package catalog

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"coldb/objstore"
	"coldb/segment"
)

type Manifest struct {
	Table   string         `json:"table"`
	Version int64          `json:"version"`
	Schema  segment.Schema `json:"schema"`
	SortKey string         `json:"sort_key,omitempty"`
	// PartitionKey and Partitions shard the table: a row goes to shard
	// Hash(key) % Partitions. Tables with the same key type and shard count
	// are co-partitioned, so they can be joined shard by shard.
	PartitionKey string         `json:"partition_key,omitempty"`
	Partitions   int            `json:"partitions,omitempty"`
	Rows         int64          `json:"rows"`
	Segments     []segment.Meta `json:"segments"`
	// Applied is the highest batch sequence committed by each writer.
	Applied   map[string]int64 `json:"applied,omitempty"`
	Rollups   []Rollup         `json:"rollups,omitempty"`
	Retention *Retention       `json:"retention,omitempty"`
	// Garbage lists segment files that compaction replaced. They are
	// deleted only after a grace period, so queries that started on an
	// older manifest can still finish.
	Garbage []Garbage `json:"garbage,omitempty"`
}

type Garbage struct {
	Key string `json:"key"`
	At  int64  `json:"at"` // unix seconds when it was replaced
}

// Options configure a table at creation.
type Options struct {
	// SortKey orders rows inside each appended batch (per shard), which is
	// what makes min/max pruning effective.
	SortKey      string
	PartitionKey string
	Partitions   int
	// Rollups are built for every segment written from now on.
	Rollups []Rollup
	// Retention, when set, drops old data during compaction.
	Retention *Retention
}

// Retention drops whole segments once every row in them is older than Keep.
// Age is read from Column, an int64 column holding a Unix time.
type Retention struct {
	Column string `json:"column"`
	// Unit of the column's values: "s" for seconds or "ms" for milliseconds.
	Unit        string `json:"unit"`
	KeepSeconds int64  `json:"keep_seconds"`
}

const (
	UnitSeconds = "s"
	UnitMillis  = "ms"
)

func (r *Retention) validate(schema segment.Schema) error {
	i := schema.Index(r.Column)
	if i < 0 || schema[i].Type != segment.Int64 {
		return fmt.Errorf("catalog: retention column %q must be an int64 column", r.Column)
	}
	if r.Unit != UnitSeconds && r.Unit != UnitMillis {
		return fmt.Errorf("catalog: retention unit %q must be %q or %q", r.Unit, UnitSeconds, UnitMillis)
	}
	if r.KeepSeconds <= 0 {
		return fmt.Errorf("catalog: retention keep_seconds must be positive")
	}
	return nil
}

// cutoff is the smallest column value still kept at time now.
func (r *Retention) cutoff(now time.Time) int64 {
	c := now.Unix() - r.KeepSeconds
	if r.Unit == UnitMillis {
		c *= 1000
	}
	return c
}

// maxUploads bounds concurrent segment uploads in one append.
const maxUploads = 8

var (
	// ErrExists is returned when creating a table that is already there.
	ErrExists = errors.New("already exists")
	// ErrInvalid wraps a rejected definition (as opposed to a storage error).
	ErrInvalid = errors.New("invalid definition")
)

func Key(table string) string { return "tables/" + table + "/manifest.json" }

// HashInt and HashString decide a row's shard. They are part of the storage
// format: changing them orphans existing shards.
func HashInt(v int64) uint64 {
	x := uint64(v) + 0x9e3779b97f4a7c15
	x = (x ^ x>>30) * 0xbf58476d1ce4e5b9
	x = (x ^ x>>27) * 0x94d049bb133111eb
	return x ^ x>>31
}

func HashString(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h = (h ^ uint64(s[i])) * 1099511628211
	}
	return h
}

// Create registers a new table.
func Create(ctx context.Context, st objstore.Store, table string, schema segment.Schema, opts Options) error {
	seen := map[string]bool{}
	for _, f := range schema {
		if f.Name == "" || seen[f.Name] {
			return fmt.Errorf("catalog: bad or duplicate column %q", f.Name)
		}
		seen[f.Name] = true
	}
	if len(schema) == 0 || opts.SortKey != "" && !seen[opts.SortKey] {
		return fmt.Errorf("catalog: invalid schema or sort key %q", opts.SortKey)
	}
	if opts.PartitionKey == "" {
		opts.Partitions = 0
	} else if pi := schema.Index(opts.PartitionKey); pi < 0 || schema[pi].Type == segment.Float64 || opts.Partitions < 1 {
		return fmt.Errorf("catalog: invalid partitioning on %q into %d", opts.PartitionKey, opts.Partitions)
	}
	if err := validateRollups(schema, opts.Rollups); err != nil {
		return err
	}
	if opts.Retention != nil {
		if err := opts.Retention.validate(schema); err != nil {
			return err
		}
	}
	data, err := json.Marshal(Manifest{
		Table: table, Schema: schema, SortKey: opts.SortKey,
		PartitionKey: opts.PartitionKey, Partitions: opts.Partitions, Rollups: opts.Rollups,
		Retention: opts.Retention,
	})
	if err != nil {
		return err
	}
	if _, err = st.PutIfMatch(ctx, Key(table), data, ""); errors.Is(err, objstore.ErrPrecondition) {
		return fmt.Errorf("catalog: table %q: %w", table, ErrExists)
	}
	return err
}

func Load(ctx context.Context, st objstore.Store, table string) (*Manifest, string, error) {
	data, etag, err := st.Get(ctx, Key(table))
	if err != nil {
		return nil, "", fmt.Errorf("catalog: table %q: %w", table, err)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, "", fmt.Errorf("catalog: table %q: %w", table, err)
	}
	return &m, etag, nil
}

// Append writes cols as new segments of at most segRows rows and commits
// them to the manifest atomically.
func Append(ctx context.Context, st objstore.Store, table string, cols []segment.Column, segRows int) error {
	return AppendBatch(ctx, st, table, cols, AppendOptions{SegRows: segRows})
}

// AppendOptions control one append.
type AppendOptions struct {
	// SegRows is the largest segment to write; zero means one segment per
	// shard.
	SegRows int
	// Writer and Seq make the append idempotent. The manifest remembers the
	// highest Seq committed by each Writer, and an append whose Seq is not
	// above it is skipped. A writer that retries a batch (after a lost
	// response, or after a crash and log replay) therefore cannot write it
	// twice. Seq must increase with every new batch from that writer.
	Writer string
	Seq    int64
}

// AppendBatch is Append with options.
func AppendBatch(ctx context.Context, st objstore.Store, table string, cols []segment.Column, opts AppendOptions) error {
	segRows := opts.SegRows
	m, _, err := Load(ctx, st, table)
	if err != nil {
		return err
	}
	if opts.Writer != "" && m.Applied[opts.Writer] >= opts.Seq {
		return nil
	}
	if len(cols) != len(m.Schema) {
		return fmt.Errorf("catalog: got %d columns, table has %d", len(cols), len(m.Schema))
	}
	rows := cols[0].Len()
	for i, f := range m.Schema {
		if cols[i].Type != f.Type || cols[i].Len() != rows {
			return fmt.Errorf("catalog: column %q does not match the schema or row count", f.Name)
		}
	}
	if rows == 0 {
		return nil
	}
	if segRows <= 0 {
		segRows = rows
	}

	// Split into shards, sort each shard, then cut it into segments.
	type job struct {
		part int
		cols []segment.Column
	}
	var jobs []job
	for part, pc := range shard(m, cols) {
		n := pc[0].Len()
		if n == 0 {
			continue
		}
		if m.SortKey != "" {
			pc = sortBy(pc, m.Schema.Index(m.SortKey))
		}
		for lo := 0; lo < n; lo += segRows {
			jobs = append(jobs, job{part, slice(pc, lo, min(lo+segRows, n))})
		}
	}

	metas := make([]segment.Meta, len(jobs))
	uploads, uploadCtx := errgroup.WithContext(ctx)
	uploads.SetLimit(maxUploads)
	for i, j := range jobs {
		uploads.Go(func() error {
			meta, err := writeSegment(uploadCtx, st, m, j.cols, j.part)
			metas[i] = meta
			return err
		})
	}
	if err := uploads.Wait(); err != nil {
		return err
	}

	// Commit. On a lost race, reload and retry; the segments are already
	// uploaded and stay invisible until the manifest names them.
	for range 20 {
		cur, etag, err := Load(ctx, st, table)
		if err != nil {
			return err
		}
		if opts.Writer != "" {
			if cur.Applied[opts.Writer] >= opts.Seq {
				return nil // a previous attempt did commit
			}
			if cur.Applied == nil {
				cur.Applied = map[string]int64{}
			}
			cur.Applied[opts.Writer] = opts.Seq
		}
		cur.Segments = append(cur.Segments, metas...)
		cur.Rows += int64(rows)
		cur.Version++
		data, err := json.Marshal(cur)
		if err != nil {
			return err
		}
		_, err = st.PutIfMatch(ctx, Key(table), data, etag)
		if err == nil {
			return nil
		}
		if !errors.Is(err, objstore.ErrPrecondition) {
			return err
		}
	}
	return fmt.Errorf("catalog: table %q: too many concurrent commits", table)
}

func randomID() string {
	return strings.ToLower(rand.Text())
}

func slice(cols []segment.Column, lo, hi int) []segment.Column {
	out := make([]segment.Column, len(cols))
	for i, c := range cols {
		out[i].Type = c.Type
		switch c.Type {
		case segment.Int64:
			out[i].Ints = c.Ints[lo:hi]
		case segment.Float64:
			out[i].Floats = c.Floats[lo:hi]
		default:
			out[i].Strs = c.Strs[lo:hi]
		}
	}
	return out
}

func sortBy(cols []segment.Column, key int) []segment.Column {
	k := &cols[key]
	perm := make([]int, k.Len())
	for i := range perm {
		perm[i] = i
	}
	var less func(a, b int) bool
	switch k.Type {
	case segment.Int64:
		less = func(a, b int) bool { return k.Ints[perm[a]] < k.Ints[perm[b]] }
	case segment.Float64:
		less = func(a, b int) bool { return k.Floats[perm[a]] < k.Floats[perm[b]] }
	default:
		less = func(a, b int) bool { return k.Strs[perm[a]] < k.Strs[perm[b]] }
	}
	if sort.SliceIsSorted(perm, less) {
		return cols
	}
	sort.SliceStable(perm, less)
	out := make([]segment.Column, len(cols))
	for i, c := range cols {
		out[i] = segment.Column{
			Type:   c.Type,
			Ints:   permute(c.Ints, perm),
			Floats: permute(c.Floats, perm),
			Strs:   permute(c.Strs, perm),
		}
	}
	return out
}

// shard splits cols into one column set per partition (a single set when the
// table is not partitioned).
func shard(m *Manifest, cols []segment.Column) [][]segment.Column {
	if m.Partitions <= 1 {
		return [][]segment.Column{cols}
	}
	key := &cols[m.Schema.Index(m.PartitionKey)]
	n := uint64(m.Partitions)
	idx := make([][]int, m.Partitions)
	for r := range key.Len() {
		var h uint64
		if key.Type == segment.Int64 {
			h = HashInt(key.Ints[r])
		} else {
			h = HashString(key.Strs[r])
		}
		idx[h%n] = append(idx[h%n], r)
	}
	out := make([][]segment.Column, m.Partitions)
	for p, rows := range idx {
		out[p] = make([]segment.Column, len(cols))
		for i, c := range cols {
			out[p][i] = segment.Column{
				Type:   c.Type,
				Ints:   permute(c.Ints, rows),
				Floats: permute(c.Floats, rows),
				Strs:   permute(c.Strs, rows),
			}
		}
	}
	return out
}

// permute returns v[perm[0]], v[perm[1]], ...
func permute[T any](v []T, perm []int) []T {
	if v == nil {
		return nil
	}
	out := make([]T, len(perm))
	for i, p := range perm {
		out[i] = v[p]
	}
	return out
}

func marshal(m *Manifest) ([]byte, error) { return json.Marshal(m) }
