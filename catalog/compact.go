package catalog

import (
	"context"
	"errors"
	"fmt"
	"time"

	"coldb/objstore"
	"coldb/segment"
)

const defaultBackfill = 4

// CompactOptions control one compaction pass.
type CompactOptions struct {
	// TargetRows is the size compaction aims for. Segments below half of it
	// count as small. Default 1,000,000.
	TargetRows int
	// MinSegments is how many small segments a shard needs before they are
	// merged. Higher means fewer rewrites of the same rows. Default 8.
	MinSegments int
	// Grace is how long a replaced segment file is kept, so queries that
	// began on an older manifest can finish. Default one minute.
	Grace time.Duration
	// BackfillSegments bounds how many existing segments get their missing
	// rollups built in one pass. Default 4.
	BackfillSegments int
	// SweepOrphans also removes segment files that no manifest entry refers
	// to, such as the uploads of a write whose commit failed. It lists every
	// file of the table, so it is worth running only now and then.
	SweepOrphans bool
	// OrphanGrace is how old an unreferenced file must be before the sweep
	// removes it. It must be longer than any write or compaction can take
	// between uploading a file and committing it. Default one hour.
	OrphanGrace time.Duration
}

type CompactStats struct {
	Merged  int // small segments replaced
	Created int // segments written in their place
	Deleted int // replaced or expired files removed after the grace period
	Expired int // segments dropped by the table's retention
	Orphans int // unreferenced files removed by the sweep
	// Backfilled counts existing segments that were given the rollups they
	// were missing (or marked as not worth one).
	Backfilled int
}

// Compact merges each shard's small segments into large sorted ones. The
// 10-second write window produces one small segment per flush; without this
// the manifest grows and every query touches more files.
//
// It is safe to run while writers append. Only one compaction should run per
// table at a time; a second one fails cleanly rather than corrupting data.
func Compact(ctx context.Context, st objstore.Store, table string, opts CompactOptions) (CompactStats, error) {
	if opts.TargetRows <= 0 {
		opts.TargetRows = 1_000_000
	}
	if opts.MinSegments <= 0 {
		opts.MinSegments = 8
	}
	if opts.Grace <= 0 {
		opts.Grace = time.Minute
	}
	if opts.OrphanGrace <= 0 {
		opts.OrphanGrace = time.Hour
	}
	if opts.BackfillSegments <= 0 {
		opts.BackfillSegments = defaultBackfill
	}
	var stats CompactStats
	var err error
	stats.Expired, err = expire(ctx, st, table, time.Now())
	if err != nil {
		return stats, err
	}
	m, _, err := Load(ctx, st, table)
	if err != nil {
		return stats, err
	}

	// 1. Remove files whose grace period is over.
	cutoff := time.Now().Add(-opts.Grace).Unix()
	var expired []string
	for _, g := range m.Garbage {
		if g.At <= cutoff {
			expired = append(expired, g.Key)
		}
	}
	if len(expired) > 0 {
		for _, key := range expired {
			if err := st.Delete(ctx, key); err != nil {
				return stats, err
			}
		}
		gone := map[string]bool{}
		for _, key := range expired {
			gone[key] = true
		}
		err := update(ctx, st, table, func(cur *Manifest) error {
			kept := cur.Garbage[:0]
			for _, g := range cur.Garbage {
				if !gone[g.Key] {
					kept = append(kept, g)
				}
			}
			cur.Garbage = kept
			return nil
		})
		if err != nil {
			return stats, err
		}
		stats.Deleted = len(expired)
	}

	// 2. Merge small segments, shard by shard.
	small := map[int][]segment.Meta{}
	var parts []int
	for _, s := range m.Segments {
		if s.Rows < opts.TargetRows/2 {
			if len(small[s.Partition]) == 0 {
				parts = append(parts, s.Partition)
			}
			small[s.Partition] = append(small[s.Partition], s)
		}
	}
	for _, part := range parts {
		segs := small[part]
		if len(segs) < opts.MinSegments {
			continue
		}
		// Merge in runs of at most twice the target, to bound memory.
		for len(segs) > 1 {
			n, rows := 0, 0
			for n < len(segs) && (n < 2 || rows+segs[n].Rows <= 2*opts.TargetRows) {
				rows += segs[n].Rows
				n++
			}
			created, err := mergeSegments(ctx, st, m, segs[:n], opts.TargetRows)
			if err != nil {
				return stats, err
			}
			stats.Merged += n
			stats.Created += created
			segs = segs[n:]
		}
	}
	stats.Backfilled, err = backfillRollups(ctx, st, table, opts.BackfillSegments)
	if err != nil {
		return stats, err
	}
	if opts.SweepOrphans {
		stats.Orphans, err = sweepOrphans(ctx, st, table, time.Now().Add(-opts.OrphanGrace))
	}
	return stats, err
}

// sweepOrphans deletes segment files created before cutoff that the
// manifest does not mention. The file list is read before the manifest, so
// a file committed in between is seen as referenced.
func sweepOrphans(ctx context.Context, st objstore.Store, table string, cutoff time.Time) (int, error) {
	keys, err := st.List(ctx, segmentPrefix(table))
	if err != nil {
		return 0, err
	}
	m, _, err := Load(ctx, st, table)
	if err != nil {
		return 0, err
	}
	referenced := map[string]bool{}
	for _, s := range m.Segments {
		for _, key := range segmentKeys(s) {
			referenced[key] = true
		}
	}
	for _, g := range m.Garbage {
		referenced[g.Key] = true
	}
	removed := 0
	for _, key := range keys {
		created, ok := keyCreated(table, key)
		if referenced[key] || !ok || !created.Before(cutoff) {
			continue
		}
		if err := st.Delete(ctx, key); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

// errNoChange is returned by an update function that has nothing to write.
var errNoChange = errors.New("no change")

// expire applies the table's retention: segments whose newest row is older
// than the cutoff leave the manifest and are queued for deletion. A segment
// with any row still inside the retention period is kept whole.
func expire(ctx context.Context, st objstore.Store, table string, now time.Time) (int, error) {
	dropped := 0
	err := update(ctx, st, table, func(cur *Manifest) error {
		dropped = 0
		if cur.Retention == nil {
			return errNoChange
		}
		cutoff := cur.Retention.cutoff(now)
		var kept []segment.Meta
		for _, s := range cur.Segments {
			cm, ok := s.Column(cur.Retention.Column)
			if !ok || !cm.HasStats || cm.MaxI >= cutoff {
				kept = append(kept, s)
				continue
			}
			dropped++
			cur.Rows -= int64(s.Rows)
			for _, key := range segmentKeys(s) {
				cur.Garbage = append(cur.Garbage, Garbage{Key: key, At: now.Unix()})
			}
		}
		if dropped == 0 {
			return errNoChange
		}
		cur.Segments = kept
		return nil
	})
	return dropped, err
}

// update applies fn to the manifest with a compare-and-swap retry loop.
func update(ctx context.Context, st objstore.Store, table string, fn func(*Manifest) error) error {
	for range 20 {
		cur, etag, err := Load(ctx, st, table)
		if err != nil {
			return err
		}
		err = fn(cur)
		if errors.Is(err, errNoChange) {
			return nil
		}
		if err != nil {
			return err
		}
		cur.Version++
		data, err := marshal(cur)
		if err != nil {
			return err
		}
		if _, err = st.PutIfMatch(ctx, Key(table), data, etag); err == nil {
			return nil
		} else if !errors.Is(err, objstore.ErrPrecondition) {
			return err
		}
	}
	return fmt.Errorf("catalog: table %q: too many concurrent commits", table)
}

func mergeSegments(ctx context.Context, st objstore.Store, m *Manifest, in []segment.Meta, targetRows int) (int, error) {
	// Read and concatenate the inputs.
	all := make([]segment.Column, len(m.Schema))
	for i, f := range m.Schema {
		all[i].Type = f.Type
	}
	for _, s := range in {
		data, _, err := st.Get(ctx, s.Key)
		if err != nil {
			return 0, fmt.Errorf("catalog: compacting %s: %w", s.Key, err)
		}
		cols, err := segment.ReadAll(data, s)
		if err != nil {
			return 0, err
		}
		if len(cols) != len(all) {
			return 0, fmt.Errorf("catalog: segment %s does not match the table schema", s.Key)
		}
		for i := range all {
			all[i].Ints = append(all[i].Ints, cols[i].Ints...)
			all[i].Floats = append(all[i].Floats, cols[i].Floats...)
			all[i].Strs = append(all[i].Strs, cols[i].Strs...)
		}
	}
	if m.SortKey != "" {
		all = sortBy(all, m.Schema.Index(m.SortKey))
	}

	// Write the outputs.
	rows := all[0].Len()
	var out []segment.Meta
	for lo := 0; lo < rows; lo += targetRows {
		meta, err := writeSegment(ctx, st, m, slice(all, lo, min(lo+targetRows, rows)), in[0].Partition)
		if err != nil {
			return 0, err
		}
		out = append(out, meta)
	}

	// Swap them in. Row count does not change.
	replaced := map[string]bool{}
	for _, s := range in {
		replaced[s.Key] = true
	}
	now := time.Now().Unix()
	err := update(ctx, st, m.Table, func(cur *Manifest) error {
		var segs []segment.Meta
		found := 0
		for _, s := range cur.Segments {
			if !replaced[s.Key] {
				segs = append(segs, s)
				continue
			}
			if found == 0 {
				segs = append(segs, out...) // keep the outputs where the inputs were
			}
			found++
		}
		if found != len(in) {
			return fmt.Errorf("catalog: table %q changed under compaction (is another compaction running?)", cur.Table)
		}
		cur.Segments = segs
		for _, s := range in {
			for _, key := range segmentKeys(s) {
				cur.Garbage = append(cur.Garbage, Garbage{Key: key, At: now})
			}
		}
		return nil
	})
	if err != nil {
		// The new files were never referenced; remove them.
		for _, s := range out {
			for _, key := range segmentKeys(s) {
				err = errors.Join(err, st.Delete(ctx, key))
			}
		}
		return 0, err
	}
	return len(out), nil
}
