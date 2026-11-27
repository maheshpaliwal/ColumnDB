package catalog

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"coldb/objstore"
	"coldb/segment"
)

// Rollup is a pre-aggregation kept beside every segment: one row per
// distinct combination of Dims, holding the row count and the sum, min and
// max of each measure. A query that groups and filters only on Dims and
// aggregates only Measures reads these few rows instead of the raw ones.
type Rollup struct {
	Name     string   `json:"name"`
	Dims     []string `json:"dims"`
	Measures []string `json:"measures"`
}

// Column names inside a rollup segment.
const RollupCount = "_count"

func RollupSum(measure string) string { return measure + "._sum" }
func RollupMin(measure string) string { return measure + "._min" }
func RollupMax(measure string) string { return measure + "._max" }

func validateRollups(schema segment.Schema, rollups []Rollup) error {
	names := map[string]bool{}
	for _, f := range schema {
		if f.Name == RollupCount || strings.Contains(f.Name, "._") {
			return fmt.Errorf("catalog: column name %q is reserved for rollups", f.Name)
		}
	}
	for _, r := range rollups {
		if r.Name == "" || names[r.Name] || len(r.Dims) == 0 {
			return fmt.Errorf("catalog: rollup %q needs a unique name and at least one dimension", r.Name)
		}
		names[r.Name] = true
		for _, d := range r.Dims {
			if i := schema.Index(d); i < 0 || schema[i].Type == segment.Float64 {
				return fmt.Errorf("catalog: rollup %q: dimension %q must be an int or string column", r.Name, d)
			}
		}
		for _, m := range r.Measures {
			if i := schema.Index(m); i < 0 || schema[i].Type == segment.String {
				return fmt.Errorf("catalog: rollup %q: measure %q must be a numeric column", r.Name, m)
			}
		}
	}
	return nil
}

// buildRollup aggregates one segment's rows. It reports false when the
// rollup would not be much smaller than the data, in which case none is
// stored and queries read the raw segment.
func buildRollup(schema segment.Schema, cols []segment.Column, r Rollup) (segment.Schema, []segment.Column, bool) {
	rows := cols[0].Len()
	var outSchema segment.Schema
	var out []segment.Column
	dims := make([]*segment.Column, len(r.Dims))
	for i, d := range r.Dims {
		si := schema.Index(d)
		dims[i] = &cols[si]
		outSchema = append(outSchema, schema[si])
		out = append(out, segment.Column{Type: schema[si].Type})
	}
	outSchema = append(outSchema, segment.Field{Name: RollupCount, Type: segment.Int64})
	out = append(out, segment.Column{Type: segment.Int64})
	count := len(out) - 1
	meas := make([]*segment.Column, len(r.Measures))
	first := len(out) // measure k occupies out[first+3k .. first+3k+2]: sum, min, max
	for i, m := range r.Measures {
		si := schema.Index(m)
		meas[i] = &cols[si]
		for _, name := range []string{RollupSum(m), RollupMin(m), RollupMax(m)} {
			outSchema = append(outSchema, segment.Field{Name: name, Type: schema[si].Type})
			out = append(out, segment.Column{Type: schema[si].Type})
		}
	}

	groups := map[string]int{}
	var buf []byte
	for row := range rows {
		buf = buf[:0]
		for _, d := range dims {
			if d.Type == segment.Int64 {
				buf = binary.LittleEndian.AppendUint64(buf, uint64(d.Ints[row]))
			} else {
				buf = binary.AppendUvarint(buf, uint64(len(d.Strs[row])))
				buf = append(buf, d.Strs[row]...)
			}
		}
		g, ok := groups[string(buf)]
		if !ok {
			if len(groups) >= rows/2 {
				return nil, nil, false
			}
			g = len(groups)
			groups[string(buf)] = g
			for i, d := range dims {
				if d.Type == segment.Int64 {
					out[i].Ints = append(out[i].Ints, d.Ints[row])
				} else {
					out[i].Strs = append(out[i].Strs, d.Strs[row])
				}
			}
			out[count].Ints = append(out[count].Ints, 0)
			for k, m := range meas {
				sum, lo, hi := &out[first+3*k], &out[first+3*k+1], &out[first+3*k+2]
				if m.Type == segment.Int64 {
					sum.Ints, lo.Ints, hi.Ints = append(sum.Ints, 0), append(lo.Ints, math.MaxInt64), append(hi.Ints, math.MinInt64)
				} else {
					sum.Floats, lo.Floats, hi.Floats = append(sum.Floats, 0), append(lo.Floats, math.Inf(1)), append(hi.Floats, math.Inf(-1))
				}
			}
		}
		out[count].Ints[g]++
		for k, m := range meas {
			sum, lo, hi := &out[first+3*k], &out[first+3*k+1], &out[first+3*k+2]
			if m.Type == segment.Int64 {
				v := m.Ints[row]
				sum.Ints[g] += v
				lo.Ints[g], hi.Ints[g] = min(lo.Ints[g], v), max(hi.Ints[g], v)
			} else {
				v := m.Floats[row]
				sum.Floats[g] += v
				lo.Floats[g], hi.Floats[g] = min(lo.Floats[g], v), max(hi.Floats[g], v)
			}
		}
	}
	return outSchema, out, true
}

// AddRollup defines a new rollup on an existing table. New segments get it
// at once; existing ones are filled in by later compaction passes, and
// until then queries read those segments raw.
func AddRollup(ctx context.Context, st objstore.Store, table string, r Rollup) error {
	return update(ctx, st, table, func(cur *Manifest) error {
		rollups := append(slices.Clone(cur.Rollups), r)
		if err := validateRollups(cur.Schema, rollups); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalid, err)
		}
		cur.Rollups = rollups
		return nil
	})
}

// writeRollup aggregates cols into one rollup and stores it. It returns nil
// when the rollup would not be smaller than the data and so is not stored.
func writeRollup(ctx context.Context, st objstore.Store, m *Manifest, cols []segment.Column, r Rollup, part int) (*segment.Meta, error) {
	rs, rc, ok := buildRollup(m.Schema, cols, r)
	if !ok {
		return nil, nil
	}
	data, meta, err := segment.Build(rs, rc)
	if err != nil {
		return nil, err
	}
	meta.Name = r.Name
	// Its own timestamped name, so the orphan sweep judges it by when it
	// was written, not by the age of the segment it summarises.
	meta.Key = fmt.Sprintf("%sp%04d-%x-%s.rollup.%s", segmentPrefix(m.Table), part, time.Now().Unix(), randomID(), r.Name)
	if _, err := st.Put(ctx, meta.Key, data); err != nil {
		return nil, err
	}
	return &meta, nil
}

// missingRollups lists the table rollups a segment has neither stored nor
// skipped.
func missingRollups(m *Manifest, s *segment.Meta) []Rollup {
	var missing []Rollup
	for _, r := range m.Rollups {
		stored := slices.ContainsFunc(s.Rollups, func(have segment.Meta) bool { return have.Name == r.Name })
		if !stored && !slices.Contains(s.RollupSkipped, r.Name) {
			missing = append(missing, r)
		}
	}
	return missing
}

// backfillRollups builds missing rollups for up to limit existing segments.
func backfillRollups(ctx context.Context, st objstore.Store, table string, limit int) (int, error) {
	m, _, err := Load(ctx, st, table)
	if err != nil {
		return 0, err
	}
	done := 0
	for i := range m.Segments {
		s := &m.Segments[i]
		missing := missingRollups(m, s)
		if len(missing) == 0 {
			continue
		}
		if done >= limit {
			break
		}
		data, _, err := st.Get(ctx, s.Key)
		if err != nil {
			return done, fmt.Errorf("catalog: backfill %s: %w", s.Key, err)
		}
		cols, err := segment.ReadAll(data, *s)
		if err != nil {
			return done, err
		}
		var added []segment.Meta
		var skipped []string
		for _, r := range missing {
			rmeta, err := writeRollup(ctx, st, m, cols, r, s.Partition)
			if err != nil {
				return done, err
			}
			if rmeta == nil {
				skipped = append(skipped, r.Name)
				continue
			}
			added = append(added, *rmeta)
		}
		found := false
		err = update(ctx, st, table, func(cur *Manifest) error {
			j := slices.IndexFunc(cur.Segments, func(c segment.Meta) bool { return c.Key == s.Key })
			if j < 0 {
				return errNoChange // compacted away in the meantime
			}
			found = true
			cur.Segments[j].Rollups = append(cur.Segments[j].Rollups, added...)
			cur.Segments[j].RollupSkipped = append(cur.Segments[j].RollupSkipped, skipped...)
			return nil
		})
		if err != nil || !found {
			for _, a := range added {
				err = errors.Join(err, st.Delete(ctx, a.Key))
			}
			if err != nil {
				return done, err
			}
			continue
		}
		done++
	}
	return done, nil
}

// writeSegment builds and stores one segment together with its rollups.
func writeSegment(ctx context.Context, st objstore.Store, m *Manifest, cols []segment.Column, part int) (segment.Meta, error) {
	data, meta, err := segment.Build(m.Schema, cols)
	if err != nil {
		return meta, err
	}
	meta.Partition = part
	meta.Sorted = m.SortKey != ""
	meta.Key = segmentKey(m.Table, part, time.Now())
	// Rollups go first: once the segment file exists, everything it needs
	// is already there.
	for _, r := range m.Rollups {
		rmeta, err := writeRollup(ctx, st, m, cols, r, part)
		if err != nil {
			return meta, err
		}
		if rmeta == nil {
			meta.RollupSkipped = append(meta.RollupSkipped, r.Name)
			continue
		}
		meta.Rollups = append(meta.Rollups, *rmeta)
	}
	_, err = st.Put(ctx, meta.Key, data)
	return meta, err
}

func segmentPrefix(table string) string { return "tables/" + table + "/seg/" }

// segmentKey names a new segment file. The creation time is part of the
// name because the store interface has no modification times, and the
// orphan sweep needs to know how old an unreferenced file is.
func segmentKey(table string, part int, created time.Time) string {
	return fmt.Sprintf("%sp%04d-%x-%s.seg", segmentPrefix(table), part, created.Unix(), randomID())
}

// keyCreated reads the creation time back out of a segment or rollup key.
// It reports false for a key that does not carry one.
func keyCreated(table, key string) (time.Time, bool) {
	fields := strings.SplitN(strings.TrimPrefix(key, segmentPrefix(table)), "-", 3)
	if len(fields) != 3 || !strings.HasPrefix(fields[0], "p") {
		return time.Time{}, false
	}
	sec, err := strconv.ParseInt(fields[1], 16, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(sec, 0), true
}

// segmentKeys lists a segment's file and its rollup files.
func segmentKeys(s segment.Meta) []string {
	keys := []string{s.Key}
	for _, r := range s.Rollups {
		keys = append(keys, r.Key)
	}
	return keys
}
