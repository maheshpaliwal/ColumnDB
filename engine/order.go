package engine

import (
	"cmp"
	"context"
	"slices"

	"golang.org/x/sync/errgroup"

	"coldb/segment"
)

// Order is one ORDER BY key of a row query.
type Order struct {
	Col  string
	Desc bool
}

type planOrder struct {
	idx  int
	desc bool
}

// orderedRow is a result row together with the values it is sorted by,
// which need not be among the selected columns.
type orderedRow struct {
	key, row []any
}

func (p *plan) compareKeys(a, b []any) int {
	for i, o := range p.order {
		c := compareAny(a[i], b[i])
		if o.desc {
			c = -c
		}
		if c != 0 {
			return c
		}
	}
	return 0
}

// best returns the best value of the leading order column that a segment
// can hold: its minimum for ascending order, its maximum for descending.
func (p *plan) best(s *segment.Meta) (any, bool) {
	lead := p.order[0]
	cm, ok := s.Column(p.need[lead.idx])
	if !ok || !cm.HasStats {
		return nil, false
	}
	switch cm.Type {
	case segment.Int64:
		if lead.desc {
			return cm.MaxI, true
		}
		return cm.MinI, true
	case segment.Float64:
		if lead.desc {
			return cm.MaxF, true
		}
		return cm.MinF, true
	}
	if lead.desc {
		return cm.MaxS, true
	}
	return cm.MinS, true
}

// runOrdered answers a row query with ORDER BY. Segments are visited
// best-first by the leading order column, in batches that start at one
// segment and double. With a LIMIT it stops as soon as no remaining segment
// can hold a row better than the worst one kept, so "the latest N rows" of
// a time-sorted table reads only the newest segment or two.
func (e *Engine) runOrdered(ctx context.Context, p *plan, segs []segment.Meta, res *Result) error {
	type candidate struct {
		seg  *segment.Meta
		best any
	}
	lead := p.order[0]
	cands := make([]candidate, len(segs))
	bounded := true
	for i := range segs {
		best, ok := p.best(&segs[i])
		bounded = bounded && ok
		cands[i] = candidate{seg: &segs[i], best: best}
	}
	if bounded {
		slices.SortStableFunc(cands, func(a, b candidate) int {
			c := compareAny(a.best, b.best)
			if lead.desc {
				return -c
			}
			return c
		})
	}
	par := e.Parallel
	if par <= 0 {
		par = defaultParallel
	}

	var top []orderedRow
	scanned := 0
	for batch := 1; scanned < len(cands); batch = min(batch*2, par) {
		if bounded && p.limit > 0 && len(top) >= p.limit {
			c := compareAny(cands[scanned].best, top[p.limit-1].key[0])
			if lead.desc {
				c = -c
			}
			if c > 0 {
				break // strictly worse than the worst row kept, and so is every later segment
			}
		}
		end := min(scanned+batch, len(cands))
		parts := make([]*part, end-scanned)
		scans, scanCtx := errgroup.WithContext(ctx)
		for i := scanned; i < end; i++ {
			scans.Go(func() error {
				pt, err := e.scanOrdered(scanCtx, cands[i].seg, p)
				parts[i-scanned] = pt
				return err
			})
		}
		if err := scans.Wait(); err != nil {
			return err
		}
		for _, pt := range parts {
			top = append(top, pt.ordered...)
			res.Stats.RowsScanned += pt.scanned
			res.Stats.RowsMatched += pt.matched
		}
		slices.SortStableFunc(top, func(a, b orderedRow) int { return p.compareKeys(a.key, b.key) })
		if p.limit > 0 && len(top) > p.limit {
			top = top[:p.limit]
		}
		scanned = end
	}
	res.Stats.SegmentsScanned = scanned
	for _, i := range p.out {
		res.Columns = append(res.Columns, p.need[i])
	}
	res.Rows = make([][]any, len(top))
	for i, r := range top {
		res.Rows[i] = r.row
	}
	return nil
}

// scanOrdered returns one segment's candidate rows: all matching rows, or
// with a LIMIT only its own best ones.
func (e *Engine) scanOrdered(ctx context.Context, s *segment.Meta, p *plan) (*part, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sl, err := e.selectRows(ctx, s, p)
	if err != nil {
		return nil, err
	}
	rows := sl.rows
	pt := &part{scanned: sl.scanned, matched: int64(len(rows))}
	switch {
	case p.limit == 0:
		if n := p.collected.Add(int64(len(rows))); e.MaxRows > 0 && n > int64(e.MaxRows) {
			return nil, tooManyRows(e.MaxRows)
		}
	case len(rows) > p.limit:
		rows = p.localTop(sl.cols, rows, s.Sorted)
	}
	pt.ordered = make([]orderedRow, len(rows))
	for k, r := range rows {
		key := make([]any, len(p.order))
		for i, o := range p.order {
			key[i] = value(&sl.cols[o.idx], int(r))
		}
		row := make([]any, len(p.out))
		for j, ci := range p.out {
			row[j] = value(&sl.cols[ci], int(r))
		}
		pt.ordered[k] = orderedRow{key: key, row: row}
	}
	return pt, nil
}

// localTop cuts a segment's matching rows down to the limit best ones.
func (p *plan) localTop(cols []segment.Column, rows []int32, sorted bool) []int32 {
	if sorted && len(p.order) == 1 && p.order[0].idx == p.sortKeyIdx {
		// The rows are already in sort-key order: take one end.
		if p.order[0].desc {
			return rows[len(rows)-p.limit:]
		}
		return rows[:p.limit]
	}
	slices.SortStableFunc(rows, func(a, b int32) int {
		for _, o := range p.order {
			c := compareCol(&cols[o.idx], int(a), int(b))
			if o.desc {
				c = -c
			}
			if c != 0 {
				return c
			}
		}
		return 0
	})
	return rows[:p.limit]
}

func compareCol(c *segment.Column, a, b int) int {
	switch c.Type {
	case segment.Int64:
		return cmp.Compare(c.Ints[a], c.Ints[b])
	case segment.Float64:
		return cmp.Compare(c.Floats[a], c.Floats[b])
	}
	return cmp.Compare(c.Str(a), c.Str(b))
}
