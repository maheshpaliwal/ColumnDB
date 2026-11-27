package engine

import (
	"cmp"
	"context"
	"encoding/binary"
	"math"
	"slices"

	"coldb/catalog"
	"coldb/segment"
)

// rollupPlan is a query rewritten to run on one of the table's rollups.
type rollupPlan struct {
	name  string
	need  []string // columns of the rollup segment
	preds []pred   // filters on dimensions
	// mustHold are the query's filters on non-dimension columns (indexes
	// into plan.preds). The rollup can stand in for a segment only when the
	// segment's min/max prove each of them true for every row. This is what
	// lets a time-range query use rollups for the segments fully inside the
	// range and raw rows only for the segments at its edges.
	mustHold []int
	group    []int
	count    int
	aggs     []rollupAgg
}

type rollupAgg struct {
	sum, min, max int // -1 for a plain count
}

func (p *plan) planRollups(m *catalog.Manifest, q Query) {
	for _, r := range m.Rollups {
		rp := &rollupPlan{name: r.Name}
		col := func(name string) int {
			if i := slices.Index(rp.need, name); i >= 0 {
				return i
			}
			rp.need = append(rp.need, name)
			return len(rp.need) - 1
		}
		ok := true
		for _, g := range q.GroupBy {
			if !slices.Contains(r.Dims, g) {
				ok = false
				break
			}
			rp.group = append(rp.group, col(g))
		}
		for k, w := range q.Where {
			if slices.Contains(r.Dims, w.Col) {
				pr := p.preds[k]
				pr.idx = col(w.Col)
				rp.preds = append(rp.preds, pr)
			} else {
				rp.mustHold = append(rp.mustHold, k)
			}
		}
		rp.count = col(catalog.RollupCount)
		for _, a := range q.Aggs {
			switch {
			case a.Func == Count:
				rp.aggs = append(rp.aggs, rollupAgg{-1, -1, -1}) // no nulls: count(col) = count(*)
			case slices.Contains(r.Measures, a.Col):
				rp.aggs = append(rp.aggs, rollupAgg{col(catalog.RollupSum(a.Col)), col(catalog.RollupMin(a.Col)), col(catalog.RollupMax(a.Col))})
			default:
				ok = false
			}
		}
		if ok {
			p.rollups = append(p.rollups, rp)
		}
	}
}

// rollupFor returns a rollup that gives exactly the same answer as scanning
// segment s, or nil.
func (p *plan) rollupFor(s *segment.Meta) (*rollupPlan, *segment.Meta) {
next:
	for _, rp := range p.rollups {
		i := slices.IndexFunc(s.Rollups, func(r segment.Meta) bool { return r.Name == rp.name })
		if i < 0 {
			continue
		}
		for _, k := range rp.mustHold {
			pr := p.preds[k]
			cm, ok := s.Column(p.need[pr.idx])
			if !ok || !cm.HasStats || !pr.alwaysTrue(cm) {
				continue next
			}
		}
		return rp, &s.Rollups[i]
	}
	return nil, nil
}

// alwaysTrue reports whether every row of a column with these stats
// satisfies the predicate.
func (p pred) alwaysTrue(cm segment.ColumnMeta) bool {
	switch p.typ {
	case segment.Int64:
		return rangeAll(p.op, cm.MinI, cm.MaxI, p.i)
	case segment.Float64:
		return rangeAll(p.op, cm.MinF, cm.MaxF, p.f)
	default:
		return rangeAll(p.op, cm.MinS, cm.MaxS, p.s)
	}
}

func rangeAll[T cmp.Ordered](op Op, lo, hi, v T) bool {
	switch op {
	case Eq:
		return lo == v && hi == v
	case Ne:
		return v < lo || v > hi
	case Lt:
		return hi < v
	case Le:
		return hi <= v
	case Gt:
		return lo > v
	default:
		return lo >= v
	}
}

func (e *Engine) scanRollup(ctx context.Context, rm *segment.Meta, rp *rollupPlan, p *plan) (*part, error) {
	cols, err := e.fetch(ctx, rm, rp.need)
	if err != nil {
		return nil, err
	}
	sel := make([]int32, rm.Rows)
	for i := range sel {
		sel[i] = int32(i)
	}
	for _, pr := range rp.preds {
		sel = pr.apply(&cols[pr.idx], sel, false)
	}
	pt := &part{scanned: int64(rm.Rows), rollup: true, groups: map[string]*group{}}

	var cur *group
	if len(rp.group) == 0 {
		cur = &group{st: make([]aggState, len(rp.aggs))}
		pt.groups[""] = cur
	}
	counts := cols[rp.count].Ints
	var buf []byte
	for _, r32 := range sel {
		r := int(r32)
		if len(rp.group) > 0 {
			buf = buf[:0]
			for _, gi := range rp.group {
				buf = appendKey(buf, &cols[gi], r)
			}
			g, ok := pt.groups[string(buf)]
			if !ok {
				g = &group{key: make([]any, len(rp.group)), st: make([]aggState, len(rp.aggs))}
				for k, gi := range rp.group {
					g.key[k] = value(&cols[gi], r)
				}
				pt.groups[string(buf)] = g
			}
			cur = g
		}
		n := counts[r]
		pt.matched += n
		for k, a := range rp.aggs {
			st := &cur.st[k]
			st.n += n
			if a.sum < 0 {
				continue
			}
			if p.aggs[k].typ == segment.Int64 {
				lo, hi := cols[a.min].Ints[r], cols[a.max].Ints[r]
				st.si += cols[a.sum].Ints[r]
				if !st.seen || lo < st.mi {
					st.mi = lo
				}
				if !st.seen || hi > st.xi {
					st.xi = hi
				}
			} else {
				lo, hi := cols[a.min].Floats[r], cols[a.max].Floats[r]
				st.sf += cols[a.sum].Floats[r]
				if !st.seen || lo < st.mf {
					st.mf = lo
				}
				if !st.seen || hi > st.xf {
					st.xf = hi
				}
			}
			st.seen = true
		}
	}
	return pt, nil
}

// appendKey encodes one group-by value. Every aggregation path must encode
// keys the same way, so partial results from different paths merge.
func appendKey(buf []byte, c *segment.Column, r int) []byte {
	switch c.Type {
	case segment.Int64:
		return binary.LittleEndian.AppendUint64(buf, uint64(c.Ints[r]))
	case segment.Float64:
		return binary.LittleEndian.AppendUint64(buf, math.Float64bits(c.Floats[r]))
	default:
		s := c.Str(r)
		return append(binary.AppendUvarint(buf, uint64(len(s))), s...)
	}
}
