package engine

import (
	"cmp"
	"encoding/binary"
	"math"
	"slices"

	"coldb/segment"
)

// aggState accumulates everything any aggregate function needs, so partial
// results from different segments merge the same way for every function.
type aggState struct {
	n      int64
	si     int64
	sf     float64
	mi, xi int64
	mf, xf float64
	ms, xs string
	seen   bool
}

func (st *aggState) add(a planAgg, cols []segment.Column, r int) {
	st.n++
	if a.idx < 0 {
		return
	}
	c := &cols[a.idx]
	switch c.Type {
	case segment.Int64:
		v := c.Ints[r]
		st.si += v
		if !st.seen || v < st.mi {
			st.mi = v
		}
		if !st.seen || v > st.xi {
			st.xi = v
		}
	case segment.Float64:
		v := c.Floats[r]
		st.sf += v
		if !st.seen || v < st.mf {
			st.mf = v
		}
		if !st.seen || v > st.xf {
			st.xf = v
		}
	default:
		v := c.Str(r)
		if !st.seen || v < st.ms {
			st.ms = v
		}
		if !st.seen || v > st.xs {
			st.xs = v
		}
	}
	st.seen = true
}

func (st *aggState) merge(o *aggState) {
	st.n += o.n
	st.si += o.si
	st.sf += o.sf
	if !o.seen {
		return
	}
	if !st.seen {
		n, si, sf := st.n, st.si, st.sf
		*st = *o
		st.n, st.si, st.sf = n, si, sf
		return
	}
	st.mi, st.xi = min(st.mi, o.mi), max(st.xi, o.xi)
	st.mf, st.xf = min(st.mf, o.mf), max(st.xf, o.xf)
	st.ms, st.xs = min(st.ms, o.ms), max(st.xs, o.xs)
}

func (st *aggState) final(a planAgg) any {
	isInt := a.typ == segment.Int64
	switch a.fn {
	case Count:
		return st.n
	case Sum:
		if isInt {
			return st.si
		}
		return st.sf
	case Avg:
		if st.n == 0 {
			return nil
		}
		if isInt {
			return float64(st.si) / float64(st.n)
		}
		return st.sf / float64(st.n)
	}
	if !st.seen {
		return nil
	}
	lo := a.fn == Min
	switch a.typ {
	case segment.Int64:
		if lo {
			return st.mi
		}
		return st.xi
	case segment.Float64:
		if lo {
			return st.mf
		}
		return st.xf
	default:
		if lo {
			return st.ms
		}
		return st.xs
	}
}

type group struct {
	key []any
	st  []aggState
}

// aggregate groups the selected rows of one segment.
func (p *plan) aggregate(cols []segment.Column, sel []int32) (map[string]*group, error) {
	if g := p.aggregateDense(cols, sel); g != nil {
		return g, nil
	}
	groups := map[string]*group{}
	var cur *group
	if len(p.group) == 0 {
		cur = &group{st: make([]aggState, len(p.aggs))}
		groups[""] = cur
	}
	var buf []byte
	for _, r32 := range sel {
		r := int(r32)
		if len(p.group) > 0 {
			buf = buf[:0]
			for _, gi := range p.group {
				c := &cols[gi]
				switch c.Type {
				case segment.Int64:
					buf = binary.LittleEndian.AppendUint64(buf, uint64(c.Ints[r]))
				case segment.Float64:
					buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(c.Floats[r]))
				default:
					s := c.Str(r)
					buf = binary.AppendUvarint(buf, uint64(len(s)))
					buf = append(buf, s...)
				}
			}
			g, ok := groups[string(buf)] // no allocation on a hit
			if !ok && p.groupCap > 0 && len(groups) >= p.groupCap {
				// Refuse now, before more memory goes into groups that the
				// result cap would reject anyway.
				return nil, tooManyRows(p.groupCap)
			}
			if !ok {
				g = &group{key: make([]any, len(p.group)), st: make([]aggState, len(p.aggs))}
				for k, gi := range p.group {
					g.key[k] = value(&cols[gi], r)
				}
				groups[string(buf)] = g
			}
			cur = g
		}
		for k := range p.aggs {
			cur.st[k].add(p.aggs[k], cols, r)
		}
	}
	return groups, nil
}

// finish merges per-segment groups and renders result rows, ordered by the
// group key.
func (p *plan) finish(parts []*part, maxRows int) ([][]any, error) {
	total := map[string]*group{}
	if len(p.group) == 0 {
		total[""] = &group{st: make([]aggState, len(p.aggs))}
	}
	for _, pt := range parts {
		for k, g := range pt.groups {
			t, ok := total[k]
			if !ok {
				total[k] = g
				continue
			}
			for i := range t.st {
				t.st[i].merge(&g.st[i])
			}
		}
	}
	if maxRows > 0 && len(total) > maxRows && (p.limit == 0 || p.limit > maxRows) {
		return nil, tooManyRows(maxRows)
	}
	rows := make([][]any, 0, len(total))
	for _, g := range total {
		row := append([]any{}, g.key...)
		for i := range p.aggs {
			row = append(row, g.st[i].final(p.aggs[i]))
		}
		rows = append(rows, row)
	}
	nk := len(p.group)
	slices.SortFunc(rows, func(a, b []any) int {
		for i := range nk {
			if c := compareAny(a[i], b[i]); c != 0 {
				return c
			}
		}
		return 0
	})
	if p.limit > 0 && len(rows) > p.limit {
		rows = rows[:p.limit]
	}
	return rows, nil
}

func compareAny(a, b any) int {
	switch x := a.(type) {
	case int64:
		return cmp.Compare(x, b.(int64))
	case float64:
		return cmp.Compare(x, b.(float64))
	default:
		return cmp.Compare(a.(string), b.(string))
	}
}

// maxDense is the most groups the array-indexed path will allocate for.
const maxDense = 1 << 16

// aggregateDense handles the common case where every group column is either
// dictionary-encoded or an integer with a small range. Each row's group is
// then a small integer, so aggregation is array indexing in tight loops with
// no hashing. It returns nil when the query or data does not fit, and the
// caller falls back to the hash path. Group keys are encoded exactly as the
// hash path encodes them, so partial results from both paths merge.
func (p *plan) aggregateDense(cols []segment.Column, sel []int32) map[string]*group {
	type dim struct {
		c    *segment.Column
		card uint32
		base int64
	}
	dims := make([]dim, len(p.group))
	total := uint64(1)
	for k, gi := range p.group {
		c := &cols[gi]
		d := dim{c: c, card: 1}
		switch {
		case c.Dict != nil:
			d.card = uint32(len(c.Dict))
		case c.Type == segment.Int64:
			if len(sel) > 0 {
				lo, hi := c.Ints[sel[0]], c.Ints[sel[0]]
				for _, r := range sel {
					lo, hi = min(lo, c.Ints[r]), max(hi, c.Ints[r])
				}
				if uint64(hi)-uint64(lo) >= maxDense {
					return nil
				}
				d.card, d.base = uint32(hi-lo)+1, lo
			}
		default:
			return nil
		}
		if total *= uint64(d.card); total > maxDense {
			return nil
		}
		dims[k] = d
	}

	n := int(total)
	gids := make([]uint32, len(sel))
	for _, d := range dims {
		if d.c.Dict != nil {
			for i, r := range sel {
				gids[i] = gids[i]*d.card + d.c.Codes[r]
			}
		} else {
			for i, r := range sel {
				gids[i] = gids[i]*d.card + uint32(d.c.Ints[r]-d.base)
			}
		}
	}
	used := make([]bool, n)
	for _, g := range gids {
		used[g] = true
	}
	if len(dims) == 0 {
		used[0] = true // an aggregate without GROUP BY always yields one row
	}

	st := make([]aggState, n*len(p.aggs))
	for k, a := range p.aggs {
		s := st[k*n : (k+1)*n]
		sumOnly := a.fn != Min && a.fn != Max
		switch {
		case a.idx < 0:
			for _, g := range gids {
				s[g].n++
			}
		case sumOnly && a.typ == segment.Int64:
			v := cols[a.idx].Ints
			for i, r := range sel {
				x := &s[gids[i]]
				x.n++
				x.si += v[r]
			}
		case sumOnly && a.typ == segment.Float64:
			v := cols[a.idx].Floats
			for i, r := range sel {
				x := &s[gids[i]]
				x.n++
				x.sf += v[r]
			}
		default:
			for i, r := range sel {
				s[gids[i]].add(a, cols, int(r))
			}
		}
	}

	groups := map[string]*group{}
	ids := make([]uint32, len(dims))
	var buf []byte
	for g := range n {
		if !used[g] {
			continue
		}
		x := uint32(g)
		for k := len(dims) - 1; k >= 0; k-- {
			ids[k], x = x%dims[k].card, x/dims[k].card
		}
		buf = buf[:0]
		key := make([]any, len(dims))
		for k, d := range dims {
			if d.c.Dict != nil {
				s := d.c.Dict[ids[k]]
				buf = binary.AppendUvarint(buf, uint64(len(s)))
				buf = append(buf, s...)
				key[k] = s
			} else {
				v := d.base + int64(ids[k])
				buf = binary.LittleEndian.AppendUint64(buf, uint64(v))
				key[k] = v
			}
		}
		gr := &group{key: key, st: make([]aggState, len(p.aggs))}
		for k := range p.aggs {
			gr.st[k] = st[k*n+g]
		}
		groups[string(buf)] = gr
	}
	return groups
}
