package engine

import (
	"cmp"
	"fmt"
	"sort"

	"coldb/segment"
)

// pred is a predicate with its value converted to the column type.
type pred struct {
	idx int
	typ segment.Type
	op  Op
	i   int64
	f   float64
	s   string
}

func newPred(idx int, typ segment.Type, w Pred) (pred, error) {
	p := pred{idx: idx, typ: typ, op: w.Op}
	ok := true
	switch typ {
	case segment.Int64:
		switch v := w.Val.(type) {
		case int:
			p.i = int64(v)
		case int64:
			p.i = v
		default:
			ok = false
		}
	case segment.Float64:
		switch v := w.Val.(type) {
		case float64:
			p.f = v
		case int:
			p.f = float64(v)
		case int64:
			p.f = float64(v)
		default:
			ok = false
		}
	case segment.String:
		p.s, ok = w.Val.(string)
	}
	if !ok || w.Op < Eq || w.Op > Ge {
		return p, fmt.Errorf("engine: bad predicate on %s column %q: %v", typ, w.Col, w.Val)
	}
	return p, nil
}

// mayMatch reports whether a segment can contain matching rows, judged by
// its shard and its min/max stats.
func (p *plan) mayMatch(s *segment.Meta) bool {
	if p.part >= 0 && s.Partition != p.part {
		return false
	}
	for _, pr := range p.preds {
		cm, ok := s.Column(p.need[pr.idx])
		if !ok || !cm.HasStats {
			continue
		}
		var may bool
		switch pr.typ {
		case segment.Int64:
			may = rangeMay(pr.op, cm.MinI, cm.MaxI, pr.i)
		case segment.Float64:
			may = rangeMay(pr.op, cm.MinF, cm.MaxF, pr.f)
		default:
			may = rangeMay(pr.op, cm.MinS, cm.MaxS, pr.s)
		}
		if !may {
			return false
		}
	}
	return true
}

func rangeMay[T cmp.Ordered](op Op, lo, hi, v T) bool {
	switch op {
	case Eq:
		return lo <= v && v <= hi
	case Ne:
		return lo != v || hi != v
	case Lt:
		return lo < v
	case Le:
		return lo <= v
	case Gt:
		return hi > v
	default:
		return hi >= v
	}
}

// apply narrows the selection to rows matching the predicate. When first is
// true the selection is "all rows" and sel is ignored.
func (p pred) apply(c *segment.Column, sel []int32, first bool) []int32 {
	switch p.typ {
	case segment.Int64:
		return filter(c.Ints, p.op, p.i, sel, first)
	case segment.Float64:
		return filter(c.Floats, p.op, p.f, sel, first)
	}
	if c.Dict == nil {
		return filter(c.Strs, p.op, p.s, sel, first)
	}
	// Dictionary column: test each distinct value once, then scan the codes.
	match := matcher(p.op, p.s)
	ok := make([]bool, len(c.Dict))
	for i, d := range c.Dict {
		ok[i] = match(d)
	}
	if first {
		out := make([]int32, 0, len(c.Codes)/8)
		for i, code := range c.Codes {
			if ok[code] {
				out = append(out, int32(i))
			}
		}
		return out
	}
	out := sel[:0]
	for _, i := range sel {
		if ok[c.Codes[i]] {
			out = append(out, i)
		}
	}
	return out
}

func matcher[T cmp.Ordered](op Op, v T) func(T) bool {
	var match func(T) bool
	switch op {
	case Eq:
		match = func(x T) bool { return x == v }
	case Ne:
		match = func(x T) bool { return x != v }
	case Lt:
		match = func(x T) bool { return x < v }
	case Le:
		match = func(x T) bool { return x <= v }
	case Gt:
		match = func(x T) bool { return x > v }
	default:
		match = func(x T) bool { return x >= v }
	}
	return match
}

func filter[T cmp.Ordered](vals []T, op Op, v T, sel []int32, first bool) []int32 {
	match := matcher(op, v)
	if first {
		out := make([]int32, 0, len(vals)/8)
		for i, x := range vals {
			if match(x) {
				out = append(out, int32(i))
			}
		}
		return out
	}
	out := sel[:0]
	for _, i := range sel {
		if match(vals[i]) {
			out = append(out, i)
		}
	}
	return out
}

// bounds returns the half-open row range [lo, hi) that satisfies the
// predicate in a column sorted ascending. It is only used for int and
// string columns and never for Ne.
func (p pred) bounds(c *segment.Column, n int) (lo, hi int) {
	var compare func(i int) int // column value at i versus the predicate value
	if p.typ == segment.Int64 {
		compare = func(i int) int { return cmp.Compare(c.Ints[i], p.i) }
	} else {
		compare = func(i int) int { return cmp.Compare(c.Str(i), p.s) }
	}
	firstGE := func() int { return sort.Search(n, func(i int) bool { return compare(i) >= 0 }) }
	firstGT := func() int { return sort.Search(n, func(i int) bool { return compare(i) > 0 }) }
	switch p.op {
	case Eq:
		return firstGE(), firstGT()
	case Lt:
		return 0, firstGE()
	case Le:
		return 0, firstGT()
	case Gt:
		return firstGT(), n
	default: // Ge
		return firstGE(), n
	}
}
