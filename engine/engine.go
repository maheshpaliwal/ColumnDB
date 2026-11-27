// Package engine runs queries directly against the object store. A cold
// query is two sequential round trips: one GET for the manifest, then
// parallel ranged GETs for the column chunks of the segments that survive
// pruning. Nothing is kept on local disk.
package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"coldb/catalog"
	"coldb/objstore"
	"coldb/segment"
)

const (
	defaultParallel    = 64
	defaultCoalesceGap = 256 << 10
)

type Op int

const (
	Eq Op = iota
	Ne
	Lt
	Le
	Gt
	Ge
)

// Pred is "Col Op Val". Val is an int, int64, float64 or string matching the
// column type. Predicates in a query are ANDed.
type Pred struct {
	Col string
	Op  Op
	Val any
}

type AggFunc int

const (
	Count AggFunc = iota
	Sum
	Min
	Max
	Avg
)

var aggNames = [...]string{"count", "sum", "min", "max", "avg"}

// Agg is an aggregate over Col. Count with an empty Col is count(*).
type Agg struct {
	Func AggFunc
	Col  string
}

func (a Agg) String() string {
	if a.Col == "" {
		return aggNames[a.Func] + "(*)"
	}
	return aggNames[a.Func] + "(" + a.Col + ")"
}

// Query is either a row query (Select, Limit) or an aggregate query
// (GroupBy, Aggs). Limit 0 means no limit. A row query has no defined
// order, so with a Limit it returns whichever matching rows are found
// first and stops reading further segments.
type Query struct {
	Table   string
	Select  []string
	Where   []Pred
	GroupBy []string
	Aggs    []Agg
	// OrderBy sorts a row query. With a Limit only the best rows are kept,
	// and segments that cannot hold any of them are not read.
	OrderBy []Order
	Limit   int
}

type Stats struct {
	SegmentsTotal   int
	SegmentsScanned int
	RowsScanned     int64
	RowsMatched     int64
	Elapsed         time.Duration
	// SegmentsFromRollup counts scanned segments answered from their
	// pre-aggregated rollup; RowsScanned then counts rollup rows.
	SegmentsFromRollup int
	// ResultCached is true when the answer came from the result cache.
	ResultCached bool
}

// Result rows are shared with the result cache and must not be modified.
type Result struct {
	Columns []string
	Rows    [][]any
	Stats   Stats
}

type Engine struct {
	Store objstore.Store
	// ManifestTTL caches manifests in memory for this long. Zero reads the
	// manifest from the store on every query.
	ManifestTTL time.Duration
	// Parallel bounds concurrent segment scans (default 64).
	Parallel int
	// CoalesceGap merges column ranges of one segment into a single GET when
	// the gap between them is at most this many bytes. Fewer requests cost
	// less; the price is reading the gap. Default 256 KiB.
	CoalesceGap int64
	// MaxRows caps how many rows or groups one query may return, so a
	// single query cannot exhaust the node's memory. A query over the cap
	// fails with ErrBadQuery. Zero means no cap.
	MaxRows int
	// CacheBytes is the memory budget for decoded columns kept between
	// queries. Zero reads every column from the store on every query.
	CacheBytes int64
	// ResultCacheEntries is how many query results to keep. A cached result
	// is reused only while the table's manifest version is unchanged, so
	// together with ManifestTTL it bounds staleness to the TTL. Zero
	// disables it.
	ResultCacheEntries int

	mu      sync.Mutex
	cache   map[string]cachedManifest
	once    sync.Once
	cols    *colCache
	results *resultCache
}

func (e *Engine) init() {
	e.once.Do(func() {
		if e.CacheBytes > 0 {
			e.cols = newColCache(e.CacheBytes)
		}
		if e.ResultCacheEntries > 0 {
			e.results = &resultCache{max: e.ResultCacheEntries, m: map[string]*Result{}}
		}
	})
}

type cachedManifest struct {
	m  *catalog.Manifest
	at time.Time
}

// ErrBadQuery wraps errors caused by the query itself (unknown column, type
// mismatch), as opposed to a storage failure.
var ErrBadQuery = errors.New("bad query")

// Invalidate drops the cached manifest of a table, so the next query sees
// what was just committed. Whoever writes or compacts in the same process
// calls it; ManifestTTL then only matters for changes made elsewhere.
func (e *Engine) Invalidate(table string) {
	e.mu.Lock()
	delete(e.cache, table)
	e.mu.Unlock()
}

func (e *Engine) manifest(ctx context.Context, table string) (*catalog.Manifest, error) {
	if e.ManifestTTL > 0 {
		e.mu.Lock()
		c, ok := e.cache[table]
		e.mu.Unlock()
		if ok && time.Since(c.at) < e.ManifestTTL {
			return c.m, nil
		}
	}
	m, _, err := catalog.Load(ctx, e.Store, table)
	if err != nil {
		return nil, err
	}
	if e.ManifestTTL > 0 {
		e.mu.Lock()
		if e.cache == nil {
			e.cache = map[string]cachedManifest{}
		}
		e.cache[table] = cachedManifest{m, time.Now()}
		e.mu.Unlock()
	}
	return m, nil
}

// plan is a query resolved against a table schema. Column indexes refer to
// positions in need, the list of columns a segment scan fetches.
type plan struct {
	need  []string
	types []segment.Type
	idx   map[string]int
	preds []pred
	isAgg bool
	group []int
	aggs  []planAgg
	out   []int
	limit int
	// part is the only shard that can match, or -1.
	part int
	// sortCol is the sort key's position in need when the query filters on
	// it, or -1.
	sortCol int
	// rollups are the table's rollups able to answer this query.
	rollups []*rollupPlan
	// collected counts the rows a row query has claimed so far, across the
	// segments being scanned in parallel.
	collected atomic.Int64
	// groupCap, when set, is the most groups one segment may produce.
	groupCap int
	order    []planOrder
	// sortKeyIdx is the table sort key's position in need, or -1 when the
	// query does not use it.
	sortKeyIdx int
}

// reserve claims up to n of the rows still allowed under limit and returns
// how many it got. Scans running in parallel therefore materialise exactly
// limit rows between them, never more.
func (p *plan) reserve(n int) int {
	for {
		cur := p.collected.Load()
		take := min(int64(n), int64(p.limit)-cur)
		if take <= 0 {
			return 0
		}
		if p.collected.CompareAndSwap(cur, cur+take) {
			return int(take)
		}
	}
}

func tooManyRows(limit int) error {
	return fmt.Errorf("%w: engine: the query returns more than %d rows or groups; add a filter or a smaller LIMIT", ErrBadQuery, limit)
}

type planAgg struct {
	fn  AggFunc
	idx int // -1 for count(*)
	typ segment.Type
}

func (p *plan) col(schema segment.Schema, name string) (int, error) {
	if i, ok := p.idx[name]; ok {
		return i, nil
	}
	si := schema.Index(name)
	if si < 0 {
		return 0, fmt.Errorf("engine: unknown column %q", name)
	}
	p.idx[name] = len(p.need)
	p.need = append(p.need, name)
	p.types = append(p.types, schema[si].Type)
	return len(p.need) - 1, nil
}

func newPlan(m *catalog.Manifest, q Query) (*plan, error) {
	p := &plan{idx: map[string]int{}, limit: q.Limit, part: -1, sortCol: -1}
	for _, w := range q.Where {
		i, err := p.col(m.Schema, w.Col)
		if err != nil {
			return nil, err
		}
		pr, err := newPred(i, p.types[i], w)
		if err != nil {
			return nil, err
		}
		p.preds = append(p.preds, pr)
		if w.Col == m.SortKey && w.Op != Ne && pr.typ != segment.Float64 {
			p.sortCol = i
		}
		if w.Op == Eq && m.Partitions > 1 && w.Col == m.PartitionKey {
			h := catalog.HashString(pr.s)
			if pr.typ == segment.Int64 {
				h = catalog.HashInt(pr.i)
			}
			p.part = int(h % uint64(m.Partitions))
		}
	}
	p.isAgg = len(q.Aggs) > 0 || len(q.GroupBy) > 0
	if !p.isAgg {
		sel := q.Select
		if len(sel) == 0 {
			for _, f := range m.Schema {
				sel = append(sel, f.Name)
			}
		}
		for _, name := range sel {
			i, err := p.col(m.Schema, name)
			if err != nil {
				return nil, err
			}
			p.out = append(p.out, i)
		}
		for _, o := range q.OrderBy {
			i, err := p.col(m.Schema, o.Col)
			if err != nil {
				return nil, err
			}
			p.order = append(p.order, planOrder{idx: i, desc: o.Desc})
		}
		p.sortKeyIdx = -1
		if i, ok := p.idx[m.SortKey]; ok && p.types[i] != segment.Float64 {
			p.sortKeyIdx = i
		}
		return p, nil
	}
	if len(q.OrderBy) > 0 {
		return nil, fmt.Errorf("engine: OrderBy applies to row queries; sort aggregate results after the query")
	}
	if len(q.Select) > 0 {
		return nil, fmt.Errorf("engine: Select cannot be combined with GroupBy or Aggs")
	}
	for _, name := range q.GroupBy {
		i, err := p.col(m.Schema, name)
		if err != nil {
			return nil, err
		}
		p.group = append(p.group, i)
	}
	for _, a := range q.Aggs {
		if a.Col == "" {
			if a.Func != Count {
				return nil, fmt.Errorf("engine: %s needs a column", aggNames[a.Func])
			}
			p.aggs = append(p.aggs, planAgg{fn: Count, idx: -1})
			continue
		}
		i, err := p.col(m.Schema, a.Col)
		if err != nil {
			return nil, err
		}
		if (a.Func == Sum || a.Func == Avg) && p.types[i] == segment.String {
			return nil, fmt.Errorf("engine: %s on a string column", a)
		}
		p.aggs = append(p.aggs, planAgg{fn: a.Func, idx: i, typ: p.types[i]})
	}
	p.planRollups(m, q)
	return p, nil
}

// Run executes q.
func (e *Engine) Run(ctx context.Context, q Query) (*Result, error) {
	start := time.Now()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if e.MaxRows > 0 && q.Limit > e.MaxRows {
		return nil, tooManyRows(e.MaxRows)
	}
	e.init()
	m, err := e.manifest(ctx, q.Table)
	if err != nil {
		return nil, err
	}
	var rkey string
	if e.results != nil {
		rkey = fmt.Sprintf("%s|%d|%#v", q.Table, m.Version, q)
		if hit := e.results.get(rkey); hit != nil {
			res := *hit
			res.Stats.ResultCached = true
			res.Stats.Elapsed = time.Since(start)
			return &res, nil
		}
	}
	p, err := newPlan(m, q)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadQuery, err)
	}
	if p.isAgg && p.limit == 0 {
		// With a LIMIT the groups are cut down after sorting, so only an
		// unlimited aggregate is refused for having too many.
		p.groupCap = e.MaxRows
	}
	res := &Result{}
	res.Stats.SegmentsTotal = len(m.Segments)

	var segs []segment.Meta
	for _, s := range m.Segments {
		if p.mayMatch(&s) {
			segs = append(segs, s)
		}
	}

	// count(*) with no filter is answered from the manifest alone.
	if p.isAgg && len(p.need) == 0 {
		row := make([]any, len(p.aggs))
		for i := range row {
			row[i] = m.Rows
		}
		for _, a := range q.Aggs {
			res.Columns = append(res.Columns, a.String())
		}
		res.Rows = [][]any{row}
		res.Stats.Elapsed = time.Since(start)
		return res, nil
	}
	res.Stats.SegmentsScanned = len(segs)
	if len(p.order) > 0 {
		if err := e.runOrdered(ctx, p, segs, res); err != nil {
			return nil, err
		}
		res.Stats.Elapsed = time.Since(start)
		if e.results != nil {
			e.results.put(rkey, res)
		}
		return res, nil
	}

	parts := make([]*part, len(segs))
	par := e.Parallel
	if par <= 0 {
		par = defaultParallel
	}
	scans, scanCtx := errgroup.WithContext(ctx)
	scans.SetLimit(par)
	for i := range segs {
		scans.Go(func() error {
			pt, err := e.scan(scanCtx, &segs[i], p)
			if err != nil {
				return err
			}
			parts[i] = pt
			return nil
		})
	}
	if err := scans.Wait(); err != nil {
		return nil, err
	}

	for _, pt := range parts {
		if pt.rollup {
			res.Stats.SegmentsFromRollup++
		}
		res.Stats.RowsScanned += pt.scanned
		res.Stats.RowsMatched += pt.matched
	}
	if p.isAgg {
		res.Columns = append(res.Columns, q.GroupBy...)
		for _, a := range q.Aggs {
			res.Columns = append(res.Columns, a.String())
		}
		res.Rows, err = p.finish(parts, e.MaxRows)
		if err != nil {
			return nil, err
		}
	} else {
		for _, i := range p.out {
			res.Columns = append(res.Columns, p.need[i])
		}
		for _, pt := range parts {
			res.Rows = append(res.Rows, pt.rows...)
		}
	}
	res.Stats.Elapsed = time.Since(start)
	if e.results != nil {
		e.results.put(rkey, res)
	}
	return res, nil
}

// part is one segment's contribution to a query.
type part struct {
	scanned, matched int64
	rollup           bool
	ordered          []orderedRow
	groups           map[string]*group
	rows             [][]any
}

func (e *Engine) scan(ctx context.Context, s *segment.Meta, p *plan) (*part, error) {
	if err := ctx.Err(); err != nil {
		return nil, err // cancelled or timed out: do not start another segment
	}
	if !p.isAgg && p.limit > 0 && p.collected.Load() >= int64(p.limit) {
		// The LIMIT is already satisfied by other segments. Without ORDER BY
		// any matching rows will do, so this segment is not read at all.
		return &part{}, nil
	}
	if rp, rm := p.rollupFor(s); rp != nil {
		return e.scanRollup(ctx, rm, rp, p)
	}
	sl, err := e.selectRows(ctx, s, p)
	if err != nil {
		return nil, err
	}
	cols, sel := sl.cols, sl.rows
	pt := &part{scanned: sl.scanned, matched: int64(len(sel))}
	if p.isAgg {
		pt.groups, err = p.aggregate(cols, sel)
		return pt, err
	}
	if p.limit > 0 {
		sel = sel[:p.reserve(len(sel))]
	} else if n := p.collected.Add(int64(len(sel))); e.MaxRows > 0 && n > int64(e.MaxRows) {
		return nil, tooManyRows(e.MaxRows)
	}
	pt.rows = make([][]any, len(sel))
	for k, r := range sel {
		row := make([]any, len(p.out))
		for j, ci := range p.out {
			row[j] = value(&cols[ci], int(r))
		}
		pt.rows[k] = row
	}
	return pt, nil
}

// selection is the outcome of filtering one segment.
type selection struct {
	cols    []segment.Column
	rows    []int32 // indexes of the rows that passed, ascending
	scanned int64   // rows the filters had to look at
}

// selectRows reads the needed columns of one segment and applies the
// query's filters.
func (e *Engine) selectRows(ctx context.Context, s *segment.Meta, p *plan) (selection, error) {
	cols, err := e.fetch(ctx, s, p.need)
	if err != nil {
		return selection{}, err
	}
	// In a sorted segment, filters on the sort key pick out one contiguous
	// run of rows by binary search; only that run is looked at further.
	lo, hi := 0, s.Rows
	narrowed := s.Sorted && p.sortCol >= 0
	if narrowed {
		for _, pr := range p.preds {
			if pr.idx == p.sortCol && pr.op != Ne {
				l, h := pr.bounds(&cols[pr.idx], s.Rows)
				lo, hi = max(lo, l), min(hi, h)
			}
		}
		hi = max(hi, lo)
	}
	var sel []int32
	first := true
	if narrowed || len(p.preds) == 0 {
		sel = make([]int32, hi-lo)
		for i := range sel {
			sel[i] = int32(lo + i)
		}
		first = false
	}
	for _, pr := range p.preds {
		if narrowed && pr.idx == p.sortCol && pr.op != Ne {
			continue // already applied by the binary search
		}
		sel = pr.apply(&cols[pr.idx], sel, first)
		first = false
	}
	return selection{cols: cols, rows: sel, scanned: int64(hi - lo)}, nil
}

// fetch reads and decodes the named columns of one segment, merging nearby
// column chunks into a single ranged GET.
func (e *Engine) fetch(ctx context.Context, s *segment.Meta, need []string) ([]segment.Column, error) {
	metas := make([]segment.ColumnMeta, len(need))
	cols := make([]segment.Column, len(need))
	var order []int // columns not in the cache
	for i, name := range need {
		cm, ok := s.Column(name)
		if !ok {
			return nil, fmt.Errorf("engine: segment %s has no column %q", s.Key, name)
		}
		metas[i] = cm
		if e.cols != nil {
			if c, hit := e.cols.get(s.Key + "\x00" + name); hit {
				cols[i] = c
				continue
			}
		}
		order = append(order, i)
	}
	slices.SortFunc(order, func(a, b int) int { return cmp.Compare(metas[a].Offset, metas[b].Offset) })

	gap := e.CoalesceGap
	if gap == 0 {
		gap = defaultCoalesceGap
	}
	type span struct {
		off, end int64
		cols     []int
	}
	var spans []span
	for _, ci := range order {
		cm := metas[ci]
		if n := len(spans); n > 0 && cm.Offset-spans[n-1].end <= gap {
			spans[n-1].end = cm.Offset + cm.Length
			spans[n-1].cols = append(spans[n-1].cols, ci)
			continue
		}
		spans = append(spans, span{cm.Offset, cm.Offset + cm.Length, []int{ci}})
	}

	reads, readCtx := errgroup.WithContext(ctx)
	for _, sp := range spans {
		reads.Go(func() error {
			buf, err := e.Store.GetRange(readCtx, s.Key, sp.off, sp.end-sp.off)
			if err != nil {
				return err
			}
			if int64(len(buf)) != sp.end-sp.off {
				return fmt.Errorf("engine: short read on %s", s.Key)
			}
			for _, ci := range sp.cols {
				cm := metas[ci]
				col, err := segment.Decode(cm, s.Rows, buf[cm.Offset-sp.off:cm.Offset-sp.off+cm.Length])
				if err != nil {
					return err
				}
				cols[ci] = col
				if e.cols != nil {
					e.cols.put(s.Key+"\x00"+need[ci], col)
				}
			}
			return nil
		})
	}
	if err := reads.Wait(); err != nil {
		return nil, err
	}
	return cols, nil
}

func value(c *segment.Column, r int) any {
	switch c.Type {
	case segment.Int64:
		return c.Ints[r]
	case segment.Float64:
		return c.Floats[r]
	default:
		return c.Str(r)
	}
}
