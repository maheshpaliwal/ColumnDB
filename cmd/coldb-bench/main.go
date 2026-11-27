// coldb-bench loads a synthetic event table and measures query latency
// against a simulated object store. The store's latency is a model with the
// parameters given by flags; it is not a measurement of S3.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"coldb/catalog"
	"coldb/engine"
	"coldb/objstore"
	"coldb/segment"
)

var (
	rows      = flag.Int("rows", 10_000_000, "rows to load")
	segRows   = flag.Int("segrows", 500_000, "rows per segment")
	runs      = flag.Int("runs", 100, "runs per query")
	conc      = flag.Int("conc", 4, "concurrent queries")
	median    = flag.Duration("median", 20*time.Millisecond, "simulated median request latency")
	sigma     = flag.Float64("sigma", 0.87, "log-normal sigma of request latency (0.87 puts p99 near 7.5x median)")
	mbps      = flag.Float64("mbps", 100, "simulated transfer speed per request, MB/s")
	hedge     = flag.Duration("hedge", 60*time.Millisecond, "send a second read after this long (0 disables)")
	cacheMB   = flag.Int64("cache-mb", 0, "decoded column cache on the query node, MB (0 disables)")
	ttl       = flag.Duration("manifest-ttl", 0, "manifest cache lifetime (0 reads it on every query)")
	dir       = flag.String("dir", "", "store data on local disk under this directory, with no simulated latency")
	useRollup = flag.Bool("rollup", false, "keep a rollup by (event, outlet_id) with measure qty")
	warmup    = flag.Int("warmup", 0, "runs of each query made, and not measured, before timing starts")
	getPrice  = flag.Float64("getprice", 0.0004, "assumed USD per 1,000 GET requests")
)

var events = []string{"putaway", "pick", "audit", "transfer", "grn", "dispatch"}

const stepMs = 100 // one row every 100ms of event time

func main() {
	flag.Parse()
	ctx := context.Background()
	var mem objstore.Store = objstore.NewMem()
	if *dir != "" {
		fs, err := objstore.NewFS(*dir)
		if err != nil {
			log.Fatal(err)
		}
		mem = fs
	}
	schema := segment.Schema{
		{Name: "ts", Type: segment.Int64},
		{Name: "outlet_id", Type: segment.Int64},
		{Name: "sku", Type: segment.String},
		{Name: "event", Type: segment.String},
		{Name: "qty", Type: segment.Int64},
		{Name: "price", Type: segment.Float64},
	}
	var rollups []catalog.Rollup
	if *useRollup {
		rollups = []catalog.Rollup{{Name: "by_event_outlet", Dims: []string{"event", "outlet_id"}, Measures: []string{"qty"}}}
	}
	if err := catalog.Create(ctx, mem, "events", schema, catalog.Options{SortKey: "ts", Rollups: rollups}); err != nil {
		log.Fatal(err)
	}

	r := rand.New(rand.NewPCG(1, 2))
	skus := make([]string, 5000)
	for i := range skus {
		skus[i] = fmt.Sprintf("SKU-%06d", r.IntN(1_000_000))
	}
	start := time.Now()
	for lo := 0; lo < *rows; lo += 1_000_000 {
		n := min(1_000_000, *rows-lo)
		cols := []segment.Column{
			{Type: segment.Int64, Ints: make([]int64, n)},
			{Type: segment.Int64, Ints: make([]int64, n)},
			{Type: segment.String, Strs: make([]string, n)},
			{Type: segment.String, Strs: make([]string, n)},
			{Type: segment.Int64, Ints: make([]int64, n)},
			{Type: segment.Float64, Floats: make([]float64, n)},
		}
		for i := range n {
			cols[0].Ints[i] = int64(lo+i) * stepMs
			cols[1].Ints[i] = r.Int64N(500)
			cols[2].Strs[i] = skus[r.IntN(len(skus))]
			cols[3].Strs[i] = events[r.IntN(len(events))]
			cols[4].Ints[i] = 1 + r.Int64N(20)
			cols[5].Floats[i] = float64(r.IntN(100000)) / 100
		}
		if err := catalog.Append(ctx, mem, "events", cols, *segRows); err != nil {
			log.Fatal(err)
		}
	}
	m, _, _ := catalog.Load(ctx, mem, "events")
	var bytes int64
	for _, s := range m.Segments {
		bytes += s.Size
	}
	fmt.Printf("loaded %d rows, %d segments, %.1f MB (%.1f bytes/row) in %v\n",
		m.Rows, len(m.Segments), float64(bytes)/1e6, float64(bytes)/float64(m.Rows), time.Since(start).Round(time.Millisecond))
	fmt.Printf("simulated store: median %v, sigma %.2f, %.0f MB/s per request, hedge after %v\n\n", *median, *sigma, *mbps, *hedge)

	metered := &objstore.Metered{Store: &objstore.Latency{Store: mem, Median: *median, Sigma: *sigma, BytesPerSec: *mbps * 1e6}}
	if *dir != "" {
		fmt.Printf("(local disk at %s: the simulated latency above does not apply)\n\n", *dir)
		metered = &objstore.Metered{Store: mem}
		*hedge = 0
	}
	var st objstore.Store = metered
	if *hedge > 0 {
		st = &objstore.Hedged{Store: metered, After: *hedge}
	}
	eng := &engine.Engine{Store: st, CacheBytes: *cacheMB << 20, ManifestTTL: *ttl}

	span := int64(*rows) * stepMs
	segSpan := int64(*segRows) * stepMs
	queries := []struct {
		name string
		runs int
		make func() engine.Query
	}{
		{"filter + group-by, ~1.5 segments of time", *runs, func() engine.Query {
			lo := rand.Int64N(span - 2*segSpan + 1)
			return engine.Query{
				Table:   "events",
				Where:   []engine.Pred{{Col: "ts", Op: engine.Ge, Val: lo}, {Col: "ts", Op: engine.Lt, Val: lo + segSpan*3/2}, {Col: "outlet_id", Op: engine.Eq, Val: rand.Int64N(500)}},
				GroupBy: []string{"event"},
				Aggs:    []engine.Agg{{Func: engine.Sum, Col: "qty"}, {Func: engine.Count}},
			}
		}},
		{"row lookup, 1000-row time window, limit 100", *runs, func() engine.Query {
			lo := rand.Int64N(span - 1000*stepMs)
			return engine.Query{
				Table:  "events",
				Select: []string{"ts", "sku", "qty"},
				Where:  []engine.Pred{{Col: "ts", Op: engine.Ge, Val: lo}, {Col: "ts", Op: engine.Lt, Val: lo + 1000*stepMs}},
				Limit:  100,
			}
		}},
		{"full scan: sum(qty) group by event", max(*runs/5, 5), func() engine.Query {
			return engine.Query{Table: "events", GroupBy: []string{"event"}, Aggs: []engine.Agg{{Func: engine.Sum, Col: "qty"}}}
		}},
		{"full scan, one filter: outlet_id = ?", max(*runs/5, 5), func() engine.Query {
			return engine.Query{
				Table: "events", Where: []engine.Pred{{Col: "outlet_id", Op: engine.Eq, Val: rand.Int64N(500)}},
				Aggs: []engine.Agg{{Func: engine.Sum, Col: "qty"}, {Func: engine.Count}},
			}
		}},
	}

	fmt.Printf("%-46s %7s %7s %7s %7s %9s %8s %9s %12s\n", fmt.Sprintf("query (cache %d MB, manifest ttl %v)", *cacheMB, *ttl), "p50", "p95", "p99", "max", "rows/qry", "GETs", "MB/qry", "$/1M qry")
	for _, q := range queries {
		for range *warmup {
			if _, err := eng.Run(ctx, q.make()); err != nil {
				log.Fatal(err)
			}
		}
		g0, b0 := metered.Gets.Load(), metered.BytesRead.Load()
		lat := make([]time.Duration, q.runs)
		var scanned int64
		var mu sync.Mutex
		var wg sync.WaitGroup
		sem := make(chan struct{}, *conc)
		for i := range q.runs {
			wg.Add(1)
			sem <- struct{}{}
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				t := time.Now()
				res, err := eng.Run(ctx, q.make())
				if err != nil {
					log.Fatal(err)
				}
				lat[i] = time.Since(t)
				mu.Lock()
				scanned += res.Stats.RowsScanned
				mu.Unlock()
			}()
		}
		wg.Wait()
		slices.Sort(lat)
		pct := func(p float64) time.Duration {
			return lat[min(len(lat)-1, int(p*float64(len(lat))))].Round(time.Millisecond)
		}
		n := float64(q.runs)
		gets := float64(metered.Gets.Load()-g0) / n
		fmt.Printf("%-46s %7v %7v %7v %7v %9.0f %8.1f %9.2f %12.2f\n", q.name, pct(0.5), pct(0.95), pct(0.99), lat[len(lat)-1].Round(time.Millisecond),
			float64(scanned)/n, gets, float64(metered.BytesRead.Load()-b0)/n/1e6, gets**getPrice*1000)
	}
}
