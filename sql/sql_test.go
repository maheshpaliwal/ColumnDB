package sql

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"coldb/catalog"
	"coldb/engine"
	"coldb/objstore"
	"coldb/segment"
)

func TestParse(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		want engine.Query
	}{
		{
			name: "star",
			sql:  "select * from ev",
			want: engine.Query{Table: "ev"},
		},
		{
			name: "columns, filters and limit",
			sql:  `SELECT ts, "event" FROM ev WHERE ts >= 10 AND event = 'it''s' AND price < -1.5 AND qty <> 3 LIMIT 5;`,
			want: engine.Query{
				Table:  "ev",
				Select: []string{"ts", "event"},
				Where: []engine.Pred{
					{Col: "ts", Op: engine.Ge, Val: int64(10)},
					{Col: "event", Op: engine.Eq, Val: "it's"},
					{Col: "price", Op: engine.Lt, Val: -1.5},
					{Col: "qty", Op: engine.Ne, Val: int64(3)},
				},
				Limit: 5,
			},
		},
		{
			name: "between",
			sql:  "select ts from ev where ts between 5 and 9",
			want: engine.Query{
				Table:  "ev",
				Select: []string{"ts"},
				Where:  []engine.Pred{{Col: "ts", Op: engine.Ge, Val: int64(5)}, {Col: "ts", Op: engine.Le, Val: int64(9)}},
			},
		},
		{
			name: "aggregates",
			sql:  "select event, count(*), sum(qty) as total, avg(price), sum(qty) from ev group by event, outlet",
			want: engine.Query{
				Table:   "ev",
				GroupBy: []string{"event", "outlet"},
				Aggs:    []engine.Agg{{Func: engine.Count}, {Func: engine.Sum, Col: "qty"}, {Func: engine.Avg, Col: "price"}},
			},
		},
		{
			name: "a row query's order and limit go to the engine",
			sql:  "select event, ts as t from ev where qty = 1 order by t desc, 1 limit 3",
			want: engine.Query{
				Table:   "ev",
				Select:  []string{"event", "ts"},
				Where:   []engine.Pred{{Col: "qty", Op: engine.Eq, Val: int64(1)}},
				OrderBy: []engine.Order{{Col: "ts", Desc: true}, {Col: "event"}},
				Limit:   3,
			},
		},
		{
			name: "order by keeps the limit out of the engine",
			sql:  "select event, max(ts) from ev group by event order by max(ts) desc limit 2",
			want: engine.Query{Table: "ev", GroupBy: []string{"event"}, Aggs: []engine.Agg{{Func: engine.Max, Col: "ts"}}},
		},
	}
	for _, c := range cases {
		got, err := Parse(c.sql)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if !reflect.DeepEqual(got.Query, c.want) {
			t.Errorf("%s:\n got %+v\nwant %+v", c.name, got.Query, c.want)
		}
	}
}

func TestParseErrors(t *testing.T) {
	cases := []struct {
		sql  string
		want string // a fragment of the message
	}{
		{sql: "delete from ev", want: "only SELECT"},
		{sql: "select from ev", want: "expected a column"},
		{sql: "select ts ev", want: "expected FROM"},
		{sql: "select ts from ev where", want: "expected a column in WHERE"},
		{sql: "select ts from ev where ts", want: "expected a comparison"},
		{sql: "select ts from ev where ts = ", want: "expected a number"},
		{sql: "select ts from ev where ts = 1 or ts = 2", want: "OR is not supported"},
		{sql: "select a from ev join other", want: "joins are not supported"},
		{sql: "select distinct ts from ev", want: "DISTINCT"},
		{sql: "select ts, count(*) from ev", want: "must appear in GROUP BY"},
		{sql: "select *, ts from ev", want: "cannot be combined"},
		{sql: "select median(ts) from ev", want: "unknown function"},
		{sql: "select sum(*) from ev", want: "only count(*)"},
		{sql: "select ts from ev order by price", want: "not in the SELECT list"},
		{sql: "select ts from ev order by 2", want: "past the last column"},
		{sql: "select ts from ev limit x", want: "LIMIT needs"},
		{sql: "select ts from ev limit 1 extra", want: "unexpected text"},
		{sql: "select ts from ev where event = 'open", want: "unterminated string"},
		{sql: "select ts from ev where ts = 1 having x", want: "HAVING"},
		{sql: "select ts @ from ev", want: "unexpected character"},
	}
	for _, c := range cases {
		_, err := Parse(c.sql)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q: error %v, want one containing %q", c.sql, err, c.want)
		}
	}
}

func TestRun(t *testing.T) {
	ctx := context.Background()
	st := objstore.NewMem()
	schema := segment.Schema{
		{Name: "ts", Type: segment.Int64},
		{Name: "event", Type: segment.String},
		{Name: "qty", Type: segment.Int64},
	}
	if err := catalog.Create(ctx, st, "ev", schema, catalog.Options{SortKey: "ts"}); err != nil {
		t.Fatal(err)
	}
	cols := []segment.Column{{Type: segment.Int64}, {Type: segment.String}, {Type: segment.Int64}}
	events := []string{"pick", "putaway", "audit"}
	for i := range 90 {
		cols[0].Ints = append(cols[0].Ints, int64(i))
		cols[1].Strs = append(cols[1].Strs, events[i%3])
		cols[2].Ints = append(cols[2].Ints, int64(i%5))
	}
	if err := catalog.Append(ctx, st, "ev", cols, 30); err != nil {
		t.Fatal(err)
	}
	eng := &engine.Engine{Store: st, ResultCacheEntries: 10}

	cases := []struct {
		name    string
		sql     string
		columns []string
		rows    [][]any
	}{
		{
			name:    "select order differs from engine order, with alias and ORDER BY alias",
			sql:     "select count(*) as n, event, max(ts) from ev where ts < 60 group by event order by n desc, event desc",
			columns: []string{"n", "event", "max(ts)"},
			rows:    [][]any{{int64(20), "putaway", int64(58)}, {int64(20), "pick", int64(57)}, {int64(20), "audit", int64(59)}},
		},
		{
			name:    "order by an aggregate, then limit",
			sql:     "select event, max(ts) from ev group by event order by max(ts) desc limit 2",
			columns: []string{"event", "max(ts)"},
			rows:    [][]any{{"audit", int64(89)}, {"putaway", int64(88)}},
		},
		{
			name:    "rows ordered by position, descending",
			sql:     "select event, ts from ev where ts between 40 and 44 order by 2 desc limit 3",
			columns: []string{"event", "ts"},
			rows:    [][]any{{"audit", int64(44)}, {"putaway", int64(43)}, {"pick", int64(42)}},
		},
		{
			name:    "star with ORDER BY resolved against the table",
			sql:     "select * from ev where ts >= 88 order by ts desc",
			columns: []string{"ts", "event", "qty"},
			rows:    [][]any{{int64(89), "audit", int64(4)}, {int64(88), "putaway", int64(3)}},
		},
		{
			name:    "aggregate without groups",
			sql:     "select sum(qty), count(*) from ev",
			columns: []string{"sum(qty)", "count(*)"},
			rows:    [][]any{{int64(180), int64(90)}},
		},
	}
	// Run everything twice: the second pass comes from the result cache and
	// must not have been disturbed by the first pass's sorting.
	for pass := range 2 {
		for _, c := range cases {
			stmt, err := Parse(c.sql)
			if err != nil {
				t.Errorf("%s: %v", c.name, err)
				continue
			}
			res, err := stmt.Run(ctx, eng)
			if err != nil {
				t.Errorf("%s: %v", c.name, err)
				continue
			}
			if !reflect.DeepEqual(res.Columns, c.columns) || !reflect.DeepEqual(res.Rows, c.rows) {
				t.Errorf("%s (pass %d):\n got %v %v\nwant %v %v", c.name, pass, res.Columns, res.Rows, c.columns, c.rows)
			}
		}
	}
	stmt, err := Parse("select * from ev order by nope")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if _, err := stmt.Run(ctx, eng); err == nil || !strings.Contains(err.Error(), "unknown column") {
		t.Errorf("ORDER BY on an unknown column: %v", err)
	}
}
