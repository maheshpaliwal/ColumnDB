// Package sql parses the SQL subset the engine can run:
//
//	SELECT * | col [AS name], ... | agg(col) [AS name], ...
//	FROM table
//	[WHERE col op literal [AND ...]]      op: = != <> < <= > >=, BETWEEN x AND y
//	[GROUP BY col, ...]
//	[ORDER BY col | agg(col) | alias | position [ASC|DESC], ...]
//	[LIMIT n]
//
// Aggregates are count(*), count(col), sum, min, max and avg. There are no
// joins, OR, IN, HAVING, DISTINCT, expressions or subqueries.
package sql

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"coldb/engine"
)

// Statement is a parsed SELECT.
type Statement struct {
	Query engine.Query
	// names and proj describe the output columns in SELECT order: proj[i]
	// is the engine result column shown as names[i]. Both are nil for
	// SELECT *.
	names []string
	proj  []int
	order []orderItem
	limit int
}

type orderItem struct {
	name    string // output column name, or "" when ordinal is set
	ordinal int    // 1-based position
	desc    bool
}

type item struct {
	isAgg bool
	agg   engine.Agg
	col   string
	alias string
}

func (it item) defaultName() string {
	if it.isAgg {
		return it.agg.String()
	}
	return it.col
}

func (it item) name() string {
	if it.alias != "" {
		return it.alias
	}
	return it.defaultName()
}

type tokKind int

const (
	tEOF tokKind = iota
	tIdent
	tNumber
	tString
	tSym
)

type token struct {
	kind   tokKind
	text   string
	pos    int
	quoted bool // a "quoted" name: never a keyword
}

func lex(s string) ([]token, error) {
	var toks []token
	i := 0
	isIdent := func(c byte, first bool) bool {
		return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || !first && c >= '0' && c <= '9'
	}
	isDigit := func(c byte) bool { return c >= '0' && c <= '9' }
	for i < len(s) {
		c := s[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case isIdent(c, true):
			j := i + 1
			for j < len(s) && isIdent(s[j], false) {
				j++
			}
			toks = append(toks, token{kind: tIdent, text: s[i:j], pos: i})
			i = j
		case c == '"': // quoted identifier
			j := strings.IndexByte(s[i+1:], '"')
			if j < 0 {
				return nil, fmt.Errorf("sql: unterminated quoted name at position %d", i)
			}
			toks = append(toks, token{kind: tIdent, text: s[i+1 : i+1+j], pos: i, quoted: true})
			i += j + 2
		case c == '\'':
			var b strings.Builder
			j := i + 1
			for {
				if j >= len(s) {
					return nil, fmt.Errorf("sql: unterminated string at position %d", i)
				}
				if s[j] == '\'' {
					if j+1 < len(s) && s[j+1] == '\'' { // '' is an escaped quote
						b.WriteByte('\'')
						j += 2
						continue
					}
					break
				}
				b.WriteByte(s[j])
				j++
			}
			toks = append(toks, token{kind: tString, text: b.String(), pos: i})
			i = j + 1
		case isDigit(c) || (c == '-' || c == '.') && i+1 < len(s) && isDigit(s[i+1]):
			j := i + 1
			for j < len(s) && (isDigit(s[j]) || s[j] == '.' || s[j] == 'e' || s[j] == 'E' ||
				(s[j] == '-' || s[j] == '+') && (s[j-1] == 'e' || s[j-1] == 'E')) {
				j++
			}
			toks = append(toks, token{kind: tNumber, text: s[i:j], pos: i})
			i = j
		default:
			sym := string(c)
			if i+1 < len(s) {
				if two := s[i : i+2]; two == "!=" || two == "<>" || two == "<=" || two == ">=" {
					sym = two
				}
			}
			if !strings.Contains(",()*=<>;", sym[:1]) && sym != "!=" {
				return nil, fmt.Errorf("sql: unexpected character %q at position %d", c, i)
			}
			toks = append(toks, token{kind: tSym, text: sym, pos: i})
			i += len(sym)
		}
	}
	return append(toks, token{kind: tEOF, pos: len(s)}), nil
}

type parser struct {
	toks []token
	pos  int
}

func (p *parser) peek() token { return p.toks[p.pos] }

func (p *parser) next() token {
	t := p.toks[p.pos]
	if t.kind != tEOF {
		p.pos++
	}
	return t
}

func (p *parser) isKeyword(word string) bool {
	t := p.peek()
	return t.kind == tIdent && !t.quoted && strings.EqualFold(t.text, word)
}

func (p *parser) keyword(word string) bool {
	if p.isKeyword(word) {
		p.pos++
		return true
	}
	return false
}

func (p *parser) sym(s string) bool {
	if t := p.peek(); t.kind == tSym && t.text == s {
		p.pos++
		return true
	}
	return false
}

func (p *parser) errorf(format string, args ...any) error {
	t := p.peek()
	near := "end of query"
	if t.kind != tEOF {
		near = fmt.Sprintf("%q at position %d", t.text, t.pos)
	}
	return fmt.Errorf("sql: "+format+" (near %s)", append(args, near)...)
}

var reserved = []string{"select", "from", "where", "group", "by", "order", "limit", "and", "as", "asc", "desc", "between",
	"or", "in", "having", "join", "distinct", "not", "like", "is", "null", "union", "offset"}

// ident reads a name. A reserved word is a name only when quoted.
func (p *parser) ident(what string) (string, error) {
	t := p.peek()
	isReserved := !t.quoted && slices.ContainsFunc(reserved, func(k string) bool { return strings.EqualFold(k, t.text) })
	if t.kind != tIdent || isReserved {
		return "", p.errorf("expected %s", what)
	}
	p.pos++
	return t.text, nil
}

var aggFuncs = map[string]engine.AggFunc{
	"count": engine.Count, "sum": engine.Sum, "min": engine.Min, "max": engine.Max, "avg": engine.Avg,
}

// expr parses a column or an aggregate call.
func (p *parser) expr() (item, error) {
	name, err := p.ident("a column or aggregate")
	if err != nil {
		return item{}, err
	}
	if !p.sym("(") {
		return item{col: name}, nil
	}
	fn, ok := aggFuncs[strings.ToLower(name)]
	if !ok {
		return item{}, fmt.Errorf("sql: unknown function %q (supported: count, sum, min, max, avg)", name)
	}
	it := item{isAgg: true, agg: engine.Agg{Func: fn}}
	if p.sym("*") {
		if fn != engine.Count {
			return item{}, fmt.Errorf("sql: %s(*) is not valid; only count(*) is", strings.ToLower(name))
		}
	} else if it.agg.Col, err = p.ident("a column inside " + name + "()"); err != nil {
		return item{}, err
	}
	if !p.sym(")") {
		return item{}, p.errorf("expected )")
	}
	return it, nil
}

func (p *parser) literal() (any, error) {
	t := p.next()
	switch t.kind {
	case tString:
		return t.text, nil
	case tNumber:
		if !strings.ContainsAny(t.text, ".eE") {
			if n, err := strconv.ParseInt(t.text, 10, 64); err == nil {
				return n, nil
			}
		}
		if f, err := strconv.ParseFloat(t.text, 64); err == nil {
			return f, nil
		}
	}
	p.pos = max(p.pos-1, 0)
	return nil, p.errorf("expected a number or a 'string'")
}

var ops = map[string]engine.Op{
	"=": engine.Eq, "!=": engine.Ne, "<>": engine.Ne, "<": engine.Lt, "<=": engine.Le, ">": engine.Gt, ">=": engine.Ge,
}

// Parse turns one SELECT statement into a Statement.
func Parse(text string) (*Statement, error) {
	toks, err := lex(text)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	if !p.keyword("select") {
		return nil, p.errorf("only SELECT statements are supported")
	}
	if p.isKeyword("distinct") {
		return nil, p.errorf("DISTINCT is not supported; use GROUP BY")
	}

	star := false
	var items []item
	for {
		if p.sym("*") {
			star = true
		} else {
			it, err := p.expr()
			if err != nil {
				return nil, err
			}
			if p.keyword("as") {
				if it.alias, err = p.ident("a name after AS"); err != nil {
					return nil, err
				}
			}
			items = append(items, it)
		}
		if !p.sym(",") {
			break
		}
	}
	if star && len(items) > 0 {
		return nil, fmt.Errorf("sql: * cannot be combined with other columns")
	}

	st := &Statement{}
	if !p.keyword("from") {
		return nil, p.errorf("expected FROM")
	}
	if st.Query.Table, err = p.ident("a table name"); err != nil {
		return nil, err
	}
	if p.isKeyword("join") || p.sym(",") {
		return nil, fmt.Errorf("sql: joins are not supported")
	}

	if p.keyword("where") {
		for {
			col, err := p.ident("a column in WHERE")
			if err != nil {
				return nil, err
			}
			if p.keyword("between") {
				lo, err := p.literal()
				if err != nil {
					return nil, err
				}
				if !p.keyword("and") {
					return nil, p.errorf("expected AND in BETWEEN")
				}
				hi, err := p.literal()
				if err != nil {
					return nil, err
				}
				st.Query.Where = append(st.Query.Where, engine.Pred{Col: col, Op: engine.Ge, Val: lo}, engine.Pred{Col: col, Op: engine.Le, Val: hi})
			} else {
				t := p.next()
				op, ok := ops[t.text]
				if t.kind != tSym || !ok {
					p.pos = max(p.pos-1, 0)
					return nil, p.errorf("expected a comparison (= != < <= > >= BETWEEN)")
				}
				val, err := p.literal()
				if err != nil {
					return nil, err
				}
				st.Query.Where = append(st.Query.Where, engine.Pred{Col: col, Op: op, Val: val})
			}
			if p.isKeyword("or") {
				return nil, p.errorf("OR is not supported; conditions can only be joined with AND")
			}
			if !p.keyword("and") {
				break
			}
		}
	}

	grouped := false
	if p.keyword("group") {
		if !p.keyword("by") {
			return nil, p.errorf("expected BY after GROUP")
		}
		grouped = true
		for {
			col, err := p.ident("a column in GROUP BY")
			if err != nil {
				return nil, err
			}
			st.Query.GroupBy = append(st.Query.GroupBy, col)
			if !p.sym(",") {
				break
			}
		}
	}
	if p.isKeyword("having") {
		return nil, p.errorf("HAVING is not supported")
	}

	if p.keyword("order") {
		if !p.keyword("by") {
			return nil, p.errorf("expected BY after ORDER")
		}
		for {
			var o orderItem
			if t := p.peek(); t.kind == tNumber {
				n, err := strconv.Atoi(t.text)
				if err != nil || n < 1 {
					return nil, p.errorf("ORDER BY position must be a positive whole number")
				}
				p.pos++
				o.ordinal = n
			} else {
				it, err := p.expr()
				if err != nil {
					return nil, err
				}
				o.name = it.defaultName()
			}
			if p.keyword("desc") {
				o.desc = true
			} else {
				p.keyword("asc")
			}
			st.order = append(st.order, o)
			if !p.sym(",") {
				break
			}
		}
	}

	if p.keyword("limit") {
		t := p.next()
		n, err := strconv.Atoi(t.text)
		if t.kind != tNumber || err != nil || n < 0 {
			p.pos = max(p.pos-1, 0)
			return nil, p.errorf("LIMIT needs a whole number")
		}
		st.limit = n
	}
	p.sym(";")
	if p.peek().kind != tEOF {
		return nil, p.errorf("unexpected text after the query")
	}

	// Map the SELECT list onto what the engine returns.
	hasAgg := grouped || slices.ContainsFunc(items, func(it item) bool { return it.isAgg })
	switch {
	case star && hasAgg:
		return nil, fmt.Errorf("sql: SELECT * cannot be used with GROUP BY")
	case star:
	case !hasAgg:
		for i, it := range items {
			st.Query.Select = append(st.Query.Select, it.col)
			st.names = append(st.names, it.name())
			st.proj = append(st.proj, i)
		}
	default:
		// The engine returns the GROUP BY columns, then the aggregates.
		for _, it := range items {
			if !it.isAgg {
				gi := slices.Index(st.Query.GroupBy, it.col)
				if gi < 0 {
					return nil, fmt.Errorf("sql: column %q must appear in GROUP BY or inside an aggregate", it.col)
				}
				st.proj = append(st.proj, gi)
			} else {
				ai := slices.Index(st.Query.Aggs, it.agg)
				if ai < 0 {
					st.Query.Aggs = append(st.Query.Aggs, it.agg)
					ai = len(st.Query.Aggs) - 1
				}
				st.proj = append(st.proj, -1-ai) // fixed up below, once GROUP BY length is final
			}
			st.names = append(st.names, it.name())
		}
		for i, pi := range st.proj {
			if pi < 0 {
				st.proj[i] = len(st.Query.GroupBy) + (-1 - pi)
			}
		}
	}

	// ORDER BY must name something in the output. An alias, the column or
	// aggregate as written, or a position all work.
	if !star {
		for i, o := range st.order {
			if o.ordinal > 0 {
				if o.ordinal > len(st.names) {
					return nil, fmt.Errorf("sql: ORDER BY position %d is past the last column", o.ordinal)
				}
				continue
			}
			idx := slices.Index(st.names, o.name)
			if idx < 0 {
				idx = slices.IndexFunc(items, func(it item) bool { return it.defaultName() == o.name })
			}
			if idx < 0 {
				return nil, fmt.Errorf("sql: ORDER BY %s is not in the SELECT list", o.name)
			}
			st.order[i].ordinal = idx + 1
		}
	}
	// Without ORDER BY the engine applies the limit. For a row query it can
	// also do the ordering, which lets it skip segments. Otherwise (an
	// aggregate, or SELECT * ordered by position) the limit applies after
	// sorting here, so the engine must return everything.
	if len(st.order) == 0 || !hasAgg && st.pushOrder(items, star) {
		st.Query.Limit = st.limit
	}
	return st, nil
}

// pushOrder hands the ORDER BY of a row query to the engine. It reports
// false, changing nothing, when an order key cannot be named as a column.
func (s *Statement) pushOrder(items []item, star bool) bool {
	orders := make([]engine.Order, len(s.order))
	for i, o := range s.order {
		switch {
		case !star:
			orders[i] = engine.Order{Col: items[o.ordinal-1].col, Desc: o.desc}
		case o.ordinal > 0:
			return false // a position in SELECT * is only known once the table is read
		default:
			orders[i] = engine.Order{Col: o.name, Desc: o.desc}
		}
	}
	s.Query.OrderBy = orders
	s.order = nil
	return true
}

// Run executes the statement and returns the result with columns in SELECT
// order, sorted and limited as asked.
func (s *Statement) Run(ctx context.Context, e *engine.Engine) (*engine.Result, error) {
	res, err := e.Run(ctx, s.Query)
	if err != nil {
		return nil, err
	}
	// The engine's rows may be shared with its result cache: build new
	// slices, never modify in place.
	out := &engine.Result{Columns: res.Columns, Stats: res.Stats}
	if s.proj == nil {
		out.Rows = slices.Clone(res.Rows)
	} else {
		out.Columns = s.names
		out.Rows = make([][]any, len(res.Rows))
		for i, row := range res.Rows {
			r := make([]any, len(s.proj))
			for j, pi := range s.proj {
				r[j] = row[pi]
			}
			out.Rows[i] = r
		}
	}
	if len(s.order) > 0 {
		keys := make([]orderItem, len(s.order))
		for i, o := range s.order {
			if o.ordinal == 0 { // SELECT *: resolve the name now
				idx := slices.Index(out.Columns, o.name)
				if idx < 0 {
					return nil, fmt.Errorf("%w: sql: ORDER BY %s is not a column of the table", engine.ErrBadQuery, o.name)
				}
				o.ordinal = idx + 1
			} else if o.ordinal > len(out.Columns) {
				return nil, fmt.Errorf("%w: sql: ORDER BY position %d is past the last column", engine.ErrBadQuery, o.ordinal)
			}
			keys[i] = o
		}
		slices.SortStableFunc(out.Rows, func(a, b []any) int {
			for _, k := range keys {
				c := compare(a[k.ordinal-1], b[k.ordinal-1])
				if k.desc {
					c = -c
				}
				if c != 0 {
					return c
				}
			}
			return 0
		})
	}
	if s.limit > 0 && len(out.Rows) > s.limit {
		out.Rows = out.Rows[:s.limit]
	}
	return out, nil
}

// compare orders two values of the same column; nil (an aggregate over no
// rows) sorts first.
func compare(a, b any) int {
	switch x := a.(type) {
	case nil:
		if b == nil {
			return 0
		}
		return -1
	case int64:
		if y, ok := b.(int64); ok {
			return cmp.Compare(x, y)
		}
	case float64:
		if y, ok := b.(float64); ok {
			return cmp.Compare(x, y)
		}
	case string:
		if y, ok := b.(string); ok {
			return cmp.Compare(x, y)
		}
	}
	return 1 // b is nil
}
