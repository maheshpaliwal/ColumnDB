// Package segment defines the immutable columnar file stored in the object
// store. A segment holds one encoded chunk per column, followed by a JSON
// footer. The same metadata is copied into the table manifest, so a query
// never has to read a footer: it goes straight to ranged GETs of the column
// chunks it needs.
//
//	"CDB1" | chunk(col 0) | chunk(col 1) | ... | footer JSON | u32 footer len | "CDB1"
package segment

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
)

const magic = "CDB1"

type Type uint8

const (
	Int64 Type = iota + 1
	Float64
	String
)

func (t Type) String() string {
	switch t {
	case Int64:
		return "int64"
	case Float64:
		return "float64"
	case String:
		return "string"
	}
	return "unknown"
}

// ParseType is the inverse of Type.String.
func ParseType(name string) (Type, bool) {
	for _, t := range []Type{Int64, Float64, String} {
		if t.String() == name {
			return t, true
		}
	}
	return 0, false
}

type Field struct {
	Name string `json:"name"`
	Type Type   `json:"type"`
}

type Schema []Field

func (s Schema) Index(name string) int {
	for i, f := range s {
		if f.Name == name {
			return i
		}
	}
	return -1
}

// Column is a decoded column; only the slice matching Type is set. A string
// column read from a dictionary-encoded chunk has Dict and Codes set instead
// of Strs: row r holds Dict[Codes[r]].
type Column struct {
	Type   Type
	Ints   []int64
	Floats []float64
	Strs   []string
	Dict   []string
	Codes  []uint32
}

func (c *Column) Len() int {
	switch c.Type {
	case Int64:
		return len(c.Ints)
	case Float64:
		return len(c.Floats)
	}
	if c.Dict != nil {
		return len(c.Codes)
	}
	return len(c.Strs)
}

// Str returns row r of a string column in either representation.
func (c *Column) Str(r int) string {
	if c.Dict != nil {
		return c.Dict[c.Codes[r]]
	}
	return c.Strs[r]
}

// ColumnMeta locates one column chunk inside a segment and carries the
// min/max used to skip the segment without reading it.
type ColumnMeta struct {
	Name     string  `json:"name"`
	Type     Type    `json:"type"`
	Offset   int64   `json:"off"`
	Length   int64   `json:"len"`
	CRC      uint32  `json:"crc"`
	HasStats bool    `json:"stats,omitempty"`
	MinI     int64   `json:"min_i,omitempty"`
	MaxI     int64   `json:"max_i,omitempty"`
	MinF     float64 `json:"min_f,omitempty"`
	MaxF     float64 `json:"max_f,omitempty"`
	MinS     string  `json:"min_s,omitempty"`
	MaxS     string  `json:"max_s,omitempty"`
}

type Meta struct {
	// Name is set on a rollup segment: the rollup it belongs to.
	Name string `json:"name,omitempty"`
	// Rollups are this segment's pre-aggregations, each a small segment of
	// its own.
	Rollups []Meta `json:"rollups,omitempty"`
	// RollupSkipped names the table rollups that were tried for this
	// segment and not stored because they would not have been smaller.
	RollupSkipped []string `json:"rollup_skipped,omitempty"`
	Key           string   `json:"key,omitempty"`
	// Sorted is true when the rows are ordered by the table's sort key, which
	// lets a range filter on that key be answered by binary search.
	Sorted bool `json:"sorted,omitempty"`
	// Partition is the shard this segment belongs to (0 when unpartitioned).
	Partition int          `json:"part,omitempty"`
	Rows      int          `json:"rows"`
	Size      int64        `json:"size,omitempty"`
	Columns   []ColumnMeta `json:"cols"`
}

func (m *Meta) Column(name string) (ColumnMeta, bool) {
	for _, c := range m.Columns {
		if c.Name == name {
			return c, true
		}
	}
	return ColumnMeta{}, false
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// maxStatLen bounds string min/max so manifests stay small.
const maxStatLen = 128

// Build encodes cols (one per schema field, equal lengths) into a segment.
func Build(schema Schema, cols []Column) ([]byte, Meta, error) {
	if len(schema) == 0 || len(cols) != len(schema) {
		return nil, Meta{}, fmt.Errorf("segment: got %d columns for %d fields", len(cols), len(schema))
	}
	rows := cols[0].Len()
	buf := []byte(magic)
	meta := Meta{Rows: rows}
	for i, f := range schema {
		c := &cols[i]
		if c.Type != f.Type || c.Len() != rows {
			return nil, Meta{}, fmt.Errorf("segment: column %q has type %s and %d rows, want %s and %d",
				f.Name, c.Type, c.Len(), f.Type, rows)
		}
		var chunk []byte
		switch f.Type {
		case Int64:
			chunk = encodeInts(c.Ints)
		case Float64:
			chunk = encodeFloats(c.Floats)
		case String:
			if c.Dict != nil {
				return nil, Meta{}, fmt.Errorf("segment: column %q must be given as plain strings", f.Name)
			}
			chunk = encodeStrings(c.Strs)
		default:
			return nil, Meta{}, fmt.Errorf("segment: column %q has unknown type", f.Name)
		}
		cm := ColumnMeta{
			Name:   f.Name,
			Type:   f.Type,
			Offset: int64(len(buf)),
			Length: int64(len(chunk)),
			CRC:    crc32.Checksum(chunk, castagnoli),
		}
		setStats(&cm, c)
		buf = append(buf, chunk...)
		meta.Columns = append(meta.Columns, cm)
	}
	footer, err := json.Marshal(meta)
	if err != nil {
		return nil, Meta{}, err
	}
	buf = append(buf, footer...)
	buf = le.AppendUint32(buf, uint32(len(footer)))
	buf = append(buf, magic...)
	meta.Size = int64(len(buf))
	return buf, meta, nil
}

func setStats(cm *ColumnMeta, c *Column) {
	if c.Len() == 0 {
		return
	}
	switch c.Type {
	case Int64:
		cm.MinI, cm.MaxI = c.Ints[0], c.Ints[0]
		for _, v := range c.Ints {
			cm.MinI, cm.MaxI = min(cm.MinI, v), max(cm.MaxI, v)
		}
	case Float64:
		lo, hi := c.Floats[0], c.Floats[0]
		for _, v := range c.Floats {
			// NaN and Inf cannot be stored in JSON and break range logic.
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return
			}
			lo, hi = min(lo, v), max(hi, v)
		}
		cm.MinF, cm.MaxF = lo, hi
	case String:
		lo, hi := c.Strs[0], c.Strs[0]
		for _, v := range c.Strs {
			lo, hi = min(lo, v), max(hi, v)
		}
		if len(lo) > maxStatLen || len(hi) > maxStatLen {
			return
		}
		cm.MinS, cm.MaxS = lo, hi
	}
	cm.HasStats = true
}

// Decode verifies and decodes one column chunk.
func Decode(cm ColumnMeta, rows int, chunk []byte) (Column, error) {
	if int64(len(chunk)) != cm.Length || crc32.Checksum(chunk, castagnoli) != cm.CRC {
		return Column{}, fmt.Errorf("segment: column %q: checksum mismatch", cm.Name)
	}
	c := Column{Type: cm.Type}
	var err error
	switch cm.Type {
	case Int64:
		c.Ints, err = decodeInts(chunk, rows)
	case Float64:
		c.Floats, err = decodeFloats(chunk, rows)
	case String:
		c.Strs, c.Dict, c.Codes, err = decodeStrings(chunk, rows)
	default:
		err = errCorrupt
	}
	if err != nil {
		return Column{}, fmt.Errorf("segment: column %q: %w", cm.Name, err)
	}
	return c, nil
}

// ReadAll decodes every column of a whole segment file into plain columns,
// ready to be passed back to Build.
func ReadAll(data []byte, meta Meta) ([]Column, error) {
	cols := make([]Column, len(meta.Columns))
	for i, cm := range meta.Columns {
		if cm.Offset < 0 || cm.Offset+cm.Length > int64(len(data)) {
			return nil, fmt.Errorf("segment: column %q lies outside the file", cm.Name)
		}
		c, err := Decode(cm, meta.Rows, data[cm.Offset:cm.Offset+cm.Length])
		if err != nil {
			return nil, err
		}
		if c.Dict != nil {
			strs := make([]string, len(c.Codes))
			for r, code := range c.Codes {
				strs[r] = c.Dict[code]
			}
			c.Strs, c.Dict, c.Codes = strs, nil, nil
		}
		cols[i] = c
	}
	return cols, nil
}

// ReadFooter recovers a segment's metadata from the file itself, so a lost
// manifest can be rebuilt from the segments.
func ReadFooter(data []byte) (Meta, error) {
	n := len(data)
	if n < 12 || string(data[:4]) != magic || string(data[n-4:]) != magic {
		return Meta{}, errors.New("segment: not a segment file")
	}
	fl := int(le.Uint32(data[n-8:]))
	if fl > n-12 {
		return Meta{}, errors.New("segment: bad footer length")
	}
	var m Meta
	if err := json.Unmarshal(data[n-8-fl:n-8], &m); err != nil {
		return Meta{}, err
	}
	m.Size = int64(n)
	return m, nil
}
