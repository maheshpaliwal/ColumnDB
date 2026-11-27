package segment

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestIntEncodings(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	cases := map[string][]int64{
		"empty":    {},
		"one":      {42},
		"constant": slices.Repeat([]int64{7}, 1000),
		"extremes": {math.MinInt64, math.MaxInt64, 0, -1, 1, math.MinInt64, math.MaxInt64},
	}
	sorted, small, random, runs := make([]int64, 5000), make([]int64, 5000), make([]int64, 5000), make([]int64, 5000)
	for i := range sorted {
		sorted[i] = 1_700_000_000_000 + int64(i)*1000 + r.Int64N(50)
		small[i] = r.Int64N(500) - 100
		random[i] = int64(r.Uint64())
		runs[i] = int64(i / 400)
	}
	cases["sorted"], cases["small"], cases["random"], cases["runs"] = sorted, small, random, runs

	wantEnc := map[string]byte{"sorted": encIntDelta, "small": encIntFOR, "random": encIntPlain, "runs": encIntRLE}
	for name, v := range cases {
		b := encodeInts(v)
		got, err := decodeInts(b, len(v))
		if err != nil || !slices.Equal(got, v) {
			t.Errorf("%s: round trip failed: %v", name, err)
		}
		if enc, ok := wantEnc[name]; ok && b[0] != enc {
			t.Errorf("%s: encoding %d, want %d", name, b[0], enc)
		}
		if len(v) > 0 {
			if _, err := decodeInts(b[:len(b)/2], len(v)); err == nil && b[0] != encIntRLE {
				t.Errorf("%s: truncated chunk decoded without error", name)
			}
		}
	}
}

func TestStringEncodings(t *testing.T) {
	low, high := make([]string, 3000), make([]string, 3000)
	for i := range low {
		low[i] = []string{"pick", "putaway", "", "audit"}[i%4]
		high[i] = fmt.Sprintf("sku-%d", i)
	}
	for name, v := range map[string][]string{"empty": {}, "one": {"x"}, "low": low, "high": high} {
		b := encodeStrings(v)
		c := Column{Type: String}
		var err error
		c.Strs, c.Dict, c.Codes, err = decodeStrings(b, len(v))
		got := make([]string, c.Len())
		for i := range got {
			got[i] = c.Str(i)
		}
		if err != nil || !slices.Equal(got, v) || (name == "low") != (c.Dict != nil) {
			t.Errorf("%s: round trip failed: %v", name, err)
		}
	}
	if b := encodeStrings(low); b[0] != encStrDict || len(b) > 1000 {
		t.Errorf("low-cardinality strings: encoding %d, %d bytes", b[0], len(b))
	}
}

func TestBuildDecode(t *testing.T) {
	schema := Schema{{Name: "id", Type: Int64}, {Name: "price", Type: Float64}, {Name: "name", Type: String}}
	cols := []Column{
		{Type: Int64, Ints: []int64{5, 3, 9}},
		{Type: Float64, Floats: []float64{1.5, -2, 0}},
		{Type: String, Strs: []string{"b", "a", "c"}},
	}
	data, meta, err := Build(schema, cols)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := meta.Column("id")
	name, _ := meta.Column("name")
	if id.MinI != 3 || id.MaxI != 9 || name.MinS != "a" || name.MaxS != "c" {
		t.Errorf("stats: %+v %+v", id, name)
	}
	for i, cm := range meta.Columns {
		c, err := Decode(cm, meta.Rows, data[cm.Offset:cm.Offset+cm.Length])
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(c.Ints, cols[i].Ints) || !slices.Equal(c.Floats, cols[i].Floats) || !slices.Equal(c.Strs, cols[i].Strs) {
			t.Errorf("column %s differs after decode", cm.Name)
		}
	}
	// A flipped byte is caught by the checksum.
	bad := slices.Clone(data[id.Offset : id.Offset+id.Length])
	bad[len(bad)-1] ^= 1
	if _, err := Decode(id, meta.Rows, bad); err == nil {
		t.Error("corrupt chunk decoded without error")
	}
	foot, err := ReadFooter(data)
	if err != nil || foot.Rows != 3 || len(foot.Columns) != 3 || foot.Columns[2].Offset != name.Offset {
		t.Errorf("footer: %+v %v", foot, err)
	}
}
