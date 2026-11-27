package segment

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
)

// Column chunk encodings. The first byte of every chunk names its encoding.
const (
	encIntPlain   byte = 1  // 8 bytes per value
	encIntFOR     byte = 2  // frame of reference: min, width, bit-packed (v-min)
	encIntDelta   byte = 3  // first, min delta, width, bit-packed (delta-min)
	encIntRLE     byte = 4  // (zigzag varint value, uvarint run length) pairs
	encFloatPlain byte = 16 // 8 bytes per value
	encStrPlain   byte = 32 // (uvarint length, bytes) per value
	encStrDict    byte = 33 // dictionary + bit-packed codes

	maxPackWidth = 56
)

var errCorrupt = errors.New("segment: corrupt column chunk")

var le = binary.LittleEndian

func packedLen(n int, w uint) int { return (n*int(w) + 7) / 8 }

// pack appends n values of w bits each (w <= maxPackWidth).
func pack(dst []byte, n int, w uint, at func(i int) uint64) []byte {
	if w == 0 {
		return dst
	}
	var acc uint64
	var nb uint
	for i := 0; i < n; i++ {
		acc |= at(i) << nb
		nb += w
		for nb >= 8 {
			dst = append(dst, byte(acc))
			acc >>= 8
			nb -= 8
		}
	}
	if nb > 0 {
		dst = append(dst, byte(acc))
	}
	return dst
}

// unpack reads len(out) values of w bits each into out (as raw bits).
func unpack[T int64 | uint32](src []byte, out []T, w uint) error {
	if w == 0 {
		clear(out)
		return nil
	}
	if w > maxPackWidth || len(src) < packedLen(len(out), w) {
		return errCorrupt
	}
	mask := uint64(1)<<w - 1
	var acc uint64
	var nb uint
	p := 0
	for i := range out {
		for nb < w {
			acc |= uint64(src[p]) << nb
			p++
			nb += 8
		}
		out[i] = T(acc & mask)
		acc >>= w
		nb -= w
	}
	return nil
}

func encodeInts(v []int64) []byte {
	n := len(v)
	if n == 0 {
		return []byte{encIntPlain}
	}
	mn, mx := v[0], v[0]
	var mnD, mxD int64
	runs := 1
	for i := 1; i < n; i++ {
		x := v[i]
		if x < mn {
			mn = x
		}
		if x > mx {
			mx = x
		}
		d := x - v[i-1] // wraps; decode wraps the same way
		if i == 1 || d < mnD {
			mnD = d
		}
		if i == 1 || d > mxD {
			mxD = d
		}
		if d != 0 {
			runs++
		}
	}
	wFOR := uint(bits.Len64(uint64(mx) - uint64(mn)))
	wD := uint(bits.Len64(uint64(mxD) - uint64(mnD)))

	best, size := encIntPlain, 1+8*n
	if wFOR <= maxPackWidth {
		if s := 10 + packedLen(n, wFOR); s < size {
			best, size = encIntFOR, s
		}
	}
	if n > 1 && wD <= maxPackWidth {
		if s := 18 + packedLen(n-1, wD); s < size {
			best, size = encIntDelta, s
		}
	}
	if runs*4 <= n {
		if rle := encodeRLE(v); len(rle) < size {
			return rle
		}
	}

	out := make([]byte, 0, size)
	out = append(out, best)
	switch best {
	case encIntFOR:
		out = le.AppendUint64(out, uint64(mn))
		out = append(out, byte(wFOR))
		out = pack(out, n, wFOR, func(i int) uint64 { return uint64(v[i]) - uint64(mn) })
	case encIntDelta:
		out = le.AppendUint64(out, uint64(v[0]))
		out = le.AppendUint64(out, uint64(mnD))
		out = append(out, byte(wD))
		out = pack(out, n-1, wD, func(i int) uint64 { return uint64(v[i+1]-v[i]) - uint64(mnD) })
	default:
		for _, x := range v {
			out = le.AppendUint64(out, uint64(x))
		}
	}
	return out
}

func encodeRLE(v []int64) []byte {
	out := []byte{encIntRLE}
	for i := 0; i < len(v); {
		j := i + 1
		for j < len(v) && v[j] == v[i] {
			j++
		}
		out = binary.AppendVarint(out, v[i])
		out = binary.AppendUvarint(out, uint64(j-i))
		i = j
	}
	return out
}

func decodeInts(b []byte, n int) ([]int64, error) {
	out := make([]int64, n)
	if n == 0 {
		return out, nil
	}
	if len(b) < 1 {
		return nil, errCorrupt
	}
	switch b[0] {
	case encIntPlain:
		if len(b)-1 < 8*n {
			return nil, errCorrupt
		}
		for i := range out {
			out[i] = int64(le.Uint64(b[1+8*i:]))
		}
	case encIntFOR:
		if len(b) < 10 {
			return nil, errCorrupt
		}
		mn := int64(le.Uint64(b[1:]))
		if err := unpack(b[10:], out, uint(b[9])); err != nil {
			return nil, err
		}
		for i := range out {
			out[i] += mn
		}
	case encIntDelta:
		if len(b) < 18 {
			return nil, errCorrupt
		}
		mnD := int64(le.Uint64(b[9:]))
		if err := unpack(b[18:], out[1:], uint(b[17])); err != nil {
			return nil, err
		}
		out[0] = int64(le.Uint64(b[1:]))
		for i := 1; i < n; i++ {
			out[i] += out[i-1] + mnD
		}
	case encIntRLE:
		p, i := 1, 0
		for i < n {
			val, k := binary.Varint(b[p:])
			if k <= 0 {
				return nil, errCorrupt
			}
			p += k
			run, k := binary.Uvarint(b[p:])
			if k <= 0 || run == 0 || run > uint64(n-i) {
				return nil, errCorrupt
			}
			p += k
			for end := i + int(run); i < end; i++ {
				out[i] = val
			}
		}
	default:
		return nil, errCorrupt
	}
	return out, nil
}

func encodeFloats(v []float64) []byte {
	out := make([]byte, 0, 1+8*len(v))
	out = append(out, encFloatPlain)
	for _, x := range v {
		out = le.AppendUint64(out, math.Float64bits(x))
	}
	return out
}

func decodeFloats(b []byte, n int) ([]float64, error) {
	out := make([]float64, n)
	if n == 0 {
		return out, nil
	}
	if len(b) < 1+8*n || b[0] != encFloatPlain {
		return nil, errCorrupt
	}
	for i := range out {
		out[i] = math.Float64frombits(le.Uint64(b[1+8*i:]))
	}
	return out, nil
}

func encodeStrings(v []string) []byte {
	n := len(v)
	// Dictionary pays off only when values repeat.
	limit := min(n/2, 1<<16)
	dict := make(map[string]int64, limit)
	order := make([]string, 0, limit)
	codes := make([]int64, n)
	useDict := limit > 0
	for i, s := range v {
		c, ok := dict[s]
		if !ok {
			if len(order) >= limit {
				useDict = false
				break
			}
			c = int64(len(order))
			dict[s] = c
			order = append(order, s)
		}
		codes[i] = c
	}
	if useDict {
		out := []byte{encStrDict}
		out = binary.AppendUvarint(out, uint64(len(order)))
		for _, s := range order {
			out = binary.AppendUvarint(out, uint64(len(s)))
			out = append(out, s...)
		}
		w := uint(bits.Len64(uint64(len(order) - 1)))
		out = append(out, byte(w))
		return pack(out, n, w, func(i int) uint64 { return uint64(codes[i]) })
	}
	out := []byte{encStrPlain}
	for _, s := range v {
		out = binary.AppendUvarint(out, uint64(len(s)))
		out = append(out, s...)
	}
	return out
}

// decodeStrings returns either plain strings, or a dictionary with one code
// per row. Dictionary columns stay encoded in memory so filters and group-by
// work on small integers.
func decodeStrings(b []byte, n int) (strs, dict []string, codes []uint32, err error) {
	if n == 0 {
		return []string{}, nil, nil, nil
	}
	if len(b) < 1 {
		return nil, nil, nil, errCorrupt
	}
	// One copy of the chunk backs every string, so there is no per-row
	// allocation.
	s := string(b)
	p := 1
	next := func() (string, bool) {
		l, k := binary.Uvarint(b[p:])
		if k <= 0 || l > uint64(len(b)-p-k) {
			return "", false
		}
		p += k
		v := s[p : p+int(l)]
		p += int(l)
		return v, true
	}
	switch b[0] {
	case encStrPlain:
		strs = make([]string, n)
		for i := range strs {
			v, ok := next()
			if !ok {
				return nil, nil, nil, errCorrupt
			}
			strs[i] = v
		}
		return strs, nil, nil, nil
	case encStrDict:
		dn, k := binary.Uvarint(b[p:])
		if k <= 0 || dn == 0 || dn > uint64(len(b)) {
			return nil, nil, nil, errCorrupt
		}
		p += k
		dict = make([]string, dn)
		for i := range dict {
			v, ok := next()
			if !ok {
				return nil, nil, nil, errCorrupt
			}
			dict[i] = v
		}
		if p >= len(b) || b[p] > 32 {
			return nil, nil, nil, errCorrupt
		}
		codes = make([]uint32, n)
		if err := unpack(b[p+1:], codes, uint(b[p])); err != nil {
			return nil, nil, nil, err
		}
		for _, c := range codes {
			if uint64(c) >= dn {
				return nil, nil, nil, errCorrupt
			}
		}
		return nil, dict, codes, nil
	}
	return nil, nil, nil, errCorrupt
}
