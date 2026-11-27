package ingest

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"coldb/segment"
)

// The write-ahead log is one file per batch. Every row is appended to it
// before the row is acknowledged as durable, so rows still in the memory
// buffer survive a crash and are replayed on the next start. A file is
// deleted once its batch is committed to the store.
//
// Record: uvarint payload length | payload | crc32(payload), little endian.
// Payload: per column, 8 bytes for int64 and float64, or uvarint length and
// bytes for a string.

type walFile struct {
	path  string
	f     *os.File
	bw    *bufio.Writer
	dirty bool
}

func walName(dir, table, id string, seq int64) string {
	return filepath.Join(dir, fmt.Sprintf("%s.%s.%016d.wal", table, id, seq))
}

func createWAL(path string) (*walFile, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	// Make the new file name itself durable.
	if d, err := os.Open(filepath.Dir(path)); err == nil {
		d.Sync()
		d.Close()
	}
	return &walFile{path: path, f: f, bw: bufio.NewWriterSize(f, 1<<20)}, nil
}

func (w *walFile) append(payload []byte) {
	var hdr [binary.MaxVarintLen64]byte
	w.bw.Write(hdr[:binary.PutUvarint(hdr[:], uint64(len(payload)))])
	w.bw.Write(payload)
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], crc32.ChecksumIEEE(payload))
	w.bw.Write(crc[:]) // bufio errors are sticky and surface in sync
	w.dirty = true
}

// sync pushes buffered records to disk.
func (w *walFile) sync() error {
	if !w.dirty {
		return nil
	}
	if err := w.bw.Flush(); err != nil {
		return err
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	w.dirty = false
	return nil
}

func (w *walFile) close() error {
	err := w.sync()
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// listWAL returns this writer's log files, oldest first.
func listWAL(dir, table, id string) (seqs []int64, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	prefix := table + "." + id + "."
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ".wal") {
			continue
		}
		seq, err := strconv.ParseInt(name[len(prefix):len(name)-len(".wal")], 10, 64)
		if err == nil {
			seqs = append(seqs, seq)
		}
	}
	sort.Slice(seqs, func(a, b int) bool { return seqs[a] < seqs[b] })
	return seqs, nil
}

// readWAL returns the complete rows in a log file. A crash can leave a
// partial record at the end; reading stops at the first record that is
// truncated or fails its checksum.
func readWAL(path string, schema segment.Schema) ([]segment.Column, int, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, 0, err
	}
	cols := make([]segment.Column, len(schema))
	for i, f := range schema {
		cols[i].Type = f.Type
	}
	rows := 0
	for len(data) > 0 {
		n, k := binary.Uvarint(data)
		if k <= 0 || n > uint64(len(data)-k) || uint64(len(data)-k)-n < 4 {
			break
		}
		payload := data[k : k+int(n)]
		if binary.LittleEndian.Uint32(data[k+int(n):]) != crc32.ChecksumIEEE(payload) {
			break
		}
		if !decodeRow(payload, cols) {
			break
		}
		rows++
		data = data[k+int(n)+4:]
	}
	return cols, rows, nil
}

func appendInt(b []byte, v int64) []byte {
	return binary.LittleEndian.AppendUint64(b, uint64(v))
}

func appendFloat(b []byte, v float64) []byte {
	return binary.LittleEndian.AppendUint64(b, math.Float64bits(v))
}

func appendString(b []byte, s string) []byte {
	return append(binary.AppendUvarint(b, uint64(len(s))), s...)
}

// decodeRow appends one row to cols. It checks the whole payload first, so
// a malformed record cannot leave columns with different lengths.
func decodeRow(p []byte, cols []segment.Column) bool {
	q := p
	for i := range cols {
		if cols[i].Type == segment.String {
			n, k := binary.Uvarint(q)
			if k <= 0 || n > uint64(len(q)-k) {
				return false
			}
			q = q[k+int(n):]
		} else {
			if len(q) < 8 {
				return false
			}
			q = q[8:]
		}
	}
	if len(q) != 0 {
		return false
	}
	for i := range cols {
		c := &cols[i]
		switch c.Type {
		case segment.Int64:
			c.Ints = append(c.Ints, int64(binary.LittleEndian.Uint64(p)))
			p = p[8:]
		case segment.Float64:
			c.Floats = append(c.Floats, math.Float64frombits(binary.LittleEndian.Uint64(p)))
			p = p[8:]
		default:
			n, k := binary.Uvarint(p)
			c.Strs = append(c.Strs, string(p[k:k+int(n)]))
			p = p[k+int(n):]
		}
	}
	return true
}
