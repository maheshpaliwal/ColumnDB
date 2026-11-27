package objstore

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Mem is an in-memory Store for tests and benchmarks.
type Mem struct {
	mu   sync.RWMutex
	objs map[string]memObj
	ver  uint64
}

type memObj struct {
	data []byte
	etag string
}

func NewMem() *Mem { return &Mem{objs: map[string]memObj{}} }

func (m *Mem) Get(_ context.Context, key string) ([]byte, string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	o, ok := m.objs[key]
	if !ok {
		return nil, "", ErrNotFound
	}
	return o.data, o.etag, nil
}

func (m *Mem) GetRange(_ context.Context, key string, off, n int64) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	o, ok := m.objs[key]
	if !ok {
		return nil, ErrNotFound
	}
	size := int64(len(o.data))
	if off < 0 || off > size {
		off = size
	}
	end := off + n
	if n < 0 || end > size {
		end = size
	}
	return o.data[off:end], nil
}

func (m *Mem) Put(_ context.Context, key string, data []byte) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.put(key, data), nil
}

func (m *Mem) PutIfMatch(_ context.Context, key string, data []byte, etag string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.objs[key]
	if etag == "" && ok || etag != "" && (!ok || cur.etag != etag) {
		return "", ErrPrecondition
	}
	return m.put(key, data), nil
}

func (m *Mem) put(key string, data []byte) string {
	m.ver++
	etag := strconv.FormatUint(m.ver, 16)
	m.objs[key] = memObj{data: append([]byte(nil), data...), etag: etag}
	return etag
}

func (m *Mem) List(_ context.Context, prefix string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var keys []string
	for k := range m.objs {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func (m *Mem) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objs, key)
	return nil
}
