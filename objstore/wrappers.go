package objstore

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

// Metered counts requests and bytes, which is what S3 bills for.
type Metered struct {
	Store
	Gets, Puts, Lists, BytesRead atomic.Int64
}

func (m *Metered) Get(ctx context.Context, key string) ([]byte, string, error) {
	m.Gets.Add(1)
	b, etag, err := m.Store.Get(ctx, key)
	m.BytesRead.Add(int64(len(b)))
	return b, etag, err
}

func (m *Metered) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	m.Gets.Add(1)
	b, err := m.Store.GetRange(ctx, key, off, n)
	m.BytesRead.Add(int64(len(b)))
	return b, err
}

func (m *Metered) Put(ctx context.Context, key string, data []byte) (string, error) {
	m.Puts.Add(1)
	return m.Store.Put(ctx, key, data)
}

func (m *Metered) PutIfMatch(ctx context.Context, key string, data []byte, etag string) (string, error) {
	m.Puts.Add(1)
	return m.Store.PutIfMatch(ctx, key, data, etag)
}

func (m *Metered) List(ctx context.Context, prefix string) ([]string, error) {
	m.Lists.Add(1)
	return m.Store.List(ctx, prefix)
}

// Latency simulates object-store round trips. It is a model, not S3: each
// request takes Median*exp(Sigma*N(0,1)) (log-normal), plus transfer time at
// BytesPerSec, plus an occasional Stall.
type Latency struct {
	Store
	Median      time.Duration
	Sigma       float64
	BytesPerSec float64
	StallProb   float64
	Stall       time.Duration
}

func (l *Latency) wait(ctx context.Context, n int) error {
	d := float64(l.Median) * math.Exp(l.Sigma*rand.NormFloat64())
	if l.BytesPerSec > 0 {
		d += float64(n) / l.BytesPerSec * float64(time.Second)
	}
	if l.StallProb > 0 && rand.Float64() < l.StallProb {
		d += float64(l.Stall)
	}
	t := time.NewTimer(time.Duration(d))
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *Latency) Get(ctx context.Context, key string) ([]byte, string, error) {
	b, etag, err := l.Store.Get(ctx, key)
	if err != nil {
		return nil, "", err
	}
	if err := l.wait(ctx, len(b)); err != nil {
		return nil, "", err
	}
	return b, etag, nil
}

func (l *Latency) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	b, err := l.Store.GetRange(ctx, key, off, n)
	if err != nil {
		return nil, err
	}
	if err := l.wait(ctx, len(b)); err != nil {
		return nil, err
	}
	return b, nil
}

func (l *Latency) Put(ctx context.Context, key string, data []byte) (string, error) {
	if err := l.wait(ctx, len(data)); err != nil {
		return "", err
	}
	return l.Store.Put(ctx, key, data)
}

func (l *Latency) PutIfMatch(ctx context.Context, key string, data []byte, etag string) (string, error) {
	if err := l.wait(ctx, len(data)); err != nil {
		return "", err
	}
	return l.Store.PutIfMatch(ctx, key, data, etag)
}

func (l *Latency) List(ctx context.Context, prefix string) ([]string, error) {
	if err := l.wait(ctx, 0); err != nil {
		return nil, err
	}
	return l.Store.List(ctx, prefix)
}

// Hedged cuts read tail latency: if a read has not returned within After, a
// second identical read is sent and the first answer wins. A failed read is
// retried once. Note that on real S3 the losing request is still billed.
type Hedged struct {
	Store
	After  time.Duration
	Hedges atomic.Int64
}

type getResult struct {
	data []byte
	etag string
}

func (h *Hedged) Get(ctx context.Context, key string) ([]byte, string, error) {
	r, err := hedge(ctx, h, func(ctx context.Context) (getResult, error) {
		b, etag, err := h.Store.Get(ctx, key)
		return getResult{b, etag}, err
	})
	return r.data, r.etag, err
}

func (h *Hedged) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return hedge(ctx, h, func(ctx context.Context) ([]byte, error) {
		return h.Store.GetRange(ctx, key, off, n)
	})
}

func hedge[T any](ctx context.Context, h *Hedged, fn func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type res struct {
		v   T
		err error
	}
	ch := make(chan res, 2)
	run := func() {
		v, err := fn(ctx)
		ch <- res{v, err}
	}
	go run()
	timer := time.NewTimer(h.After)
	defer timer.Stop()

	pending, second := 1, false
	startSecond := func() {
		if !second {
			second = true
			pending++
			h.Hedges.Add(1)
			go run()
		}
	}
	var last res
	for pending > 0 {
		select {
		case r := <-ch:
			pending--
			if r.err == nil || errors.Is(r.err, ErrNotFound) {
				return r.v, r.err
			}
			last = r
			if ctx.Err() == nil {
				startSecond()
			}
		case <-timer.C:
			startSecond()
		}
	}
	return last.v, last.err
}
