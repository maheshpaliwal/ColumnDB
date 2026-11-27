package objstore

import (
	"context"
	"errors"
	"sync"
)

// Tiered serves every read from a fast local store and keeps a full copy in
// a backup store (S3) that is never on the query path.
//
// Every write goes to the backup first and to the local store second, so
// anything a reader can see is already in the backup: losing the local disk
// loses no committed data. A read that misses locally is fetched from the
// backup and kept, which is how a replacement node refills itself.
//
// The node is the only writer of its backup. Conditional writes are decided
// by the local store.
type Tiered struct {
	Local  Store
	Backup Store

	mu sync.Mutex // orders conditional writes across the two stores
}

func (t *Tiered) Get(ctx context.Context, key string) ([]byte, string, error) {
	data, etag, err := t.Local.Get(ctx, key)
	if !errors.Is(err, ErrNotFound) {
		return data, etag, err
	}
	if err := t.fill(ctx, key); err != nil {
		return nil, "", err
	}
	return t.Local.Get(ctx, key)
}

func (t *Tiered) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	data, err := t.Local.GetRange(ctx, key, off, n)
	if !errors.Is(err, ErrNotFound) {
		return data, err
	}
	if err := t.fill(ctx, key); err != nil {
		return nil, err
	}
	return t.Local.GetRange(ctx, key, off, n)
}

// fill copies one object from the backup into the local store.
func (t *Tiered) fill(ctx context.Context, key string) error {
	data, _, err := t.Backup.Get(ctx, key)
	if err != nil {
		return err
	}
	// Only create it: if a writer put a newer version locally in the
	// meantime, that one wins.
	_, err = t.Local.PutIfMatch(ctx, key, data, "")
	if errors.Is(err, ErrPrecondition) {
		return nil
	}
	return err
}

func (t *Tiered) Put(ctx context.Context, key string, data []byte) (string, error) {
	if _, err := t.Backup.Put(ctx, key, data); err != nil {
		return "", err
	}
	return t.Local.Put(ctx, key, data)
}

func (t *Tiered) PutIfMatch(ctx context.Context, key string, data []byte, etag string) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	// Decide on the local copy, refilling it first if this node is new.
	_, cur, err := t.Get(ctx, key)
	switch {
	case errors.Is(err, ErrNotFound):
		if etag != "" {
			return "", ErrPrecondition
		}
	case err != nil:
		return "", err
	case etag == "" || cur != etag:
		return "", ErrPrecondition
	}
	// Backup first. If the local write then fails, the backup is one step
	// ahead; the caller's retry brings the local store level again.
	if _, err := t.Backup.Put(ctx, key, data); err != nil {
		return "", err
	}
	return t.Local.PutIfMatch(ctx, key, data, etag)
}

func (t *Tiered) List(ctx context.Context, prefix string) ([]string, error) {
	return t.Backup.List(ctx, prefix)
}

func (t *Tiered) Delete(ctx context.Context, key string) error {
	if err := t.Local.Delete(ctx, key); err != nil {
		return err
	}
	return t.Backup.Delete(ctx, key)
}

// Restore copies every object under prefix that the local store is missing,
// so a replacement node is warm before it serves queries. It returns how
// many objects it copied.
func (t *Tiered) Restore(ctx context.Context, prefix string) (int, error) {
	keys, err := t.Backup.List(ctx, prefix)
	if err != nil {
		return 0, err
	}
	copied := 0
	for _, key := range keys {
		if _, err := t.Local.GetRange(ctx, key, 0, 0); err == nil {
			continue
		} else if !errors.Is(err, ErrNotFound) {
			return copied, err
		}
		if err := t.fill(ctx, key); err != nil {
			return copied, err
		}
		copied++
	}
	return copied, nil
}
