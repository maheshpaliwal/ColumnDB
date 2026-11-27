// Package objstore is the only storage the database has: an S3-shaped object
// store. Everything (data, stats, manifests) lives behind this interface.
package objstore

import (
	"context"
	"errors"
)

var (
	ErrNotFound     = errors.New("objstore: not found")
	ErrPrecondition = errors.New("objstore: precondition failed")
)

// Store is the subset of S3 the database relies on. Returned byte slices are
// read-only for the caller.
type Store interface {
	// Get returns the object and its ETag.
	Get(ctx context.Context, key string) (data []byte, etag string, err error)
	// GetRange returns n bytes starting at off (an S3 ranged GET).
	GetRange(ctx context.Context, key string, off, n int64) ([]byte, error)
	// Put writes unconditionally and returns the new ETag.
	Put(ctx context.Context, key string, data []byte) (etag string, err error)
	// PutIfMatch writes only if the object's current ETag equals etag. An
	// empty etag means "only if the object does not exist" (If-None-Match: *).
	// It returns ErrPrecondition when the condition fails.
	PutIfMatch(ctx context.Context, key string, data []byte, etag string) (newETag string, err error)
	List(ctx context.Context, prefix string) ([]string, error)
	Delete(ctx context.Context, key string) error
}
