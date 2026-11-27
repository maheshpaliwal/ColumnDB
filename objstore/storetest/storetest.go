// Package storetest holds the behaviour every objstore.Store must share.
package storetest

import (
	"context"
	"errors"
	"slices"
	"testing"

	"coldb/objstore"
)

// Conformance checks st against the Store contract. st must start empty.
func Conformance(t *testing.T, st objstore.Store) {
	t.Helper()
	ctx := context.Background()
	if _, _, err := st.Get(ctx, "a/x"); !errors.Is(err, objstore.ErrNotFound) {
		t.Errorf("missing key: %v", err)
	}
	if _, err := st.GetRange(ctx, "a/x", 0, 1); !errors.Is(err, objstore.ErrNotFound) {
		t.Errorf("missing key range: %v", err)
	}
	if _, err := st.GetRange(ctx, "a/x", 0, 0); !errors.Is(err, objstore.ErrNotFound) {
		t.Errorf("missing key, zero-length range: %v", err)
	}
	e1, err := st.PutIfMatch(ctx, "a/x", []byte("hello world"), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutIfMatch(ctx, "a/x", []byte("again"), ""); !errors.Is(err, objstore.ErrPrecondition) {
		t.Errorf("create over existing: %v", err)
	}
	if _, err := st.PutIfMatch(ctx, "a/x", []byte("v2"), `"stale"`); !errors.Is(err, objstore.ErrPrecondition) {
		t.Errorf("stale etag: %v", err)
	}
	if _, err := st.PutIfMatch(ctx, "a/new", []byte("v"), `"some-etag"`); !errors.Is(err, objstore.ErrPrecondition) {
		t.Errorf("etag on missing key: %v", err)
	}
	data, etag, err := st.Get(ctx, "a/x")
	if err != nil || string(data) != "hello world" || etag != e1 {
		t.Errorf("get: %q %q (want etag %q) %v", data, etag, e1, err)
	}
	if b, err := st.GetRange(ctx, "a/x", 6, 5); err != nil || string(b) != "world" {
		t.Errorf("range: %q %v", b, err)
	}
	if b, err := st.GetRange(ctx, "a/x", 6, 100); err != nil || string(b) != "world" {
		t.Errorf("range past end: %q %v", b, err)
	}
	if b, err := st.GetRange(ctx, "a/x", 0, 0); err != nil || len(b) != 0 {
		t.Errorf("zero-length range: %q %v", b, err)
	}
	if b, err := st.GetRange(ctx, "a/x", 500, 10); err != nil || len(b) != 0 {
		t.Errorf("range starting past end: %q %v", b, err)
	}
	e2, err := st.PutIfMatch(ctx, "a/x", []byte("v2"), e1)
	if err != nil {
		t.Errorf("matching etag: %v", err)
	}
	if _, err := st.PutIfMatch(ctx, "a/x", []byte("v3"), e1); !errors.Is(err, objstore.ErrPrecondition) {
		t.Errorf("reusing an old etag: %v", err)
	}
	if data, etag, err := st.Get(ctx, "a/x"); err != nil || string(data) != "v2" || etag != e2 {
		t.Errorf("after conditional update: %q %q (want etag %q) %v", data, etag, e2, err)
	}
	st.Put(ctx, "a/y", []byte("1"))
	st.Put(ctx, "b/z", []byte("2"))
	if keys, err := st.List(ctx, "a/"); err != nil || !slices.Equal(keys, []string{"a/x", "a/y"}) {
		t.Errorf("list: %v %v", keys, err)
	}
	if err := st.Delete(ctx, "a/y"); err != nil {
		t.Error(err)
	}
	if err := st.Delete(ctx, "a/y"); err != nil {
		t.Errorf("deleting a missing key: %v", err)
	}
	if keys, _ := st.List(ctx, ""); !slices.Equal(keys, []string{"a/x", "b/z"}) {
		t.Errorf("list after delete: %v", keys)
	}
}
