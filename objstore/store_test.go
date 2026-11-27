package objstore_test

import (
	"context"
	"testing"

	"coldb/objstore"
	"coldb/objstore/storetest"
)

func TestStores(t *testing.T) {
	dir := t.TempDir()
	fs, err := objstore.NewFS(dir)
	if err != nil {
		t.Fatal(err)
	}
	stores := map[string]objstore.Store{
		"mem":    objstore.NewMem(),
		"fs":     fs,
		"tiered": &objstore.Tiered{Local: objstore.NewMem(), Backup: objstore.NewMem()},
	}
	for name, st := range stores {
		t.Run(name, func(t *testing.T) { storetest.Conformance(t, st) })
	}

	// Data written through one FS is there for the next one (a restart),
	// and keys cannot escape the root.
	again, err := objstore.NewFS(dir)
	if err != nil {
		t.Fatalf("reopen the store: %v", err)
	}
	if data, _, err := again.Get(context.Background(), "a/x"); err != nil || string(data) != "v2" {
		t.Errorf("after reopen: %q %v", data, err)
	}
	if _, err := again.Put(context.Background(), "../escape", []byte("x")); err == nil {
		t.Error("key with .. was accepted")
	}
}
