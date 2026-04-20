package sqlite_test

import (
	"sync"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestEachInMemoryStoreHasADatabaseOfItsOwn: Config.Memory opens a database
// private to the store. Two open at once share nothing; closing one, which
// deletes its database, leaves the other's whole, connections it opens
// afterwards included; and one opened after another closed starts empty.
func TestEachInMemoryStoreHasADatabaseOfItsOwn(t *testing.T) {
	ctx := t.Context()
	a, b := openMemory(t, kvtest.NewClock()), openMemory(t, kvtest.NewClock())
	if err := a.Set(ctx, "k", []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, found, err := b.Get(ctx, "k"); err != nil || found {
		t.Errorf("a second in-memory store sees the first's key: found=%v err=%v", found, err)
	}
	if err := b.Set(ctx, "k", []byte("b")); err != nil {
		t.Fatal(err)
	}
	if v, _, err := a.Get(ctx, "k"); err != nil || string(v) != "a" {
		t.Errorf("the first in-memory store reads %q, %v after the second wrote", v, err)
	}
	if d := iqkvs.Inspect(a); d.Durability != iqkvs.ProcessLocal {
		t.Errorf("an in-memory store publishes durability %v", d.Durability)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	// Reads at once make the second store open every reader it may hold,
	// after the first's database was deleted.
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if v, found, err := b.Get(ctx, "k"); err != nil || !found || string(v) != "b" {
				t.Errorf("the second in-memory store, after the first closed, reads %q, %v, %v", v, found, err)
			}
		})
	}
	wg.Wait()
	c := openMemory(t, kvtest.NewClock())
	if _, found, err := c.Get(ctx, "k"); err != nil || found {
		t.Errorf("an in-memory store opened after another closed sees its key: found=%v err=%v", found, err)
	}
}
