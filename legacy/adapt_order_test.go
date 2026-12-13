package legacy_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/legacy"
	"github.com/iqhive/iqkvs/memory"
)

// hookedStore calls before ahead of each Set, outside any lock, and after once
// the value is stored and before Set returns.
type hookedStore struct {
	*memory.Balanced
	before, after func(key, value string)
	fail          func(value string) error
	mu            sync.Mutex
	written       []string
}

func (h *hookedStore) Set(ctx context.Context, key string, value []byte) error {
	if h.before != nil {
		h.before(key, string(value))
	}
	if h.fail != nil {
		if err := h.fail(string(value)); err != nil {
			return err
		}
	}
	if err := h.Balanced.Set(ctx, key, value); err != nil {
		return err
	}
	h.mu.Lock()
	h.written = append(h.written, key+"="+string(value))
	h.mu.Unlock()
	if h.after != nil {
		h.after(key, string(value))
	}
	return nil
}

// stalledSave runs body in a synctest bubble with the deferred save k=v1 being
// written by another goroutine, whose write does not finish until release is
// called. A wait that nothing ends fails the test as a deadlock.
func stalledSave(t *testing.T, body func(t *testing.T, g legacy.GenericKVStore, store *hookedStore, release func() error)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		store := &hookedStore{Balanced: memory.NewBalanced(memory.Config{})}
		defer func() {
			if err := store.Close(); err != nil {
				t.Errorf("closing the store: %v", err)
			}
		}()
		store.before = func(key, value string) {
			if key == "k" && value == "v1" {
				<-gate
			}
		}
		g := legacy.Adapt(store, legacy.WithAtomicExpire())
		if err := g.StorageSave("k", []byte("v1")); err != nil {
			t.Fatal(err)
		}
		flushed := make(chan error, 1)
		go func() {
			_, err := g.StorageExists("unrelated")
			flushed <- err
		}()
		synctest.Wait()
		body(t, g, store, func() error {
			close(gate)
			err := <-flushed
			synctest.Wait()
			return err
		})
	})
}

func assertLoads(t *testing.T, g legacy.GenericKVStore, key, want string) {
	t.Helper()
	if got, err := g.StorageLoad(key); err != nil || string(got) != want {
		t.Errorf("%s reads %q, %v, want %q", key, got, err, want)
	}
}

func TestDeferredSavesOfAKeyLandInOrder(t *testing.T) {
	t.Run("ALaterSaveLandsAfterAnEarlierOne", func(t *testing.T) {
		stalledSave(t, func(t *testing.T, g legacy.GenericKVStore, _ *hookedStore, release func() error) {
			assertLoads(t, g, "k", "v1")
			if err := g.StorageSave("k", []byte("v3")); err != nil {
				t.Fatal(err)
			}
			assertLoads(t, g, "k", "v3")
			if found, err := g.StorageExists("k"); err != nil || !found {
				t.Errorf("a key being written is reported as found=%v, %v", found, err)
			}
			if err := release(); err != nil {
				t.Fatal(err)
			}
			assertLoads(t, g, "k", "v3")
		})
	})

	t.Run("AnotherKeyIsNotHeldUp", func(t *testing.T) {
		stalledSave(t, func(t *testing.T, g legacy.GenericKVStore, _ *hookedStore, release func() error) {
			for _, save := range [][2]string{{"k", "v2"}, {"j", "w"}, {"k", "v3"}} {
				if err := g.StorageSave(save[0], []byte(save[1])); err != nil {
					t.Fatal(err)
				}
			}
			assertLoads(t, g, "j", "w")
			if err := g.StorageDelete("j"); err != nil {
				t.Fatal(err)
			}
			if err := release(); err != nil {
				t.Fatal(err)
			}
			assertLoads(t, g, "k", "v3")
		})
	})

	// Each of these has to come after the save that is still being written, and
	// an expiry after the one it takes with it too.
	for name, c := range map[string]struct {
		save string
		call func(legacy.GenericKVStore) error
		want string
		gone bool
	}{
		"Expire":         {call: func(g legacy.GenericKVStore) error { return g.StorageExpire("k", 60) }, want: "v1"},
		"SaveAndExpire":  {save: "v3", call: func(g legacy.GenericKVStore) error { return g.StorageExpire("k", 60) }, want: "v3"},
		"Delete":         {call: func(g legacy.GenericKVStore) error { return g.StorageDelete("k") }, gone: true},
		"SaveThenDelete": {save: "v3", call: func(g legacy.GenericKVStore) error { return g.StorageDelete("k") }, gone: true},
	} {
		t.Run(name, func(t *testing.T) {
			stalledSave(t, func(t *testing.T, g legacy.GenericKVStore, store *hookedStore, release func() error) {
				called := make(chan error, 1)
				go func() {
					if c.save != "" {
						if err := g.StorageSave("k", []byte(c.save)); err != nil {
							called <- err
							return
						}
					}
					called <- c.call(g)
				}()
				synctest.Wait()
				if err := release(); err != nil {
					t.Fatal(err)
				}
				if err := <-called; err != nil {
					t.Fatal(err)
				}

				value, found, err := store.Get(t.Context(), "k")
				if err != nil || found == c.gone || string(value) != c.want {
					t.Fatalf("the store holds %q found=%v err=%v, want %q", value, found, err, c.want)
				}
				if c.gone {
					return
				}
				info, err := store.Expiration(t.Context(), "k")
				if err != nil || info.State != iqkvs.ExpirationScheduled {
					t.Errorf("the key has no expiry: state %v err=%v", info.State, err)
				}
			})
		})
	}

	t.Run("TheCallThatWritesASaveReportsItsError", func(t *testing.T) {
		stalledSave(t, func(t *testing.T, g legacy.GenericKVStore, store *hookedStore, release func() error) {
			refused := errors.New("refused")
			store.fail = func(value string) error {
				if value == "v3" {
					return refused
				}
				return nil
			}
			if err := g.StorageSave("k", []byte("v3")); err != nil {
				t.Fatal(err)
			}
			if _, err := g.StorageExists("unrelated"); err != nil {
				t.Errorf("the call that handed the save over reported %v", err)
			}
			if err := release(); !errors.Is(err, refused) {
				t.Errorf("the call that wrote the save reported %v", err)
			}
			assertLoads(t, g, "k", "v1")
		})
	})
}

// A store may tell a hook about a write before the write returns, and the hook
// may use the adapter. A lock held across the write would never be released.
func TestAHookInsideADeferredSaveCanUseTheAdapter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &hookedStore{Balanced: memory.NewBalanced(memory.Config{})}
		defer func() {
			if err := store.Close(); err != nil {
				t.Errorf("closing the store: %v", err)
			}
		}()
		g := legacy.Adapt(store, legacy.WithAtomicExpire())
		ran := false
		store.after = func(key, _ string) {
			if key != "k" || ran {
				return
			}
			ran = true
			assertLoads(t, g, "k", "v1")
			if err := g.StorageSave("k", []byte("v2")); err != nil {
				t.Error(err)
			}
			if err := g.StorageSave("index", []byte("k")); err != nil {
				t.Error(err)
			}
			if err := g.StorageExpire("index", 60); err != nil {
				t.Error(err)
			}
			if err := g.StorageDelete("other"); err != nil {
				t.Error(err)
			}
			if _, err := g.StoragePrefixScan(""); err != nil {
				t.Error(err)
			}
			if !g.Ready() {
				t.Error("the adapter is not ready")
			}
		}
		if err := g.StorageSave("k", []byte("v1")); err != nil {
			t.Fatal(err)
		}
		assertLoads(t, g, "k", "v2")
		if !ran {
			t.Error("the hook did not run, so this proves nothing")
		}
		assertLoads(t, g, "index", "k")
	})
}

// A caller that recovers from a store's panic must still be able to delete the
// key the store was writing.
func TestAPanicInADeferredSaveGivesUpTheKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &hookedStore{Balanced: memory.NewBalanced(memory.Config{})}
		defer func() {
			if err := store.Close(); err != nil {
				t.Errorf("closing the store: %v", err)
			}
		}()
		store.before = func(_, value string) {
			if value == "v1" {
				panic("the store failed")
			}
		}
		g := legacy.Adapt(store, legacy.WithAtomicExpire())
		if err := g.StorageSave("k", []byte("v1")); err != nil {
			t.Fatal(err)
		}
		func() {
			defer func() {
				if recover() == nil {
					t.Error("the store did not panic, so this proves nothing")
				}
			}()
			_, _ = g.StorageExists("unrelated")
		}()
		if err := g.StorageDelete("k"); err != nil {
			t.Error(err)
		}
	})
}

// Two saves deferred at once share one slot, and neither may replace the other
// unwritten.
func TestConcurrentDeferredSavesAreAllWritten(t *testing.T) {
	store := &hookedStore{Balanced: memory.NewBalanced(memory.Config{})}
	defer func() {
		if err := store.Close(); err != nil {
			t.Errorf("closing the store: %v", err)
		}
	}()
	// A flush that takes a moment is what lets the saves meet at the slot.
	store.before = func(string, string) { time.Sleep(10 * time.Microsecond) }
	g := legacy.Adapt(store, legacy.WithAtomicExpire())

	const savers, saves = 8, 200
	key := func(saver, n int) string { return string(rune('a'+saver)) + string(rune('A'+n)) }
	var wg sync.WaitGroup
	for saver := range savers {
		wg.Go(func() {
			for n := range saves {
				if err := g.StorageSave(key(saver, n), []byte("v")); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	lost := 0
	for saver := range savers {
		for n := range saves {
			if _, err := g.StorageLoad(key(saver, n)); err != nil {
				lost++
			}
		}
	}
	if lost > 0 {
		t.Errorf("%d of %d saves were never written", lost, savers*saves)
	}
}
