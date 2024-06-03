package namespace_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/namespace"
)

// A range inside a namespace is a range of the namespace's keys, whatever the
// store holds either side of it: the bounds are moved into the backend's
// keyspace with the prefix, and what comes back is the caller's keys again.
func TestARangeIsScannedWithinTheNamespace(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	// The model, because it enumerates in byte order and so answers a range
	// in order, which is what lets the answer be compared as a list.
	inner := kvtest.NewModel(kvtest.NewClock())
	t.Cleanup(func() { _ = inner.Close() })
	// Keys outside the namespace that sort between the namespace's own, so
	// that a range applied to the caller's keys rather than the stored ones
	// would find them.
	for _, k := range []string{"b", "c", "other/b", "tenant/zz"} {
		if err := inner.Set(ctx, k, []byte("outside")); err != nil {
			t.Fatal(err)
		}
	}
	ns := namespace.Prefix(inner, "tenant/")
	for _, k := range []string{"a", "b", "c", "d"} {
		if err := ns.Set(ctx, k, []byte("inside-"+k)); err != nil {
			t.Fatal(err)
		}
	}

	o := iqkvs.ScanOptions{Start: "b", End: "d", Unbounded: true, Values: true}
	var keys []string

	advance, finish := sequtil.Pull2(ns.Scan(ctx, o))
	defer finish()
	for {
		e, err, available := advance()
		if !available {
			break
		}

		if err != nil {
			t.Fatal(err)
		}
		if string(e.Value) != "inside-"+e.Key {
			t.Errorf("%s carries %q", e.Key, e.Value)
		}
		keys = append(keys, e.Key)

	}
	finish()

	if !slices.Equal(keys, []string{"b", "c"}) {
		t.Errorf("the range [b, d) of the namespace is %v", keys)
	}

	var names []string

	advance2, finish2 := sequtil.Pull2(ns.Keys(ctx, o))
	defer finish2()
	for {
		k, err, available2 := advance2()

		// A caller that stops early is not asked for more.
		if !available2 {
			break
		}

		if err != nil {
			t.Fatal(err)
		}
		names = append(names, k)
		break

	}
	finish2()

	if !slices.Equal(names, []string{"b"}) {
		t.Errorf("the first key of the range is %v", names)
	}
}

// A watch for named keys inside a namespace hears about those keys, under the
// caller's names, and not about the same names outside it.
func TestAWatchForNamedKeysStaysInTheNamespace(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	inner := memory.NewReadMostly(memory.Config{})
	t.Cleanup(func() { _ = inner.Close() })
	ns := namespace.Prefix(inner, "tenant/")

	events := make(chan iqkvs.Event)
	watchCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	go func() {

		advance3, finish3 := sequtil.Pull2(ns.Watch(watchCtx, iqkvs.WatchOptions{Keys: []string{"k"}}))
		defer finish3()
		for {
			e, err, available3 := advance3()
			if !available3 {
				break
			}

			if err != nil {
				return
			}
			select {
			case events <- e:
			case <-watchCtx.Done():
				return
			}

		}
		finish3(

		// Wait for the subscription by writing until the first event arrives.
		)

	}()

	deadline := time.After(5 * time.Second)
	for {
		if err := inner.Set(ctx, "k", []byte("outside")); err != nil {
			t.Fatal(err)
		}
		if err := ns.Set(ctx, "k", []byte("inside")); err != nil {
			t.Fatal(err)
		}
		select {
		case e := <-events:
			if e.Key != "k" || e.Type != iqkvs.EventPut {
				t.Fatalf("the watch delivered %+v", e)
			}
			return
		case <-time.After(20 * time.Millisecond):
		case <-deadline:
			t.Fatal("no event arrived for a key written inside the namespace")
		}
	}
}

// The store's own answers reach through the namespace, and a namespace that
// scopes nothing is refused rather than built.
func TestPingStatsAndTheRefusals(t *testing.T) {
	inner := memory.NewReadMostly(memory.Config{})
	t.Cleanup(func() { _ = inner.Close() })
	ns := namespace.Prefix(inner, "tenant/")
	if err := ns.Ping(testutil.CleanupContext(t)); err != nil {
		t.Errorf("Ping: %v", err)
	}
	if ns.Stats() != inner.Stats() {
		t.Error("Stats is not the store's own")
	}

	for name, build := range map[string]func(){
		"no store":     func() { namespace.Prefix(nil, "p/") },
		"empty prefix": func() { namespace.Prefix(inner, "") },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Prefix with %s did not panic", name)
				}
			}()
			build()
		}()
	}
}
