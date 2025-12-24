package redis

import (
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// notifying makes the in-process server publish keyspace notifications for the
// commands that change a key.
//
// miniredis keeps a keyspace and publishes nothing when it changes, so without
// this the only way to drive a subscription is to publish by hand, and a test
// that publishes what it expects to receive decides only the decoding. With it
// a write made through the store arrives at a subscriber the way it would from
// a server with notify-keyspace-events on, which is what the conformance
// suite's watch cases need to run at all.
//
// It is a double and what it decides is this driver's half of the exchange. It
// publishes for the command rather than for its effect, so a delete of a key
// that was never there publishes a deletion that a real server would not, and
// it publishes before the command is applied rather than after, so a subscriber
// that reads the key the instant an event arrives can see the value from before
// the write. Which commands a real server publishes, and in what order, is
// decided by the pinned servers and recorded as owed in the mapping document.
func (h *harness) notifying(tb testing.TB) {
	tb.Helper()
	h.server.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
		h.publishFor(strings.ToUpper(cmd), args)
		return false
	})
	tb.Cleanup(func() { h.server.Server().SetPreHook(nil) })
}

// publishFor publishes the notification one command would produce.
func (h *harness) publishFor(cmd string, args []string) {
	if len(args) == 0 {
		return
	}
	send := func(key, event string) { h.server.Publish("__keyspace@0__:"+key, event) }
	switch cmd {
	case "SET", "SETEX", "PSETEX", "SETRANGE", "GETSET", "APPEND":
		send(args[0], watchEventSet)
	case "INCRBY", "INCRBYFLOAT", "DECRBY":
		send(args[0], "incrby")
	case "GETDEL":
		send(args[0], "getdel")
	case "DEL", "UNLINK":
		for _, key := range args {
			send(key, watchEventDel)
		}
	case "MSET":
		for i := 0; i+1 < len(args); i += 2 {
			send(args[i], watchEventSet)
		}
	}
}

// TestWatchingConformance runs the portable contract over the store with a
// subscription on it.
//
// It is the same suite the store from Open passes, over a store whose
// descriptor claims one more capability, so the suite asks one more thing of
// it. That is the point: this driver is the first in the tree whose descriptor
// sends the suite down its best-effort watch branch, and a branch nothing has
// ever run is a branch nobody knows the state of.
func TestWatchingConformance(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	h.notifying(t)
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		tb.Helper()
		h.server.FlushAll()
		return h.openWatching(tb)
	}, kvtest.WithClock(clock{server: h.server}))
}

// TestTheContractThisStoreGivesTheSuite states the four branches this driver is
// the first to send the toolkit down.
//
// Each of them is a fact about this backend that the suite has to be told,
// because a suite that assumed otherwise would fail a correct store: an
// enumeration may yield a key twice and may miss one that was there throughout,
// the server may discard a value nobody deleted, and a subscription may lose
// events. They are asserted here rather than left to be inferred from a passing
// run, because a contract that quietly lost one of them would make the suite
// stricter than this store can be and the failure would look like a defect in
// the driver.
func TestTheContractThisStoreGivesTheSuite(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store := h.openWatching(t)
	contract := kvtest.ContractOf(store.Descriptor())

	if !contract.MayDuplicate {
		t.Error("the suite is told this enumeration never yields a key twice, and SCAN's cursor does")
	}
	if !contract.MayMiss {
		t.Error("the suite is told this enumeration never misses a key, and a cluster's does")
	}
	if !contract.MayEvict {
		t.Error("the suite is told nothing disappears on its own, and maxmemory-policy decides that")
	}
	if contract.WatchComplete {
		t.Error("the suite is told this feed misses nothing, and publish and subscribe is fire and forget")
	}
	if !store.Descriptor().Capabilities.Has(iqkvs.CapWatch) {
		t.Error("the suite is not told there is a watch at all, so its watch cases do not run")
	}
}

// TestAWriteThroughTheStoreArrivesAsAnEvent is the whole feed driven end to
// end.
//
// Everything else about the watch is decided by publishing a notification and
// reading what came out, which decides the decoding and not the path. This is
// the path: a caller writes through the store, the server publishes what that
// command produces, the subscription this driver established receives it and
// the caller reads an event about the key they wrote.
func TestAWriteThroughTheStoreArrivesAsAnEvent(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	h.notifying(t)
	store := h.openWatching(t)
	ctx := t.Context()
	sub := watchInBackground(t, store, iqkvs.WatchOptions{Prefix: "seen:", WithValues: true})

	// The subscription is established asynchronously, so the write is repeated
	// until one of them arrives rather than being made once and waited for.
	// A single write races the subscription, and a best-effort feed is entitled
	// to miss it.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if err := store.Set(ctx, "seen:key", []byte("written")); err != nil {
			t.Fatalf("writing: %v", err)
		}
		select {
		case event := <-sub.events:
			if event.Type != iqkvs.EventPut || event.Key != "seen:key" {
				t.Fatalf("the subscription delivered %+v", event)
			}
			if string(event.Value) != "written" {
				t.Errorf("the event carried %q", event.Value)
			}
			if metrics := store.WatchMetrics(); metrics.Delivered == 0 {
				t.Error("the store counted no delivered event")
			}
			return
		case err := <-sub.errs:
			t.Fatalf("the subscription failed: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("no write reached the subscription within five seconds")
		}
	}
}

// TestARemovalThroughTheStoreArrivesAsADeletion is the same path for the
// command the other event class carries.
//
// It is a separate case because the two classes are separately configurable at
// the server: an operator who turned on the string class and not the generic
// one has a feed that says when a key appears and never when it goes, which is
// a note in the descriptor and is worth having a test for the ordinary
// configuration where both arrive.
func TestARemovalThroughTheStoreArrivesAsADeletion(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	h.notifying(t)
	store := h.openWatching(t)
	ctx := t.Context()
	sub := watchInBackground(t, store, iqkvs.WatchOptions{Prefix: "gone:"})

	deadline := time.Now().Add(5 * time.Second)
	for {
		if err := store.Delete(ctx, "gone:key"); err != nil {
			t.Fatalf("removing: %v", err)
		}
		select {
		case event := <-sub.events:
			if event.Type != iqkvs.EventDelete || event.Key != "gone:key" {
				t.Fatalf("the subscription delivered %+v", event)
			}
			return
		case err := <-sub.errs:
			t.Fatalf("the subscription failed: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("no removal reached the subscription within five seconds")
		}
	}
}
