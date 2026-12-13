package etcd

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// watchDeadline bounds how long a subscription test waits for an event before
// deciding one is not coming.
const watchDeadline = 20 * time.Second

// collectEvents consumes a subscription until it has n events or the deadline
// passes, and returns what arrived.
func collectEvents(t *testing.T, seq func(context.Context) (<-chan iqkvs.Event, func() error), n int) []iqkvs.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), watchDeadline)
	defer cancel()

	events, wait := seq(ctx)
	got := make([]iqkvs.Event, 0, n)
	for len(got) < n {
		select {
		case e, ok := <-events:
			if !ok {
				cancel()
				_ = wait()
				return got
			}
			got = append(got, e)
		case <-ctx.Done():
			_ = wait()
			return got
		}
	}
	cancel()
	_ = wait()
	return got
}

// subscribe adapts a store's watch to the channel shape the helper above wants.
func subscribe(store *Store, o iqkvs.WatchOptions) func(context.Context) (<-chan iqkvs.Event, func() error) {
	return func(ctx context.Context) (<-chan iqkvs.Event, func() error) {
		return iqkvs.WatchChan(ctx, store.Watch(ctx, o), 64)
	}
}

// TestWatchDeliversChanges decides the mapping's watch half: a subscription from
// a revision, carrying the new value and the previous one.
func TestWatchDeliversChanges(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "k", []byte("one")); err != nil {
		t.Fatal(err)
	}

	done := make(chan []iqkvs.Event, 1)
	go func() {
		done <- collectEvents(t, subscribe(store, iqkvs.WatchOptions{WithValues: true, PrevValue: true}), 2)
	}()
	// The subscription has to be running before the writes, and there is no
	// portable signal that it is, so the writes are retried until an event
	// arrives rather than sent once into a race.
	time.Sleep(200 * time.Millisecond)
	if err := store.Set(ctx, "k", []byte("two")); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}

	events := <-done
	if len(events) != 2 {
		t.Fatalf("the subscription delivered %d events, want two: %+v", len(events), events)
	}
	if events[0].Type != iqkvs.EventPut || events[0].Key != "k" || string(events[0].Value) != "two" {
		t.Errorf("the first event is %+v", events[0])
	}
	if string(events[0].Prev) != "one" {
		t.Errorf("the first event carried the previous value %q, want \"one\"", events[0].Prev)
	}
	if events[1].Type != iqkvs.EventDelete || events[1].Key != "k" {
		t.Errorf("the second event is %+v", events[1])
	}
	if events[0].Version.IsZero() || events[1].Version.IsZero() {
		t.Error("an event carried no version, so a subscription cannot be resumed from it")
	}
}

// TestWatchResumesFromAVersion decides the property the revisioned tier is
// about: a subscription resumed from a version delivers everything between the
// two and nothing twice.
func TestWatchResumesFromAVersion(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "k", []byte("zero")); err != nil {
		t.Fatal(err)
	}
	vv, found, err := store.GetVersioned(ctx, "k")
	if err != nil || !found {
		t.Fatalf("reading the version to resume from: found=%v err=%v", found, err)
	}

	// Everything below happens while nobody is watching, which is the point:
	// the subscription is started afterwards and must still see all of it.
	for _, value := range []string{"one", "two", "three"} {
		if err := store.Set(ctx, "k", []byte(value)); err != nil {
			t.Fatal(err)
		}
	}

	events := collectEvents(t, subscribe(store, iqkvs.WatchOptions{
		FromVersion: vv.Version,
		WithValues:  true,
	}), 3)
	if len(events) != 3 {
		t.Fatalf("a resumption delivered %d events, want three: %+v", len(events), events)
	}
	for i, want := range []string{"one", "two", "three"} {
		if string(events[i].Value) != want {
			t.Errorf("event %d carried %q, want %q", i, events[i].Value, want)
		}
	}
	// The version resumed from is one the caller has already seen, so its own
	// event must not arrive again.
	if string(events[0].Value) == "zero" {
		t.Error("a resumption delivered the change it was resumed from a second time")
	}
}

// TestWatchReportsCompactionAsItsOwnEvent decides section 35's answer rather
// than section 7's, which is a choice between two sentences of the
// design and is recorded as one in the mapping document.
func TestWatchReportsCompactionAsItsOwnEvent(t *testing.T) {
	t.Parallel()
	store := newOwnHarness(t).open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "k", []byte("zero")); err != nil {
		t.Fatal(err)
	}
	vv, _, err := store.GetVersioned(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}

	for _, value := range []string{"one", "two", "three"} {
		if err := store.Set(ctx, "k", []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	head, err := store.Client().Get(ctx, store.native("k"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Client().Compact(ctx, head.Header.Revision); err != nil {
		t.Fatalf("compacting: %v", err)
	}

	events := collectEvents(t, subscribe(store, iqkvs.WatchOptions{FromVersion: vv.Version}), 1)
	if len(events) != 1 {
		t.Fatalf("a resumption from a compacted revision delivered %d events, want one: %+v", len(events), events)
	}
	if events[0].Type != iqkvs.EventResyncRequired {
		t.Errorf("a compaction arrived as %v, want a resynchronisation", events[0].Type)
	}
	if !events[0].Compacted {
		t.Error("the resynchronisation event does not say the history was discarded, which is the field that tells a consumer why")
	}
	if events[0].Type == iqkvs.EventReset {
		t.Error("the compaction arrived as a reset, which is section 7's answer rather than section 35's")
	}
}

// TestWatchIsScopedAndFiltered decides that a subscription sees this store's
// keyspace and, where the caller named keys, only those.
func TestWatchIsScopedAndFiltered(t *testing.T) {
	t.Parallel()
	h := newHarness()
	store := h.open(t)
	other := h.open(t)
	ctx := t.Context()

	done := make(chan []iqkvs.Event, 1)
	go func() {
		done <- collectEvents(t, subscribe(store, iqkvs.WatchOptions{Keys: []string{"wanted"}}), 1)
	}()
	time.Sleep(200 * time.Millisecond)

	if err := other.Set(ctx, "wanted", []byte("somebody else's")); err != nil {
		t.Fatal(err)
	}
	if err := store.Set(ctx, "ignored", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := store.Set(ctx, "wanted", []byte("v")); err != nil {
		t.Fatal(err)
	}

	events := <-done
	if len(events) != 1 || events[0].Key != "wanted" {
		t.Fatalf("the subscription delivered %+v, want one event for the key it named", events)
	}
}

// TestWatchStopsWhenTheConsumerDoes decides that breaking out of the sequence
// ends the stream rather than leaving it running.
//
// The goroutine half of it is decided by the leak check in close_test.go; this
// is the half that says the iteration returns at all.
func TestWatchStopsWhenTheConsumerDoes(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for range store.Watch(ctx, iqkvs.WatchOptions{}) {
			return
		}
	}()
	time.Sleep(200 * time.Millisecond)
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	case <-time.After(watchDeadline):
		t.Fatal("a consumer that stopped iterating left the subscription running")
	}
}

// TestWatchRefusesAForeignVersion decides that a resumption point from another
// store is refused rather than read as a revision of this one.
func TestWatchRefusesAForeignVersion(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)

	var gotErr error
	for _, err := range store.Watch(t.Context(), iqkvs.WatchOptions{
		FromVersion: iqkvs.Version{Driver: "somebody-else", Token: []byte("xxxxxxxx")},
	}) {
		if err != nil {
			gotErr = err
		}
	}
	if !errors.Is(gotErr, iqkvs.ErrInvalidVersion) {
		t.Errorf("a foreign resumption point returned %v", gotErr)
	}
}

// FuzzEtcd_WatchMapping drives the translation from a cluster's event to a
// portable one over shapes a running cluster would take a long time to produce.
//
// The seeds are the ones the plan names: a compacted revision, and the two
// event types beside it.
func FuzzEtcd_WatchMapping(f *testing.F) {
	f.Add(true, false, int64(7), "k", "v", "p", true, true)
	f.Add(false, true, int64(0), "k", "", "", false, false)
	f.Add(false, false, int64(0), "k", "v", "", true, false)
	f.Add(false, false, int64(0), "", "", "", false, true)

	f.Fuzz(func(t *testing.T, canceled, deleted bool, compactRevision int64, key, value, prev string, withValues, prevValue bool) {
		if compactRevision < 0 {
			t.Skip()
		}
		store := &Store{cfg: driverutil.KeepConfig(Config{Prefix: "/p/"})}
		o := iqkvs.WatchOptions{WithValues: withValues, PrevValue: prevValue}

		if canceled {
			// The cancelled path is what turns a compaction into an event and
			// anything else into an error, and neither may panic.
			resp := watchResponseFor(compactRevision)
			delivered := false
			store.deliver(resp, o, func(iqkvs.Event, error) bool { delivered = true; return true })
			if compactRevision > 0 && !delivered {
				t.Fatal("a cancelled subscription with a compacted revision delivered nothing")
			}
			return
		}

		event, ok := store.event(eventFor(deleted, "/p/"+key, value, prev), o)
		if !ok {
			t.Fatalf("an event inside the store's scope was filtered out: key=%q", key)
		}
		if event.Key != key {
			t.Fatalf("the event's key is %q, want %q", event.Key, key)
		}
		switch {
		case deleted && event.Type != iqkvs.EventDelete:
			t.Fatalf("a deletion arrived as %v", event.Type)
		case !deleted && event.Type != iqkvs.EventPut:
			t.Fatalf("a write arrived as %v", event.Type)
		case !withValues && len(event.Value) != 0:
			t.Fatal("a subscription that asked for no values was given one")
		case !prevValue && len(event.Prev) != 0:
			t.Fatal("a subscription that asked for no previous value was given one")
		}
	})
}

// eventFor builds one cluster event, for the fuzz target.
func eventFor(deleted bool, key, value, prev string) *clientv3.Event {
	kv := &mvccpb.KeyValue{Key: []byte(key), Value: []byte(value), ModRevision: 3}
	ev := &clientv3.Event{Kv: kv, Type: mvccpb.PUT}
	if deleted {
		ev.Type = mvccpb.DELETE
		kv.Value = nil
	}
	if prev != "" {
		ev.PrevKv = &mvccpb.KeyValue{Key: []byte(key), Value: []byte(prev)}
	}
	return ev
}

// watchResponseFor builds a cancelled watch response, for the fuzz target.
func watchResponseFor(compactRevision int64) clientv3.WatchResponse {
	return clientv3.WatchResponse{Canceled: true, CompactRevision: compactRevision}
}

// TestClosingAStoreEndsItsWatchesOverALentClient decides what Close does to a
// subscription when there is no client of the store's own to take it down
// with: the watch ends with ErrClosed, its stream and goroutines go, and the
// client the caller lent still works.
func TestClosingAStoreEndsItsWatchesOverALentClient(t *testing.T) {
	client := rawClient(t, []string{shared.Endpoint()})
	prefix := uniquePrefix()
	s, err := New(t.Context(), client, Config{Prefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Put(t.Context(), prefix+"dial", ""); err != nil {
		t.Fatal(err)
	}
	streams := func() int {
		buf := make([]byte, 16<<20)
		return strings.Count(string(buf[:runtime.Stack(buf, true)]), "clientv3.(*watchGrpcStream).run(")
	}
	before := streams()

	started, ended := make(chan struct{}), make(chan error, 1)
	go func() {
		last := errors.New("the watch ended without an error")
		first := true
		for _, err := range s.Watch(t.Context(), iqkvs.WatchOptions{}) {
			if err != nil {
				last = err
				continue
			}
			if first {
				first = false
				close(started)
			}
		}
		ended <- last
	}()
	deadline := time.Now().Add(10 * time.Second)
	for running := false; !running; {
		if time.Now().After(deadline) {
			t.Fatal("the watch reported no event for ten seconds of writes")
		}
		if err := s.Set(t.Context(), "k", nil); err != nil {
			t.Fatal(err)
		}
		select {
		case <-started:
			running = true
		case <-time.After(20 * time.Millisecond):
		}
	}

	late := s.Watch(t.Context(), iqkvs.WatchOptions{})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-ended:
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("the watch ended with %v, want ErrClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the watch outlived the store it came from")
	}
	for _, err := range late {
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("a watch made before Close and started after it returned %v", err)
		}
	}
	if _, err := client.Put(t.Context(), prefix+"after", ""); err != nil {
		t.Errorf("the lent client stopped working: %v", err)
	}
	after := streams()
	for ; after > before && time.Now().Before(deadline); after = streams() {
		time.Sleep(20 * time.Millisecond)
	}
	if after > before {
		t.Errorf("%d watch streams were left running", after-before)
	}
}
