package nats_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/nats"
)

// Buckets allow direct gets by default, and any replica answers one, from
// before a write that has returned if it is behind. What this store reads has
// to come from the leader, so no read may ask for one.
func TestReadsAreTheLeaders(t *testing.T) {
	e := server_(t)
	s := open(t)
	ctx := t.Context()
	if err := s.Set(ctx, "k", []byte("1")); err != nil {
		t.Fatal(err)
	}
	var direct, leader atomic.Int64
	for subject, n := range map[string]*atomic.Int64{"$JS.API.DIRECT.GET.>": &direct, "$JS.API.STREAM.MSG.GET.>": &leader} {
		sub, err := e.conn.Subscribe(subject, func(*natsgo.Msg) { n.Add(1) })
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sub.Unsubscribe() }()
	}
	if err := e.conn.Flush(); err != nil {
		t.Fatal(err)
	}

	_, _, err := s.Get(ctx, "k")
	v, _, verr := s.GetVersioned(ctx, "k")
	swapped, _, serr := s.CompareAndSwap(ctx, "k", v.Version, []byte("2"), iqkvs.WriteOptions{})
	_, ierr := s.Increment(ctx, "k", 1, 0)
	if err := errors.Join(err, verr, serr, ierr); err != nil || !swapped {
		t.Fatalf("swapped %v, %v", swapped, err)
	}
	for _, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true}) {
		if err != nil {
			t.Fatal(err)
		}
	}
	const reads = 5
	for deadline := time.Now().Add(5 * time.Second); leader.Load() < reads && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	if direct.Load() != 0 || leader.Load() != reads {
		t.Errorf("%d reads were direct gets and %d went to the leader, want 0 and %d", direct.Load(), leader.Load(), reads)
	}
}

// A consumer that falls behind a bucket of one message per key misses the
// messages that were superseded before they reached it, a deletion among
// them, and is told how many.
func TestAWatchReportsWhatItMissed(t *testing.T) {
	s := open(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var delivered, dropped uint64
	lags := 0
	go func() {
		defer close(done)
		for ev, err := range s.Watch(ctx, iqkvs.WatchOptions{WithValues: true}) {
			switch {
			case err != nil:
				t.Errorf("the watch ended with %v", err)
				return
			case ev.Type == iqkvs.EventLagged:
				lags++
				dropped += ev.Dropped
				continue
			}
			delivered++
			if delivered == 1 {
				close(started)
				<-release
			}
			if ev.Key == "end" {
				return
			}
		}
	}()
	set := func(key string, value []byte) {
		t.Helper()
		if err := s.Set(ctx, key, value); err != nil {
			t.Fatal(err)
		}
	}
	var writes uint64
	for running := false; !running; {
		set("first", nil)
		writes++
		select {
		case <-started:
			running = true
		case <-time.After(20 * time.Millisecond):
		}
	}
	// The first writes may precede the subscription, which owes them to
	// nobody, so what is counted starts at the first event.
	behind := writes

	// More entries than the client library buffers, so that its callback
	// blocks, and then more bytes than the server sends ahead of a reader
	// that has stopped answering.
	for i := range 400 {
		set(fmt.Sprint("fill", i), nil)
	}
	big := make([]byte, 512<<10)
	for range 100 {
		set("k", big)
	}
	if err := s.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	set("k", nil)
	set("end", nil)
	writes += 503
	close(release)
	<-done

	if lags == 0 {
		t.Fatalf("%d of %d changes were delivered and no loss was reported", delivered, writes)
	}
	if got := delivered + dropped; got > writes || got < writes-behind+1 {
		t.Errorf("delivered %d and reported %d missed, of %d writes", delivered, dropped, writes)
	}
}

// A watch that keeps up is told of no loss when messages it has already had
// are superseded, expire, or are purged.
func TestAWatchThatKeepsUpHasNoLag(t *testing.T) {
	s := open(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	events := make(chan iqkvs.Event)
	// The watch is over before the store closes, which would end it with an
	// error this test takes for a failure.
	defer func() {
		cancel()
		for range events {
		}
	}()
	go func() {
		defer close(events)
		for ev, err := range s.Watch(ctx, iqkvs.WatchOptions{}) {
			if err != nil {
				t.Errorf("the watch ended with %v", err)
				return
			}
			select {
			case events <- ev:
			case <-ctx.Done():
				return
			}
		}
	}()
	next := func() iqkvs.Event {
		t.Helper()
		select {
		case ev, ok := <-events:
			if ok {
				return ev
			}
		case <-ctx.Done():
		}
		t.Fatal("the watch ended")
		return iqkvs.Event{}
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for subscribed := false; !subscribed; {
		must(s.Set(ctx, "warm", nil))
		select {
		case ev := <-events:
			subscribed = true
			if ev.Type != iqkvs.EventPut {
				t.Fatalf("the first event is %v", ev.Type)
			}
		case <-time.After(20 * time.Millisecond):
		}
	}
	// What the loop above wrote before its first event arrived is still on
	// its way, and the key below marks its end.
	must(s.Set(ctx, "ready", nil))
	for next().Key != "ready" {
	}

	for i, step := range []struct {
		do   func() error
		want iqkvs.EventType
	}{
		{func() error { return s.Set(ctx, "k", []byte("1")) }, iqkvs.EventPut},
		{func() error { return s.Set(ctx, "k", []byte("2")) }, iqkvs.EventPut},
		{func() error { return s.Delete(ctx, "k") }, iqkvs.EventDelete},
		{func() error { return s.Set(ctx, "k", []byte("3")) }, iqkvs.EventPut},
		{func() error { return s.KeyValue().Purge(ctx, "aw") }, iqkvs.EventDelete},
		{func() error {
			// Removes the purge's own marker, which leaves no message behind.
			if err := s.KeyValue().PurgeDeletes(ctx, jetstream.DeleteMarkersOlderThan(-1)); err != nil {
				return err
			}
			return s.Set(ctx, "k", []byte("4"))
		}, iqkvs.EventPut},
		{func() error {
			// The server refuses it, so it must not take a sequence.
			_, err := s.Create(ctx, "k", nil, iqkvs.WriteOptions{})
			return errors.Join(err, s.SetTTL(ctx, "k", []byte("5"), time.Second))
		}, iqkvs.EventPut},
		{func() error { return nil }, iqkvs.EventDelete}, // the expiry's marker
	} {
		must(step.do())
		if ev := next(); ev.Type != step.want {
			t.Fatalf("step %d arrived as %v (%d dropped), want %v", i, ev.Type, ev.Dropped, step.want)
		}
	}
}

// Close ends a store's watches, whichever way they are waiting, over a
// connection it does not close, and leaves none of their goroutines.
func TestClosingAWatchingStoreEndsItsWatches(t *testing.T) {
	e := server_(t)
	bucket := e.bucket(t)
	writer, err := nats.Open(t.Context(), nats.Config{Conn: e.conn, Bucket: bucket})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	before := subscriptionGoroutines()

	s, err := nats.Open(t.Context(), nats.Config{Conn: e.conn, Bucket: bucket})
	if err != nil {
		t.Fatal(err)
	}
	// One watch is idle in its select when Close comes, and the other is in
	// its consumer's hands with more waiting than the client library buffers,
	// so its callback is blocked too.
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	ended := make(chan error, 1)
	for _, hold := range []bool{false, true} {
		go func() {
			first := true
			last := errors.New("the watch ended without an error")
			for _, err := range s.Watch(t.Context(), iqkvs.WatchOptions{}) {
				if err != nil {
					last = err
					continue
				}
				if first {
					first = false
					started <- struct{}{}
					if hold {
						<-release
					}
				}
			}
			ended <- last
		}()
	}
	for running := 0; running < 2; {
		if err := writer.Set(t.Context(), "k", nil); err != nil {
			t.Fatal(err)
		}
		select {
		case <-started:
			running++
		case <-time.After(20 * time.Millisecond):
		}
	}
	for i := range 600 {
		if err := writer.Set(t.Context(), fmt.Sprint("k", i), nil); err != nil {
			t.Fatal(err)
		}
	}
	late := s.Watch(t.Context(), iqkvs.WatchOptions{})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	close(release)
	for range 2 {
		select {
		case err := <-ended:
			if !errors.Is(err, iqkvs.ErrClosed) {
				t.Errorf("a watch ended with %v, want ErrClosed", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a watch outlived the store it came from")
		}
	}
	if err := firstErr(late); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("a watch made before Close and started after it returned %v", err)
	}
	if err := writer.Set(t.Context(), "after", nil); err != nil {
		t.Errorf("the lent connection stopped working: %v", err)
	}
	noMoreThan(t, before)
}

// A limited listing leaves most of a large bucket's keys unread, and nothing
// waiting to hand them over. The limit is past the client library's buffers,
// which are then full or filling when the listing stops, and one listing in a
// few is enough to strand a goroutine, so the test makes many.
func TestALimitedListingLeavesNoGoroutine(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	for i := range 3000 {
		if err := s.Set(ctx, fmt.Sprint("k", i), nil); err != nil {
			t.Fatal(err)
		}
	}
	const limit = 1000
	before := subscriptionGoroutines()
	for range 40 {
		n := 0
		for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Limit: limit}) {
			if err != nil {
				t.Fatal(err)
			}
			n++
		}
		if n != limit {
			t.Errorf("a listing limited to %d keys gave %d", limit, n)
		}
	}
	noMoreThan(t, before)
}

// subscriptionGoroutines counts the goroutines the client library runs a
// callback subscription or a key listing on. The process's whole count would
// include the server's, which come and go with its consumers.
func subscriptionGoroutines() int {
	buf := make([]byte, 16<<20)
	stacks := string(buf[:runtime.Stack(buf, true)])
	return strings.Count(stacks, "(*Conn).waitForMsgs(") + strings.Count(stacks, "(*kvs).ListKeys.func")
}

func noMoreThan(t *testing.T, before int) {
	t.Helper()
	after := subscriptionGoroutines()
	for deadline := time.Now().Add(5 * time.Second); after > before && time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
		after = subscriptionGoroutines()
	}
	if after > before {
		t.Errorf("%d of the client library's goroutines were left running", after-before)
	}
}
