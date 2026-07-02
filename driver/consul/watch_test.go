package consul_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/consul/api"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/consul"
)

// TestClosingAWatchingStoreEndsItsWatches holds a running watch to the rule
// that an operation on a closed store is refused.
//
// A watch is a loop of blocking queries, each of which the agent holds until
// the prefix changes or WatchWait has passed. One that outlived Close would
// keep the connection its query holds, and dial another for every query after
// it, for as long as its context lived. So Close ends every watch with
// ErrClosed, and interrupts the query in flight rather than waiting for the
// agent to answer it: WatchWait here is far longer than the test waits, and
// nothing writes after Close, so a watch that ended in time was interrupted.
// Two watches run at once, whose queries overlap, beside reads that leave
// connections idle in the pool, and once the watches have ended the process
// holds no more descriptors than it did before the store was opened.
func TestClosingAWatchingStoreEndsItsWatches(t *testing.T) {
	addr := agent(t)
	prefix := fmt.Sprintf("iqkvs-test/%d/%d", os.Getpid(), prefixes.Add(1))

	// The writer's client keeps no connection between calls, so that the
	// descriptors counted below are the watched store's alone.
	ac := api.DefaultNonPooledConfig()
	ac.Address = addr
	lent, err := api.NewClient(ac)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	writer, err := consul.Open(t.Context(), consul.Config{Client: lent, Prefix: prefix, Consistent: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		_ = writer.Clear(context.Background())
		_ = writer.Close()
	})

	before, counted := settledDescriptors()
	s, err := consul.Open(t.Context(), consul.Config{Address: addr, Prefix: prefix, WatchWait: 5 * time.Minute})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	// The watches' context is the test's, which is not cancelled until the
	// test has returned: while it runs, only Close can end them.
	const watches = 2
	var wg sync.WaitGroup
	started := make([]chan struct{}, watches)
	ended := make([]error, watches)
	for i := range watches {
		started[i] = make(chan struct{})
		wg.Go(func() {
			var once sync.Once
			ended[i] = errors.New("the watch ended without an error")
			for _, err := range s.Watch(t.Context(), iqkvs.WatchOptions{}) {
				if err != nil {
					ended[i] = err
					return
				}
				once.Do(func() { close(started[i]) })
			}
		})
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	// A write made before a watch's first listing is part of that listing and
	// no event, so the writer writes until every watch has reported one.
	deadline := time.Now().Add(10 * time.Second)
	for i := 0; ; i++ {
		if err := writer.Set(t.Context(), "k", fmt.Appendf(nil, "v%d", i)); err != nil {
			t.Fatalf("Set: %v", err)
		}
		if running(started, 200*time.Millisecond) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the watches reported no event for ten seconds of writes")
		}
	}
	// Each watch asks its next blocking query as soon as its event is taken.
	time.Sleep(100 * time.Millisecond)
	// Reads made while the watches' queries hold their connections dial
	// connections of their own, which they leave idle in the pool.
	var reads sync.WaitGroup
	for range 4 {
		reads.Go(func() {
			if _, _, err := s.Get(t.Context(), "k"); err != nil {
				t.Errorf("Get: %v", err)
			}
		})
	}
	reads.Wait()
	// Created before Close and iterated after it.
	late := s.Watch(t.Context(), iqkvs.WatchOptions{})

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a watch outlived the store it came from")
	}
	for i, err := range ended {
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("watch %d ended with %v, not ErrClosed", i, err)
		}
	}

	for name, seq := range map[string]iter.Seq2[iqkvs.Event, error]{
		"a watch made before Close and started after it": late,
		"a watch made after Close":                       s.Watch(t.Context(), iqkvs.WatchOptions{}),
	} {
		first := make(chan error, 1)
		go func() {
			for _, err := range seq {
				first <- err
				return
			}
			first <- errors.New("the watch ended without an error")
		}()
		select {
		case err := <-first:
			if !errors.Is(err, iqkvs.ErrClosed) {
				t.Errorf("%s reported %v, not ErrClosed", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s did not end", name)
		}
	}

	if !counted {
		t.Log("this platform publishes no descriptor count, so what the store left open is not counted")
		return
	}
	after := before
	for range 200 {
		if after, _ = descriptors(); after <= before {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if after > before {
		t.Errorf("the closed store left %d descriptors open", after-before)
	}
}

// running reports whether every watch has reported an event within wait.
func running(started []chan struct{}, wait time.Duration) bool {
	timeout := time.After(wait)
	for _, ch := range started {
		select {
		case <-ch:
		case <-timeout:
			return false
		}
	}
	return true
}

// settledDescriptors is the least count descriptors reads over 200
// milliseconds. A client that keeps no connection between calls closes a
// call's connection on a goroutine of its own, which can still be running
// after the call has returned, so a single count taken just after a call can
// include that connection, and a baseline taken that way would let a store
// that left one descriptor open pass.
func settledDescriptors() (int, bool) {
	least, counted := descriptors()
	if !counted {
		return 0, false
	}
	for range 40 {
		time.Sleep(5 * time.Millisecond)
		if n, _ := descriptors(); n < least {
			least = n
		}
	}
	return least, true
}

// descriptors counts the descriptors this process holds, where the platform
// publishes them.
func descriptors() (int, bool) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0, false
	}
	return len(entries), true
}
