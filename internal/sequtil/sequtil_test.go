package sequtil_test

import (
	"runtime"
	"testing"

	"github.com/iqhive/iqkvs/internal/sequtil"
)

func TestUnusedProducerNeverStarts(t *testing.T) {
	started := false
	next, stop := sequtil.Pull2(func(yield func(int, string) bool) { started = true })
	stop()
	stop()
	if _, _, ok := next(); ok {
		t.Fatal("stopped producer yielded")
	}
	if started {
		t.Fatal("unused producer started")
	}
}

func TestPairsAndCompletion(t *testing.T) {
	next, stop := sequtil.Pull2(func(yield func(int, string) bool) {
		if !yield(7, "first") {
			return
		}
		yield(11, "second")
	})
	defer stop()
	for _, want := range []struct {
		k int
		v string
	}{{7, "first"}, {11, "second"}} {
		k, v, ok := next()
		if !ok || k != want.k || v != want.v {
			t.Fatalf("pair=(%d,%s,%v), want (%d,%s,true)", k, v, ok, want.k, want.v)
		}
	}
	if k, v, ok := next(); ok || k != 0 || v != "" {
		t.Fatal("completed producer did not return zero values")
	}
	if _, _, ok := next(); ok {
		t.Fatal("completed producer restarted")
	}
}

func TestStopWaitsForCleanup(t *testing.T) {
	cleaned := false
	next, stop := sequtil.Pull2(func(yield func(int, string) bool) {
		defer func() { cleaned = true }()
		if yield(1, "one") {
			t.Error("stop asked for another value")
		}
	})
	next()
	stop()
	if !cleaned {
		t.Fatal("stop returned before cleanup")
	}
}

func TestProducerPanicReachesCaller(t *testing.T) {
	next, stop := sequtil.Pull2(func(yield func(int, string) bool) { panic("producer failed") })
	defer stop()
	defer func() {
		if value := recover(); value != "producer failed" {
			t.Errorf("panic=%v", value)
		}
	}()
	next()
	t.Error("producer panic was swallowed")
}

func TestProducerGoexitReachesCaller(t *testing.T) {
	done := make(chan struct{})
	returned := false
	go func() {
		defer close(done)
		next, stop := sequtil.Pull2(func(yield func(int, string) bool) { runtime.Goexit() })
		defer stop()
		next()
		returned = true
	}()
	<-done
	if returned {
		t.Fatal("next returned after producer Goexit")
	}
}

func TestSingleValues(t *testing.T) {
	next, stop := sequtil.Pull(func(yield func(int) bool) { yield(42) })
	defer stop()
	if value, ok := next(); !ok || value != 42 {
		t.Fatalf("got %d,%v", value, ok)
	}
	if _, ok := next(); ok {
		t.Fatal("unexpected extra value")
	}
}
