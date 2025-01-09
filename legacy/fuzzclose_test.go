package legacy_test

import (
	"runtime"
	"testing"
	"time"
)

// Repeated programs must release their stores. An expiry can start
// background goroutines even for an absent key, so replaying one input
// cannot detect resource accumulation across a worker's lifetime.
func TestFuzzLegacyAdapterClosesEveryStore(t *testing.T) {
	programs := [][]byte{
		// An expiry on a key that is there, and one on a key that is not,
		// which starts the store's goroutines just the same.
		{opSave, 0, 0, opExpire, 0, 0, opLoad, 0, 0},
		{opExpire, 3, 0, opExists, 3, 0},
		// Scan-only programs exercise the path without expiry workers.
		[]byte("&00&00>00&00"),
	}
	const runs = 300
	// A goroutine that Close has stopped may still be counted for a moment
	// after Close returns, and the runtime and the testing package have a few
	// of their own that come and go; neither is a store left running.
	const slack = 8

	before := runtime.NumGoroutine()
	for i := range runs {
		runAdapterProgram(t, programs[i%len(programs)])
	}

	left := runtime.NumGoroutine() - before
	for deadline := time.Now().Add(5 * time.Second); left > slack && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
		left = runtime.NumGoroutine() - before
	}
	if left > slack {
		t.Fatalf("%d programs left %d goroutines running: the body is not closing the store it opens", runs, left)
	}
}
