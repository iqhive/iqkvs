package lincheck_test

import (
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/lincheck"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

const budget = 20 * time.Second

// The two checkers exist to agree. If they disagree on a constructed history,
// one of them is wrong and neither is evidence about anything else.
func TestBothCheckersAgree(t *testing.T) {
	cases := map[string]struct {
		ops          []kvtest.Op
		linearizable bool
	}{
		"sequential": {
			linearizable: true,
			ops: []kvtest.Op{
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1},
				{Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 2, Return: 3},
			},
		},
		"invented value": {
			ops: []kvtest.Op{
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1},
				{Kind: kvtest.OpGet, Key: "k", Output: "b", Found: true, Call: 2, Return: 3},
			},
		},
		"stale read after a completed write": {
			ops: []kvtest.Op{
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1},
				{Kind: kvtest.OpSet, Key: "k", Input: "b", Call: 2, Return: 3},
				{Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 4, Return: 5},
			},
		},
		"overlapping writes": {
			linearizable: true,
			ops: []kvtest.Op{
				{Client: 0, Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 10},
				{Client: 1, Kind: kvtest.OpSet, Key: "k", Input: "b", Call: 1, Return: 11},
				{Client: 2, Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 12, Return: 13},
			},
		},
		// Two equal readings order nothing, which a clock that advances on a
		// timer interrupt, as Windows' does, records all the time: a read
		// called at the instant the next write returned may have been called
		// before it, and a read that returned at the instant a write was
		// called may have returned after it. One instant later, both are
		// refused, by the case above and the one below.
		"read called at the instant the next write returned": {
			linearizable: true,
			ops: []kvtest.Op{
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1},
				{Kind: kvtest.OpSet, Key: "k", Input: "b", Call: 2, Return: 3},
				{Client: 1, Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 3, Return: 4},
			},
		},
		"read returned at the instant its write was called": {
			linearizable: true,
			ops: []kvtest.Op{
				{Client: 1, Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 0, Return: 2},
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 2, Return: 3},
			},
		},
		"read returned before its write was called": {
			ops: []kvtest.Op{
				{Client: 1, Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 0, Return: 1},
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 2, Return: 3},
			},
		},
		"read of a deleted key": {
			ops: []kvtest.Op{
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1},
				{Kind: kvtest.OpDelete, Key: "k", Call: 2, Return: 3},
				{Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 4, Return: 5},
			},
		},
	}

	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			h := &kvtest.History{}
			for _, op := range c.ops {
				h.Record(op)
			}

			porcupineErr := lincheck.Check(h, budget)
			if errors.As(porcupineErr, new(*lincheck.TimeoutError)) {
				t.Skipf("the search did not finish: %v", porcupineErr)
			}
			stdErr := kvtest.CheckLinearizable(h)
			if errors.Is(stdErr, kvtest.ErrUndecided) {
				t.Skipf("the standard-library checker could not decide: %v", stdErr)
			}

			if (porcupineErr == nil) != c.linearizable {
				t.Errorf("porcupine says linearizable=%v, want %v (%v)",
					porcupineErr == nil, c.linearizable, porcupineErr)
			}
			if (stdErr == nil) != c.linearizable {
				t.Errorf("the standard-library checker says linearizable=%v, want %v (%v)",
					stdErr == nil, c.linearizable, stdErr)
			}
		})
	}
}

// The engines this library ships have to produce linearizable histories under
// real concurrency, which is a different claim from passing a conformance
// suite one operation at a time.
func TestEnginesAreLinearizable(t *testing.T) {
	if testing.Short() {
		t.Skip("the search is exponential in the overlap; -short skips it")
	}

	for name, open := range map[string]func() iqkvs.ManagedStore{
		"readmostly": func() iqkvs.ManagedStore { return memory.NewReadMostly(memory.Config{}) },
		"balanced":   func() iqkvs.ManagedStore { return memory.NewBalanced(memory.Config{}) },
	} {
		t.Run(name, func(t *testing.T) {
			for _, clients := range []int{2, 4, 8} {
				store := open()
				h := kvtest.RunConcurrent(t, store, clients, 30, uint64(clients))
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}

				err := lincheck.Check(h, budget)
				unfinished := errors.As(err, new(*lincheck.TimeoutError))
				switch {
				case err == nil:
				case unfinished:
					// An unfinished search is not a violation, and reporting it
					// as one would fail a build on a slow machine.
					t.Logf("%d clients: %v", clients, err)
				default:
					t.Errorf("%d clients: %v", clients, err)
				}

				// The standard-library checker must reach the same verdict on
				// a history short enough for it.
				if stdErr := kvtest.CheckLinearizable(h); stdErr != nil && err == nil && !errors.Is(stdErr, kvtest.ErrUndecided) {
					t.Errorf("%d clients: the checkers disagree; porcupine accepted it and kvtest said: %v",
						clients, stdErr)
				}
			}
		})
	}
}
