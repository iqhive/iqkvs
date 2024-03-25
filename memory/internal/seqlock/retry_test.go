package seqlock

import (
	"runtime"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// setForTest writes a value the way the front end would, so that the tests
// below say what they are about rather than repeating an update callback.
func setForTest(t *testing.T, tbl *Table, key, value string) {
	t.Helper()
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

// The retry path is the price of the design, so it has to be exercised rather
// than assumed. This case holds a shard's write window open and shows that a
// read cannot get through it: the reader spins its whole allowance, gives up on
// the lock-free protocol, waits, and then returns the value the write left
// rather than the one it could have read half of.
//
// It matters because the alternative is a read that returns the state a writer
// was midway through producing, which no later read would ever agree with.
func TestAReadWaitsOutAWriteInProgressAndSeesItsResult(t *testing.T) {
	tbl := New(Config{Shards: 1})
	h := tbl.Hash("k")
	setForTest(t, tbl, "k", "old")

	s := tbl.shardFor(h)
	s.mu.Lock()
	s.begin()
	_, prev, present := s.currentLocked(h, "k")
	next := engine.Record{Val: "new"}
	s.applyLocked(h, "k", engine.ActionSet, prev, present, &next)

	got := make(chan engine.Record, 1)
	go func() {
		r, _ := tbl.Get(h, "k", 0)
		got <- r
	}()

	// The counter is odd, so every attempt the reader makes must fail. When it
	// has used its allowance and taken the fallback it can only be blocked on
	// the mutex this goroutine holds.
	for s.retriesOdd.Load() < optimisticAttempts || s.fallbacks.Load() == 0 {
		runtime.Gosched()
	}
	select {
	case r := <-got:
		t.Fatalf("a read returned %q from a shard whose write window was open", r.Val)
	default:
	}

	s.end()
	s.mu.Unlock()

	if r := <-got; r.Val != "new" {
		t.Errorf("the read returned %q, want the value the write it waited for left behind", r.Val)
	}
	if n := tbl.Retries(); n < optimisticAttempts {
		t.Errorf("the table reports %d retries, want at least the %d attempts the reader was allowed", n, optimisticAttempts)
	}
	if n := tbl.Fallbacks(); n != 1 {
		t.Errorf("%d reads fell back to the mutex, want exactly the one that could not make progress", n)
	}
}

// The other retry, and the one the counter exists for: a write that begins and
// ends entirely between a reader's two counter reads. Nothing the reader has in
// its hands is torn, because every field it loaded is a single word loaded
// atomically, but the fields may have come from either side of that write, so
// the combination is not a state the table was ever in. Rejecting it is the
// difference between this design and one that merely reads without a lock.
//
// The barrier is what makes it a test rather than a hope: without the hook the
// interleaving has to be waited for, and a test that waits for a schedule
// proves nothing on the run where it does not happen.
func TestAWriteBetweenTheTwoCounterReadsIsRejected(t *testing.T) {
	if !testhook.Enabled {
		t.Skip("needs -tags iqkvs_testhooks to place a whole write between the reader's two counter reads")
	}

	tbl := New(Config{Shards: 1})
	h := tbl.Hash("k")
	setForTest(t, tbl, "k", "old")

	b := testhook.NewBarrier("seqlock.read")
	defer b.Close()

	got := make(chan engine.Record, 1)
	go func() {
		r, _ := tbl.Get(h, "k", 0)
		got <- r
	}()

	// The reader has read the counter and the record, and has not yet read the
	// counter again.
	b.Wait(1)
	setForTest(t, tbl, "k", "new")
	b.Release()

	if r := <-got; r.Val != "new" {
		t.Errorf("the read returned %q, want the value written while it was reading", r.Val)
	}
	s := tbl.shardFor(h)
	if n := s.retriesChanged.Load(); n == 0 {
		t.Error("the read kept what it had gathered across a completed write, which the counter exists to prevent")
	}
	if n := s.retriesOdd.Load(); n != 0 {
		t.Errorf("%d attempts met an open window, but the write ran while the reader was parked outside one", n)
	}
}

// A rebuild replaces the array a reader may be walking. This case shows that a
// read straddling one is rejected rather than answered from the array that is
// being replaced, which is what keeps a key that was present throughout from
// going missing.
func TestARebuildBetweenTheTwoCounterReadsIsRejected(t *testing.T) {
	if !testhook.Enabled {
		t.Skip("needs -tags iqkvs_testhooks to place a rebuild between the reader's two counter reads")
	}

	tbl := New(Config{Shards: 1})
	h := tbl.Hash("k")
	setForTest(t, tbl, "k", "v")
	s := tbl.shardFor(h)
	before := s.tab.Load()

	b := testhook.NewBarrier("seqlock.read")
	defer b.Close()

	got := make(chan engine.Record, 1)
	ok := make(chan bool, 1)
	go func() {
		r, found := tbl.Get(h, "k", 0)
		got <- r
		ok <- found
	}()

	b.Wait(1)
	s.mu.Lock()
	s.ensureRoomLocked(int64(len(before.slots)))
	s.mu.Unlock()
	b.Release()

	if s.tab.Load() == before {
		t.Fatal("the array was not replaced, so this test did not exercise a rebuild")
	}
	if !<-ok {
		t.Error("a key present throughout a rebuild was reported absent")
	}
	if r := <-got; r.Val != "v" {
		t.Errorf("the read returned %q across a rebuild", r.Val)
	}
	if n := s.retriesChanged.Load(); n == 0 {
		t.Error("the read was answered from the array the rebuild replaced")
	}
}
