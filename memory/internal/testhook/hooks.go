//go:build iqkvs_testhooks

package testhook

import "sync"

// Enabled reports whether the hooks in this package do anything. A test that
// only makes sense when a schedule can be forced should skip itself when this
// is false, rather than pass without having tested anything.
const Enabled = true

// hooks is the set of installed hooks, keyed by site name.
//
// A hook has to be reachable from a call that takes no arguments beyond its
// site name, because the whole point is that the table's code carries no
// plumbing for it, so the registry is process-wide. That is package-level
// mutable state, which this repository otherwise forbids, and the ban is right:
// state a caller cannot see makes behaviour depend on history. It is tolerable
// only here, in a file no default build compiles, and it exists nowhere else.
var hooks = struct { //nolint:gochecknoglobals // a registry reachable from At(site) cannot be anything else; this file is never in a default build.
	mu       sync.RWMutex
	barriers map[string]*Barrier
	allocs   map[string]*FailAlloc
}{
	barriers: make(map[string]*Barrier),
	allocs:   make(map[string]*FailAlloc),
}

// At blocks the calling goroutine at the named site while a barrier is
// installed there, and returns at once otherwise.
//
// The call is unconditional in the table's code: a site with no barrier costs
// one read lock and one failed map lookup in this build, and nothing at all in
// a build without the tag.
func At(site string) {
	hooks.mu.RLock()
	b := hooks.barriers[site]
	hooks.mu.RUnlock()
	if b == nil {
		return
	}
	b.arrive()
}

// AllocFails reports whether the allocation at the named site must be treated
// as having failed.
//
// The caller runs its out-of-memory path when this returns true. It is a
// separate call from the allocation itself so that the failure path can be
// exercised without a real allocator failure, which is otherwise unreachable in
// a test.
func AllocFails(site string) bool {
	hooks.mu.RLock()
	f := hooks.allocs[site]
	hooks.mu.RUnlock()
	if f == nil {
		return false
	}
	return f.fire()
}

// Barrier blocks a goroutine at a named point until a test releases it, so
// that a test can place two goroutines at a chosen interleaving instead of
// running them a million times and hoping.
type Barrier struct {
	// site is retained so that Close can withdraw this barrier and no other.
	site string

	mu   sync.Mutex
	wake *sync.Cond
	// arrived counts goroutines that have reached the site, including those
	// that passed through after Release, so that Wait can be told how many to
	// wait for rather than assuming one.
	arrived  int
	released bool
}

// NewBarrier installs a barrier at the named site and returns it. Close
// withdraws it, and the caller should defer that so a failed assertion cannot
// leave a goroutine parked for the rest of the run.
//
// Installing two barriers at one site panics: the second would silently take
// over the first one's goroutines, and a test built on that would be measuring
// the registry rather than the table.
func NewBarrier(site string) *Barrier {
	b := &Barrier{site: site}
	b.wake = sync.NewCond(&b.mu)

	hooks.mu.Lock()
	defer hooks.mu.Unlock()
	if _, dup := hooks.barriers[site]; dup {
		panic("testhook: a barrier is already installed at site " + site)
	}
	hooks.barriers[site] = b
	return b
}

// Wait blocks until n goroutines have reached the barrier's site, which is how
// a test knows the goroutine it is racing against is parked and not merely
// slow.
//
// It does not time out. A site that is never reached hangs the test until the
// go test deadline, which prints every goroutine's stack and so says exactly
// which one failed to arrive; a shorter timeout here would report less.
func (b *Barrier) Wait(n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for b.arrived < n {
		b.wake.Wait()
	}
}

// Arrived reports how many goroutines have reached the site so far. A test
// asserts on it to show that a goroutine really did take the path under
// examination, rather than returning early for some unrelated reason.
func (b *Barrier) Arrived() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.arrived
}

// Release unblocks every goroutine parked at the site and lets later arrivals
// straight through. The barrier stays installed, so Arrived keeps counting.
func (b *Barrier) Release() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.released = true
	b.wake.Broadcast()
}

// Close withdraws the barrier and releases anyone still parked at it. It is
// safe to call more than once, and safe to call on a barrier nothing ever
// reached, so a test can defer it unconditionally.
func (b *Barrier) Close() {
	hooks.mu.Lock()
	if hooks.barriers[b.site] == b {
		delete(hooks.barriers, b.site)
	}
	hooks.mu.Unlock()
	b.Release()
}

// arrive parks the calling goroutine until the barrier is released.
func (b *Barrier) arrive() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.arrived++
	// The test may be waiting for exactly this arrival, so it has to be woken
	// before this goroutine parks, not after it is released.
	b.wake.Broadcast()
	for !b.released {
		b.wake.Wait()
	}
}

// FailAlloc makes a named allocation site fail, so that the code path taken
// when memory runs out is exercised rather than assumed.
type FailAlloc struct {
	// site is retained so that Close can withdraw this hook and no other.
	site string

	mu sync.Mutex
	// remaining counts the failures still owed, and is negative for a hook that
	// fails every allocation until it is closed.
	remaining int
	fired     int
}

// NewFailAlloc installs a hook that fails the next n allocations at the named
// site. A negative n fails every allocation there until Close.
//
// A count rather than a flag, because the interesting failures are the second
// and third ones: a recovery path that allocates while unwinding is where the
// bug usually is, and a hook that fails everything can never reach it.
//
// Installing two hooks at one site panics, for the reason NewBarrier gives.
func NewFailAlloc(site string, n int) *FailAlloc {
	f := &FailAlloc{site: site, remaining: n}

	hooks.mu.Lock()
	defer hooks.mu.Unlock()
	if _, dup := hooks.allocs[site]; dup {
		panic("testhook: an allocation hook is already installed at site " + site)
	}
	hooks.allocs[site] = f
	return f
}

// Fired reports how many allocations this hook has failed. A test asserts on it
// to show the site was reached the number of times it expected, since a
// recovery path that is never entered also never fails.
func (f *FailAlloc) Fired() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fired
}

// Close withdraws the hook. It is safe to call more than once, so a test can
// defer it unconditionally.
func (f *FailAlloc) Close() {
	hooks.mu.Lock()
	defer hooks.mu.Unlock()
	if hooks.allocs[f.site] == f {
		delete(hooks.allocs, f.site)
	}
}

// fire reports whether this allocation must fail, and consumes one of the
// failures the hook still owes.
func (f *FailAlloc) fire() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.remaining == 0 {
		return false
	}
	if f.remaining > 0 {
		f.remaining--
	}
	f.fired++
	return true
}
