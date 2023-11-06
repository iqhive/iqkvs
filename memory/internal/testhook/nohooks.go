//go:build !iqkvs_testhooks

package testhook

// Enabled reports whether the hooks in this package do anything. A test that
// only makes sense when a schedule can be forced should skip itself when this
// is false, rather than pass without having tested anything.
const Enabled = false

// At blocks the calling goroutine at the named site while a barrier is
// installed there, and returns at once otherwise.
//
// No barrier can be installed in this build, so it returns at once always. The
// body is empty and the argument is not read, so the compiler inlines the call
// away and the site name is the only trace left in the binary.
func At(site string) {}

// AllocFails reports whether the allocation at the named site must be treated
// as having failed.
//
// No hook can be installed in this build, so it is constantly false and the
// caller's out-of-memory branch folds away with it.
func AllocFails(site string) bool { return false }

// Barrier blocks a goroutine at a named point until a test releases it, so
// that a test can place two goroutines at a chosen interleaving instead of
// running them a million times and hoping.
//
// In this build it holds no state and blocks nothing. It has no fields, so it
// occupies no memory and a pointer to one costs no allocation, which is what a
// test in this package asserts.
type Barrier struct{}

// NewBarrier installs a barrier at the named site and returns it. Close
// withdraws it, and the caller should defer that so a failed assertion cannot
// leave a goroutine parked for the rest of the run.
//
// This build installs nothing, and unlike the hooked build it cannot detect a
// second barrier on the same site, because it does not know about the first.
func NewBarrier(site string) *Barrier { return &Barrier{} }

// Wait blocks until n goroutines have reached the barrier's site, which is how
// a test knows the goroutine it is racing against is parked and not merely
// slow.
//
// Nothing can arrive in this build, so it returns immediately rather than
// waiting for an arrival that will never happen. A test that relies on the
// ordering must therefore check Enabled and skip.
func (b *Barrier) Wait(n int) {}

// Arrived reports how many goroutines have reached the site so far, which is
// none in this build.
func (b *Barrier) Arrived() int { return 0 }

// Release unblocks every goroutine parked at the site and lets later arrivals
// straight through.
func (b *Barrier) Release() {}

// Close withdraws the barrier and releases anyone still parked at it. It is
// safe to call more than once, and safe to call on a barrier nothing ever
// reached, so a test can defer it unconditionally.
func (b *Barrier) Close() {}

// FailAlloc makes a named allocation site fail, so that the code path taken
// when memory runs out is exercised rather than assumed.
//
// In this build it fails nothing and, like [Barrier], has no fields.
type FailAlloc struct{}

// NewFailAlloc installs a hook that fails the next n allocations at the named
// site. A negative n fails every allocation there until Close.
//
// This build installs nothing, so no allocation fails however n is set.
func NewFailAlloc(site string, n int) *FailAlloc { return &FailAlloc{} }

// Fired reports how many allocations this hook has failed, which is none in
// this build.
func (f *FailAlloc) Fired() int { return 0 }

// Close withdraws the hook. It is safe to call more than once, so a test can
// defer it unconditionally.
func (f *FailAlloc) Close() {}
