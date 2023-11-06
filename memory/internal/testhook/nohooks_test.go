//go:build !iqkvs_testhooks

package testhook_test

import (
	"testing"
	"time"
	"unsafe"

	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// TestDefaultBuildHasNoHooks protects the promise that lets a table call At on
// its hottest path: without the tag the hooks are not merely inert, they are
// absent. Enabled says so to anything that reads it, and the types have no
// fields, so a hook can hold no state to slow a lookup down and a stray
// Barrier value in production code costs nothing.
func TestDefaultBuildHasNoHooks(t *testing.T) {
	if testhook.Enabled {
		t.Error("Enabled is true in a build without the iqkvs_testhooks tag")
	}
	if got := unsafe.Sizeof(testhook.Barrier{}); got != 0 {
		t.Errorf("unsafe.Sizeof(Barrier{}) = %d, want 0: the no-op barrier must hold no state", got)
	}
	if got := unsafe.Sizeof(testhook.FailAlloc{}); got != 0 {
		t.Errorf("unsafe.Sizeof(FailAlloc{}) = %d, want 0: the no-op hook must hold no state", got)
	}
}

// TestAtAllocatesNothing protects the cost of a hook call in a shipped binary.
// A table calls At unconditionally, so the default build has to pay nothing for
// it: no allocation, and no escaping site name. An allocation here would appear
// in the allocation gates of every engine that adopts a hook, far from its
// cause.
func TestAtAllocatesNothing(t *testing.T) {
	if got := testing.AllocsPerRun(1000, func() {
		testhook.At("rm.publish")
	}); got != 0 {
		t.Errorf("At allocated %v objects per call, want 0", got)
	}

	// Installing the hooks is what a test does, not what a table does, but a
	// test built without the tag by accident must not pay for it either.
	if got := testing.AllocsPerRun(1000, func() {
		b := testhook.NewBarrier("rm.publish")
		b.Wait(1)
		b.Release()
		b.Close()
		f := testhook.NewFailAlloc("rm.grow", 1)
		_ = testhook.AllocFails("rm.grow")
		f.Close()
	}); got != 0 {
		t.Errorf("a full hook lifecycle allocated %v objects, want 0", got)
	}
}

// TestNoOpHooksReturnImmediately protects against a no-op implementation that
// waits for an arrival that this build can never produce. Wait would then hang
// the whole test binary, and the deadline that eventually killed it would blame
// whichever test happened to be running. The bound is grossly generous because
// the calls are empty function bodies: anything at all near it is a hang, not a
// slow machine.
func TestNoOpHooksReturnImmediately(t *testing.T) {
	done := make(chan struct{})
	go func() {
		defer close(done)

		testhook.At("rm.publish")

		b := testhook.NewBarrier("rm.publish")
		defer b.Close()
		b.Wait(1)
		if got := b.Arrived(); got != 0 {
			t.Errorf("Arrived() = %d without the tag, want 0: nothing can reach a site here", got)
		}
		b.Release()

		f := testhook.NewFailAlloc("rm.grow", 1)
		defer f.Close()
		if testhook.AllocFails("rm.grow") {
			t.Error("AllocFails is true without the tag: a hook affected a default build")
		}
		if got := f.Fired(); got != 0 {
			t.Errorf("Fired() = %d without the tag, want 0", got)
		}
	}()

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("a no-op hook blocked; without the tag every call must return at once")
	}
}
