// Package testhook lets a test choose an interleaving instead of hoping for
// one.
//
// # Run tests that use it with the tag
//
// A test that installs anything here must be built with the tag, or every hook
// is a no-op and the test proves nothing:
//
//	go test -race -count=1 -tags iqkvs_testhooks ./memory/...
//
// The tag is deliberately absent from the default build, and from the tag sets
// the release build matrix uses. A hook is a branch, a map lookup and a lock on
// a path whose whole purpose is to be fast, and a table's timing must not
// depend on whether someone left an instrumentation build enabled. Keeping the
// hooks behind a tag means the shipped code cannot be slowed, reordered or
// deadlocked by them, because the shipped code does not contain them: the
// no-hook implementations have empty bodies and zero-sized types, so the
// compiler deletes the call sites entirely.
//
// # How it is used
//
// A table calls the hook unconditionally, with no build tag and no branch of
// its own, at a point whose ordering matters:
//
//	func (t *table) publish(...) {
//		...
//		testhook.At("rm.publish")
//		t.shards[i].Store(next)
//	}
//
// and where an allocation may fail:
//
//	buf, err := grow(n)
//	if err != nil || testhook.AllocFails("rm.grow") {
//		return t.handleOOM()
//	}
//
// A site name is a free-form string. The convention is the table's register
// letter or short name, a dot, and the step: "rm.publish", "rm.grow",
// "striped.rehash".
//
// A test then installs a [Barrier] or a [FailAlloc] on the site it cares about,
// parks or fails the goroutine that reaches it, and asserts the outcome. Use
// [Enabled] to skip a test that would otherwise pass vacuously in a build
// without the tag.
package testhook
