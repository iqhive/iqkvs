package apilab

// criterion 21: where instrumentation attaches, and what the attachment costs.
//
// Two shapes are on the table and only one of them exists in Go source. A
// wrapper sits in front of a store and observes what passes through it, which
// is what this library ships; a hook point sits inside a driver and is consulted
// on every operation, which is candidate (b) of the instrumentation attachment and is in the
// design, in that record's candidate list, and nowhere else. So the arm
// has to be written before it can be measured, and where it is written decides
// what the record may claim.
//
// It is written here rather than on memory.Config, for a reason that is worth
// stating plainly: a real hook field on the engine would ship candidate (b)
// before the measurement had decided whether it should, which is backwards. A
// build-tagged variant of the engine is the other obvious route and is
// disqualified by the harness's own rule, which is that this machine compares
// alternatives only inside one interleaved run; two builds are two runs. What is
// left is this package, which exists for exactly this and which four decision
// records already rest on.
//
// The cost of that choice is stated here and repeated in the record: the
// criterion names the memory engine's get path and this is a stand-in for it.
// The internals are the same plain map behind a mutex every other prototype
// here uses, so a difference between two arms is a difference between the two
// attachments; what it is not is the memory engine's own get path, whose
// inlining and escape analysis are its own.

// Hook is the interface candidate (b) would put inside a driver.
//
// Three scalars and no value: a hook that received the value would make every
// operation's bytes reachable from something the compiler cannot see into, which
// is a different and much larger cost than the one this decision is about.
type Hook interface {
	Observed(op, key string, bytes int)
}

// Counting is a hook that adds up what it is told.
//
// It counts rather than doing nothing, because a hook whose body is empty is one
// the compiler may delete along with the call to it, and an arm measuring a call
// that was not made is worse than no arm.
type Counting struct{ n int }

// Observed records one operation.
func (c *Counting) Observed(_, _ string, bytes int) { c.n += bytes }

// Direct is the same work reached without an interface, for the isolated
// comparison.
//
// It is a method on the same type doing the same thing, so the difference
// between calling this and calling Observed through a Hook is the interface and
// nothing else.
func (c *Counting) Direct(bytes int) { c.n += bytes }

// Total is what the hook counted, so that a benchmark can keep the work alive.
func (c *Counting) Total() int { return c.n }

// Hooked is candidate (b): a store with a hook point on its get path.
//
// The nil check is the shape a driver would ship, because the hook is nil by
// default and the default must cost as little as possible. What the measurement
// asks is whether the check alone is free and whether the call through a
// non-nil hook is.
type Hooked struct {
	f    *Fixture
	hook Hook
}

// NewHooked returns a store with the given hook, which may be nil.
func NewHooked(f *Fixture, hook Hook) *Hooked { return &Hooked{f: f, hook: hook} }

// Get reads a key and tells the hook, where there is one.
func (h *Hooked) Get(key string) ([]byte, bool) {
	v, ok := h.f.ReadCopy(key)
	if h.hook != nil {
		h.hook.Observed("get", key, len(v))
	}
	return v, ok
}

// Getter is the interface a wrapper holds its store through.
//
// A wrapper cannot hold a concrete type, because the whole point of a wrapper is
// that it goes in front of whatever a caller has. That indirect call is part of
// what candidate (a) costs and is why the wrapper arm is not simply the hook arm
// with the branch moved.
type Getter interface {
	Get(key string) ([]byte, bool)
}

// Wrapping is candidate (a): instrumentation in front of the store rather than
// inside it.
type Wrapping struct {
	inner Getter
	hook  Hook
}

// NewWrapping returns a wrapper around inner.
func NewWrapping(inner Getter, hook Hook) *Wrapping {
	return &Wrapping{inner: inner, hook: hook}
}

// Get reads through the store underneath and tells the hook.
func (w *Wrapping) Get(key string) ([]byte, bool) {
	v, ok := w.inner.Get(key)
	if w.hook != nil {
		w.hook.Observed("get", key, len(v))
	}
	return v, ok
}
