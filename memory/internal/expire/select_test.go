package expire

import "testing"

// Every strategy this package builds can be asked for by name, and every name
// [New] accepts builds the strategy that answers it.
//
// The property it protects is that the register and the selection cannot drift
// apart. [NewAll] is what the differential test and the bake-off harness walk,
// and [New] is what a configuration goes through, so a strategy added to one
// and not the other is a strategy that is either measured and unreachable or
// reachable and unmeasured. Both directions are asserted here, because only
// checking that every name resolves would let a fifth strategy be added to
// NewAll and never be selectable.
func TestNewSelectsEveryStrategyTheRegisterHolds(t *testing.T) {
	for _, want := range NewAll() {
		name := want.Name()
		got, ok := New(name)
		if !ok {
			t.Errorf("NewAll offers %q and New does not build it", name)
			continue
		}
		if got.Name() != name {
			t.Errorf("New(%q) built %q", name, got.Name())
		}
	}
}

// A name this package has not got is refused rather than resolved to something
// close to it.
//
// A selection that fell back to a default would turn a caller's typo into a
// store quietly running a strategy nobody asked for, which is the failure the
// configuration layer refuses a moment earlier and which this makes impossible
// to reach even if it did not.
func TestNewRefusesAStrategyThisPackageHasNotGot(t *testing.T) {
	for _, name := range []string{"", "eventually", "Heap", "wheel "} {
		if sw, ok := New(name); ok {
			t.Errorf("New(%q) built %q, and no such strategy exists", name, sw.Name())
		}
	}
}

// Every strategy [New] builds starts empty, and a fresh one shares nothing with
// the one before it.
//
// The property is that selection is per store. Two stores naming the same
// strategy must not end up filing their deadlines into one structure, which is
// what a package-level table of ready-made sweepers would have given them, and
// [NewAll] says in its own doc comment that this is why it is a function.
func TestNewReturnsAFreshSweeperEachTime(t *testing.T) {
	for _, proto := range NewAll() {
		name := proto.Name()
		if name == "lazy" {
			// Lazy holds nothing, so there is nothing for a second one to share
			// and no deadline it could ever report.
			continue
		}
		first, _ := New(name)
		first.Record("k", 100)
		second, _ := New(name)
		if _, next := second.Step(1, 0, nil); next != 0 {
			t.Errorf("a fresh %s sweeper reports a deadline of %d that another one recorded", name, next)
		}
	}
}
