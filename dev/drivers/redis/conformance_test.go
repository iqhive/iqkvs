package redisdrivers

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestOneConformanceTableDrivesBothDrivers is the first of the four agreements.
//
// Each driver runs the conformance suite in its own module too, and that is not
// the same thing. A suite invoked from two places is two lists that agree today,
// and the failure this exists to catch is a case added to one of them: a driver
// gains a check for a condition somebody found the hard way, the other driver
// never sees it, and the two go on claiming to be one store. Here there is one
// table and both drivers are rows in it, so a case is added once and both are
// held to it.
//
// The nestings are here for the same reason. A wrapper is where a difference
// between two stores most easily hides, because the wrapper answers for both
// and a caller sees only what it forwards.
//
// They come from [kvtest.Nestings] rather than being written out, and that is a
// correction. This table used to write three of them by hand and leave the
// typed one out, which is what happens every time the four are four subtests
// somebody adds: the item the driver report's fourth names is one item, a driver that
// passes three of them has not done it, and a missing one is invisible where
// each is a line of its own. One call cannot leave one out.
//
// [TestOneConformanceTableDrivesBothDriversAgainstEveryPinnedServer] is this
// same table against the servers in the compose file, where a caller meets the
// drivers. This one is what a pull request can afford and the one that decides
// the expiry cases, because the clock it is given moves the server.
func TestOneConformanceTableDrivesBothDrivers(t *testing.T) {
	h := newHarness(t)
	clocked := kvtest.WithClock(clock{server: h.server})

	for _, driver := range driverNames() {
		t.Run(driver, func(t *testing.T) {
			factory := h.factory(driver)

			// The unwrapped store first, and without the relaxation the
			// nestings need, so that the one descriptor a caller actually gets
			// is still held to saying exactly what it implements.
			t.Run("Plain", func(t *testing.T) {
				kvtest.Conformance(t, factory, clocked)
			})
			kvtest.Nestings(t, kvtest.Subject{Factory: factory, Conformance: nestingOptions(clocked)})
		})
	}
}

// nestingOptions are the options the four nestings are run with.
//
// [kvtest.AllowDeclaredUnsupported] used to be in them, for the typed nesting
// and for no other reason: the toolkit's typed wrapper is instantiated over
// []byte, so Clear and CompareAndSwap on it had the portable signatures
// whatever the store beneath offered, and the nesting then implemented
// capabilities its descriptor did not advertise. A typed store now withdraws
// from its feature set every interface the store beneath cannot serve, so the
// nesting no longer disagrees with itself and the option is gone. It relaxed
// two checks for every nesting it was given to, not only the typed one: that a
// store implements no more than it declares, and that a declared capability
// does not answer with an unsupported error. All four nestings are now held to
// both.
func nestingOptions(extra ...kvtest.Option) []kvtest.Option {
	return extra
}

// TestBothDriversImplementTheSameInterfaces decides the agreement a conformance
// run cannot.
//
// The suite exercises the capabilities a store advertises, so two stores that
// advertised different things would both pass their own runs. What a caller
// does is assert an interface, and a driver that stopped implementing one would
// fail that assertion in their program rather than in any test here. So the
// method sets are compared directly, over the full list of optional interfaces
// the portable model has.
func TestBothDriversImplementTheSameInterfaces(t *testing.T) {
	h := newHarness(t)
	stores := map[string]iqkvs.Store{}
	for _, driver := range driverNames() {
		h.server.FlushAll()
		stores[driver] = h.open(t, driver, "interfaces")
	}

	for _, row := range []struct {
		name string
		has  func(iqkvs.Store) bool
	}{
		{"AppendReader", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.AppendReader); return ok }},
		{"TTLWriter", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.TTLWriter); return ok }},
		{"Toucher", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Toucher); return ok }},
		{"Persister", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Persister); return ok }},
		{"GetToucher", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.GetToucher); return ok }},
		{"ExpirationReader", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.ExpirationReader); return ok }},
		{"ConditionalWriter", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.ConditionalWriter); return ok }},
		{"Exister", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Exister); return ok }},
		{"Counter", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Counter); return ok }},
		{"Swapper", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Swapper); return ok }},
		{"BatchReader", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.BatchReader); return ok }},
		{"BatchWriter", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.BatchWriter); return ok }},
		{"AtomicBatcher", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.AtomicBatcher); return ok }},
		{"Scanner", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Scanner); return ok }},
		{"Sizer", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Sizer); return ok }},
		{"PrefixDeleter", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.PrefixDeleter); return ok }},
		{"Pinger", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Pinger); return ok }},
		{"Inspector", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Inspector); return ok }},
		{"Clearer", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Clearer); return ok }},
		{"Transactor", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Transactor); return ok }},
		{"Watcher", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Watcher); return ok }},
		{"CompareAndSwapper", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.CompareAndSwapper); return ok }},
		{"VersionedReader", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.VersionedReader); return ok }},
		{"Flusher", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Flusher); return ok }},
		{"Imager", func(s iqkvs.Store) bool { _, ok := s.(iqkvs.Imager); return ok }},
	} {
		t.Run(row.name, func(t *testing.T) {
			first := row.has(stores[rueidisDriver])
			second := row.has(stores[goredisDriver])
			if first != second {
				t.Errorf("%s implements %s=%v and %s implements it %v; a caller's type assertion would succeed against one driver and fail against the other",
					rueidisDriver, row.name, first, goredisDriver, second)
			}
		})
	}
}
