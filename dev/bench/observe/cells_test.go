package observebench

import (
	"testing"

	"github.com/iqhive/iqkvs/dev/apilab"
	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// The fixture every arm reads from: enough keys that the read is a map lookup
// rather than a cache hit on one entry, and a value small enough that the copy
// does not dominate the attachment this decision is about.
const (
	fixtureKeys = 1024
	keyLen      = 16
	valueLen    = 64
)

// sink keeps the work alive, so that a compiler which can see the whole arm
// cannot delete it.
var sink int

// opaque hands back h through a call the compiler does not inline, so that an
// arm's hook is a value the compiler cannot see into.
//
// The two hook arms first declared theirs in place: a nil the compiler could
// prove, which let it delete the check the nil arm exists to time, and a
// concrete type it could see through, which let it call the method directly
// in the arm meant to time a call through an interface. A driver's hook is
// neither, because it arrives in a configuration at run time, and that is the
// attachment the arms are about.
//
//go:noinline
func opaque(h apilab.Hook) apilab.Hook { return h }

// cell is one arm of one family.
type cell struct {
	// name is the leaf the suite's match is applied to.
	name string
	// run is the body of the timed loop.
	run func(b *testing.B)
}

// callCells are the isolated family: the same method reached three ways, with
// no store around it.
//
// The three are the criterion's three attachments with everything else removed.
// A direct call is what a driver with no hook point compiles to; a nil check
// that fails is what a driver with a hook point and no hook installed compiles
// to; and a call through an interface is what a driver with a hook installed,
// or a wrapper in front of a store, compiles to.
func callCells() []cell {
	return []cell{
		{
			name: "family=call/arm=direct",
			run: func(b *testing.B) {
				counter := &apilab.Counting{}
				b.ReportAllocs()
				for b.Loop() {
					counter.Direct(valueLen)
				}
				sink = counter.Total()
			},
		},
		{
			name: "family=call/arm=nil",
			run: func(b *testing.B) {
				counter := &apilab.Counting{}
				hook := opaque(nil)
				b.ReportAllocs()
				for b.Loop() {
					if hook != nil {
						hook.Observed("get", "k", valueLen)
					}
					counter.Direct(0)
				}
				sink = counter.Total()
			},
		},
		{
			name: "family=call/arm=interface",
			run: func(b *testing.B) {
				counter := &apilab.Counting{}
				hook := opaque(counter)
				b.ReportAllocs()
				for b.Loop() {
					if hook != nil {
						hook.Observed("get", "k", valueLen)
					}
				}
				sink = counter.Total()
			},
		},
	}
}

// getCells are the whole-read family: the criterion's three attachments inside
// a complete get.
func getCells() []cell {
	return []cell{
		{
			name: "family=get/arm=nil-hook",
			run: func(b *testing.B) {
				store := apilab.NewHooked(fixture(), nil)
				key := apilab.Key(1, keyLen)
				b.ReportAllocs()
				n := 0
				for b.Loop() {
					v, _ := store.Get(key)
					n += len(v)
				}
				sink = n
			},
		},
		{
			name: "family=get/arm=hook",
			run: func(b *testing.B) {
				counter := &apilab.Counting{}
				store := apilab.NewHooked(fixture(), counter)
				key := apilab.Key(1, keyLen)
				b.ReportAllocs()
				n := 0
				for b.Loop() {
					v, _ := store.Get(key)
					n += len(v)
				}
				sink = n + counter.Total()
			},
		},
		{
			name: "family=get/arm=wrapper",
			run: func(b *testing.B) {
				counter := &apilab.Counting{}
				// The store underneath has no hook, which is what candidate
				// (a) means: the instrumentation is entirely in front of it.
				store := apilab.NewWrapping(apilab.NewHooked(fixture(), nil), counter)
				key := apilab.Key(1, keyLen)
				b.ReportAllocs()
				n := 0
				for b.Loop() {
					v, _ := store.Get(key)
					n += len(v)
				}
				sink = n + counter.Total()
			},
		},
	}
}

// cells is every arm this package runs, in one list so that the registration
// and the run cannot disagree about what a campaign schedules.
func cells() []cell { return append(callCells(), getCells()...) }

// fixture builds the store every arm of the whole-read family reads from.
func fixture() *apilab.Fixture {
	return apilab.NewFixture(fixtureKeys, keyLen, valueLen)
}

// BenchmarkObservabilityAttachment runs the arms of B-OB-01.
//
// All six in one binary and one run, because this machine compares
// alternatives only inside one run: two builds are two runs and a difference
// between them is a difference between two afternoons. The arms are not
// interleaved within the run: under -count, go test takes each arm's samples
// back to back and the arms one after another, as the raw output of both
// B-OB-01 runs shows, so the arms share the run but not the same moments of it.
func BenchmarkObservabilityAttachment(b *testing.B) {
	harness.Guarded(harness.BenchTime)
	for _, c := range cells() {
		b.Run(c.name, c.run)
	}
}
