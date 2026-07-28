package redisdrivers

import (
	"context"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/file"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// FuzzRedisDrivers_Differential drives one program through both Redis drivers
// and through the stores this repository implements itself.
//
// It is section 31's differential target with both Redis arms in it, and it
// is here rather than in kvtest for the reason the dependency rule gives: the
// root module cannot import a driver, so a target naming both drivers has to
// live in the module that may name both. It runs against an in-process Redis
// rather than a container, which is what makes it affordable on a pull request
// and is why a differential between two live Redis servers is not proposed
// instead.
//
// What it decides that the conformance suite cannot is the sequence nobody
// wrote a test for. The suite checks the situations somebody thought of; this
// runs a decoded program against a reference model and against the other arms,
// so an answer that is surprising rather than wrong is caught too, and an answer
// that differs between the two Redis drivers is caught whichever of them is
// right.
//
// The documented difference is expiry. Both Redis arms keep their expiries on
// the server and the run's clock cannot move a server, so both declare it and
// the run stops comparing anything that depends on when. What decides the
// drivers' expiries instead is the conformance suite, which hands the toolkit a
// clock that fast-forwards the in-process server.
func FuzzRedisDrivers_Differential(f *testing.F) {
	// One server per driver for the whole campaign, emptied per iteration.
	//
	// Per driver rather than one shared, and the first version of this got that
	// wrong in a way worth recording: the arms of a differential run are driven
	// one after another through the same program, so two arms sharing a
	// keyspace means the second one runs against the first one's writes. The
	// symptom was a conditional write that the second arm reported as refused
	// and the model expected to succeed, which reads exactly like a defect in
	// the second driver and was a defect in this harness.
	//
	// Per campaign rather than per iteration, because a fuzzer runs this
	// hundreds of times a second and what each iteration needs is an empty
	// keyspace rather than a new process.
	lent := map[string]func(testing.TB) iqkvs.Store{}
	for _, driver := range driverNames() {
		h := newHarness(f)
		lent[driver] = h.lend(f, driver)
	}

	arms := make([]kvtest.NamedFactory, 0, 4+len(driverNames()))
	arms = append(arms,
		kvtest.NamedFactory{
			Name: "fake",
			New: func(_ testing.TB, clock kvtest.ClockControl) iqkvs.Store {
				return kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
			},
		},
		kvtest.NamedFactory{
			Name: "read-mostly",
			New: func(_ testing.TB, clock kvtest.ClockControl) iqkvs.Store {
				return memory.NewReadMostly(memory.Config{
					Clock:      clockAdapter{clock},
					Expiration: memory.ExpirationConfig{ClockResolution: -1},
				})
			},
		},
		kvtest.NamedFactory{
			Name: "balanced",
			New: func(_ testing.TB, clock kvtest.ClockControl) iqkvs.Store {
				return memory.NewBalanced(memory.Config{
					Clock:      clockAdapter{clock},
					Expiration: memory.ExpirationConfig{ClockResolution: -1},
				})
			},
		},
		kvtest.NamedFactory{
			Name: "file",
			New: func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
				s, err := file.Open(context.Background(), file.Config{
					Dir:   tb.TempDir(),
					Clock: clockAdapter{clock},
				})
				if err != nil {
					tb.Fatalf("opening the file store: %v", err)
				}
				return s
			},
		},
	)

	for _, driver := range driverNames() {
		arms = append(arms, kvtest.NamedFactory{
			Name: driver,
			// The server keeps the expiry, so the run stops comparing expiries
			// for every arm rather than pretending this one follows a clock in
			// this process.
			IgnoresTheClock: true,
			New: func(tb testing.TB, _ kvtest.ClockControl) iqkvs.Store {
				return lent[driver](tb)
			},
		})
	}

	kvtest.FuzzDifferential(f, arms...)
}

// clockAdapter lets the differential run's clock drive a store that takes one.
type clockAdapter struct{ c kvtest.ClockControl }

// Now returns the run's time rather than the machine's, which is what makes an
// expiry case immediate.
func (a clockAdapter) Now() time.Time { return a.c.Now() }
