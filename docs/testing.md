# Testing against a store

`kvtest` is the package this repository tests its own drivers with, and it is
exported so that you can test your code the same way. It holds four things: a
conformance suite, a fake, a fault injector and a reference model.

```go
import "github.com/iqhive/iqkvs/kvtest"
```

## `Fake` — a store whose capabilities you choose

`kvtest.NewFake` is an exact in-memory store that can be told to refuse things.
That is the point of it: real backends differ in what they can do, and code
that must work against all of them needs a store that cannot do everything.

```go
store := kvtest.NewFake(kvtest.FakeOptions{
	Withhold: iqkvs.CapScan | iqkvs.CapCounter,
	Limits:   &iqkvs.Limits{MaxKeyBytes: 250, MaxValueBytes: 1 << 20},
})
```

A withheld capability disappears from three places at once: the descriptor, the
feature set, and the methods, which return an unsupported error. All three
agree, so a test cannot pass because one of them was forgotten.

`FakeOptions.Clock` takes a controllable clock, so an expiry test is immediate
and exact rather than a sleep:

```go
clock := kvtest.NewClock()
store := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})

_ = store.SetTTL(ctx, "k", []byte("v"), time.Minute)
clock.Advance(2 * time.Minute)
_, found, _ := store.Get(ctx, "k")
// found is false, and no test slept for two minutes.
```

`Consistency`, `Durability` and `Retention` are settable too, so that a
program's own `Require` call can be tested against a store that falls short.

## `Faulty` — a store that fails on purpose

`kvtest.NewFaulty` wraps any store and injects failures at a rate you choose,
reproducibly:

```go
inner := kvtest.NewFake(kvtest.FakeOptions{})
store := kvtest.NewFaulty(inner, kvtest.FaultConfig{
	Seed:               1,
	DefaultErrorRate:   0.05,
	AmbiguousWriteRate: 0.01,
	Latency:            2 * time.Millisecond,
})
```

`Seed` is not optional in spirit: a failure that cannot be reproduced cannot be
debugged, so every injected failure is a function of the seed and the sequence
of calls.

`AmbiguousWriteRate` is the field worth the most and the one almost no test
suite has. It makes a write succeed and then report an ambiguous failure: the
write happened, the caller does not know, and retrying would apply it twice.
Code that retries on error without checking `iqkvs.IsAmbiguous` duplicates an
effect here, in a test, rather than in production.

`Partition` and `Heal` fail everything and then stop, for testing what a program
does while a backend is away and what it does when it comes back. `Counts`
reports how many calls each operation received and how many failed, so a test
can assert that the retry wrapper stopped retrying rather than assert on timing.

## `Conformance` — the suite this repository holds its drivers to

If you write a store — a driver, a wrapper, a test double that has to behave
like one — run the suite over it:

```go
func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	}, kvtest.WithClock(clock))
}
```

The suite reads the store's descriptor and tests what it finds. It does not
test that your store can do everything; it tests that it does what it says, and
that what it says is true. A capability advertised and not honoured fails here,
and so does a capability honoured and not advertised, which is the one a
wrapper gets wrong.

There is no configuration for "skip this part". A part that does not apply is a
part the descriptor did not claim.

## `Model` — what a correct store would have done

`kvtest.NewModel` is a reference implementation of the semantics, against which
a real store's answers can be compared. It is what the differential fuzz targets
in this repository use, and it is what a linearizability check replays a history
against. If you are testing a store of your own under concurrency, it is the
other arm.

## What to reach for

| Question | What to use |
|---|---|
| does my code work against a backend without scans? | `Fake` with `Withhold: iqkvs.CapScan` |
| does my expiry handling work? | `Fake` with a `Clock` |
| does my retry loop duplicate writes? | `Faulty` with `AmbiguousWriteRate` |
| does my code survive the backend going away? | `Faulty` with `Partition` and `Heal` |
| does my store behave like a store? | `Conformance` |
| does my store behave like a store under concurrency? | `Model`, and a fuzz target |
