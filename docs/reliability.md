# Fuzzing and reliability

Tests say the cases somebody thought of work. This page is about the other
half: the cases nobody thought of, and the failures that only happen when
something goes wrong at the wrong moment.

## Fuzzing

Every parser and state machine in this repository has a fuzz target: the
connection-string parser and each driver's configuration, the wire protocols,
the value envelope, the image loader, the codecs, and the wrappers whose
behaviour is a composition rather than a forward.

Two kinds, and the second is the one that finds things:

**Round-trip and crash targets** feed a parser arbitrary bytes and require that
it returns an error rather than panicking, and that whatever it accepts it can
re-encode. `arena.ReadImage` is the sharpest of these: nothing in it is sized
from a length the input claims about itself.

**Differential targets** run the same program against two implementations and
require that they agree. One arm is the code under test; the other is
`kvtest.Model`, a reference implementation of the semantics, or — for the legacy
adapter — a reimplementation derived from the incumbent's source with a citation
per behaviour. Agreement between the code and a model written by reading the
code proves nothing, so the other arm is always derived from something else.

Running them:

```
make fuzz-smoke                 # every target briefly, on every pull request that changes code
make fuzz-campaign HOURS=2      # a real campaign, recorded in dev/fuzz/ledger.json
```

The smoke run exists to catch a target that no longer builds or that fails on
its own seed corpus, not to find new defects. The budget is divided between
however many targets there are, so adding one does not lengthen the job.

The hosted `fuzz-campaign` workflow cannot commit, so it saves its run rather
than recording it, and uploads it as the workflow run's `fuzz-campaign-results`
artifact. A maintainer records it in the ledger with
`go run ./dev/fuzz/cmd/fuzzledger -from <the downloaded artifact>`; the
workflow run's summary prints the commands with its own run id, and
`go doc ./dev/fuzz/cmd/fuzzledger` says what is saved and why.

Go's fuzzing coordinator starts its workers with their standard error thrown
away, so a worker that dies of a panic in a goroutine, a fatal error or a race
report says only "fuzzing process hung or terminated unexpectedly". The runners
start each worker through a wrapper that keeps what it wrote, print it, and
leave it in `FUZZ_WORKER_OUTPUT`; the fuzz workflows upload it as the
`fuzz-worker-output` artifact.

A crash found by a campaign is committed to `testdata/fuzz` as a seed, so it is
a regression test for ever after.

### What a seed corpus is for

A coverage-guided fuzzer follows new code paths. A behaviour difference that
runs the same code and produces a different answer gives it no gradient to
follow, so it is found by the seed corpus or by luck. Every preserved quirk in
the legacy adapter therefore has a seed that reaches it, and
the reversion review
records what happened when three of them were broken on purpose.

## Linearizability

`dev/lincheck` records a history of concurrent operations and asks whether some
sequential order explains it. That is a different question from "did the test
pass": a store can answer every call correctly in isolation and still admit a
history no single-threaded store could have produced.

It runs against the memory engines and the wrappers whose whole purpose is
concurrency.

## Fault injection

`kvtest.Faulty` wraps any store and fails on purpose, reproducibly from a seed.
The field worth the most is `AmbiguousWriteRate`: a write that succeeded and
then reported a failure, which is the case almost no test suite covers and the
one that corrupts data when a program retries it.

See [testing against a store](testing.md) for how to use it in your own tests.

## The race detector and the build tag matrix

Everything runs under `-race`, and under every build tag, on every change. The
tags matter because the unsafe and safe builds are two different
implementations of the same package, and a test that only ran under one of them
would be testing half the library.

`-shuffle=on` is always set, so a test that depends on the order of the tests
before it fails here rather than mysteriously in six months.

## Integration

`make integration` runs the drivers against real backends in containers, pinned
by image digest, with a unique randomised namespace per run and cleanup
afterwards. It never runs against a shared deployment: a test that writes to
somebody else's instance is a test that breaks their work, and section 30
forbids it.

## What is deliberately not claimed

**Cumulative campaign hours are not claimed.** Record each campaign
with its source revision, run output and regression evidence for any
closed finding before counting it toward the fuzzing target.

**A passing linearizability check is not a proof.** It says no violation was
found in the histories that were generated.

**The absence of a crash is not the absence of a bug.** A target's usefulness
depends on which behaviors and inputs it exercises.
