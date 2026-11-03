# Emulation, and when not to use it

`emulate.Wrap` gives a store the operations it does not have, by composing them
from the ones it does. A backend with no `GetMany` gets one that issues several
`Get`s; a backend with no `Exists` gets one that reads the value and throws it
away.

```go
inner := memory.NewBalanced(memory.Config{})
store := emulate.Wrap(inner, emulate.Options{Concurrency: 16})
```

It is a convenience with a sharp edge, and the edge is the reason this page
exists rather than a paragraph in the wrappers guide.

## What it will compose

Only what composing cannot get wrong:

| Operation | Composed from | What is lost |
|---|---|---|
| `GetMany` | bounded parallel `Get` | one point in time; the reads are not a snapshot |
| `SetMany` | bounded parallel `Set` | all-or-nothing; some may land and some may not |
| `DeleteMany` | bounded parallel `Delete` | the same |
| `Exists` | `Get`, discarding the value | the transfer, which is now paid for nothing |
| `Scan` | the store's own iterator, adapted | nothing |

`Options.Concurrency` bounds how many requests a composed batch opens at once,
and defaults to a small number. Unbounded would mean a batch of ten thousand
keys opening ten thousand concurrent requests, which is a denial of service
against the caller's own backend.

## What it will never compose

**Nothing atomic.** No `AtomicSetMany`, no `CompareAndSwap`, no `Create`, no
`Increment`, no transaction. the emulation wrapper decided that and the
reason is the whole of this page: a compare-and-swap composed from a read and a
write is not a compare-and-swap. It works in a test, works under light load, and
loses an update the first time two callers race. A backend that cannot do it
says so, and `Require` refuses the caller who needs it, which is an error at
startup instead of a corruption in production.

If you find yourself wanting emulation to cover one of these, what you want is
a different backend.

## What the descriptor says afterwards

Every composed capability is published at `EmulatedWeak`, not `Native`, and
`emulate.Store.Emulated()` returns the set this wrapper is providing itself. So
a caller can still tell:

```go
inner := memory.NewBalanced(memory.Config{})
store := emulate.Wrap(inner)

if err := iqkvs.Require(store, iqkvs.Requirements{
	Capabilities: iqkvs.CapBatch,
	MinSupport:   iqkvs.Native,
}); err != nil {
	// The batch is composed, not native: N round trips, and not a snapshot.
	log.Print(err)
}
```

A caller that needs a real batch asks for `MinSupport: iqkvs.Native` and is
refused here. A caller that just wants the method and does not mind what it
costs asks for nothing and gets it.

## When not to use it

**When the cost is the thing you were avoiding.** A composed `GetMany` over a
remote backend is N round trips wearing the name of one. The method exists so
that code written against `BatchReader` compiles and runs; it does not make the
backend faster, and a page of your own that says "we use batching" is now false.

**When `Exists` is on a hot path.** Composed from `Get`, it transfers every
value it was asked about and discards it. On a store of large values that is
the most expensive way to answer the cheapest question.

**When you are hiding a backend choice you should be making.** Emulation makes
every backend look alike, which is exactly what this library refuses to do
everywhere else. The descriptor exists so that a program can see the difference
and decide; wrapping the difference away and then being surprised by the latency
is the failure mode.

**When the caller could ask for less.** A caller that wanted `Exists` but has
the value anyway, or wanted a batch of two, is usually better rewritten than
wrapped.

## When to use it

Writing code that has to run over several backends, where one of them lacks a
convenience and the difference genuinely does not matter: a start-up path, an
administrative tool, a test. That is what it is for, and inside those it is
exactly right.
