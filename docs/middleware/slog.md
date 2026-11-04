# The slog wrapper

`middleware/slog` logs every operation a store performs:

```go
import kvslog "github.com/iqhive/iqkvs/middleware/slog"
```

Throughout this page `inner` is the store being logged:

<!-- preamble -->

```go
inner := memory.NewBalanced(memory.Config{})
```

```go
store := kvslog.Wrap(inner, slog.Default())
```

One record per completed operation, with the driver, the operation, the result
class, the duration and the sizes as attributes.

## What is not in a record, and why

No value, ever.

No key unless `WithKeySanitizer` was given one. That is what section 1 means by
key recording needing an explicit sanitizer, and it is structural rather than
documented: with no sanitizer the wrapper never puts a key in the event the
recorder receives, so there is nothing for a recorder to log.

No error text unless `WithErrorText` was passed. This is the surprising one. A
driver's error text is the driver's, and a driver that renders a configuration
into one puts an address and possibly a credential into every record this
wrapper writes. Every driver in this repository redacts; a store this wrapper is
put in front of is not necessarily one of them. So the default is the
classification — `KindNotAvailable`, `KindTimeout` and the rest — which is a
small enumeration this library defines, and the text is something a caller turns
on for their own drivers having thought about it.

## Levels

A completed operation is logged at `LevelDebug` and a failed one at `LevelWarn`.
Both are `WithLevels`.

The level check happens before anything is built, so a program that has not
enabled debug logging pays one comparison per operation and allocates nothing.
That is measured rather than asserted: the wrapper's allocation test compares an
instrumented call against a wrapper that only forwards, with the handler
disabled, and the two are equal.

## The attributes

| Attribute | Present |
|---|---|
| `driver`, `operation`, `result`, `duration` | always |
| `keys` | on a batch |
| `bytes_in`, `bytes_out` | where non-zero |
| `partial_failures` | where a batch partly failed |
| `key` | only with a sanitizer |
| `kind` | on a failure |
| `error` | only with `WithErrorText` |

## What it changes about the store

Nothing. The descriptor is the inner store's with this wrapper named in its
implementation string, every capability survives, and the conformance suite
passes through it under each of the four nestings.
