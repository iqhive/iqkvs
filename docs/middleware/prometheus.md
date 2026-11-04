# The Prometheus wrapper

`middleware/prometheus` publishes a store's operations as Prometheus metrics:

```go
import kvprom "github.com/iqhive/iqkvs/middleware/prometheus"
```

Throughout this page `inner` is the store being measured:

<!-- preamble -->

```go
inner := memory.NewBalanced(memory.Config{})
```

```go
import "github.com/prometheus/client_golang/prometheus"

m, err := kvprom.New(prometheus.DefaultRegisterer)
if err != nil {
    log.Fatal(err)
}
store := m.Wrap(inner)
```

## It owns no registry and installs nothing

`New` takes the registry to register on, and a caller who passes `nil` gets a
`Metrics` registered nowhere that they can register themselves. Nothing runs at
package initialisation, there is no package-level collector, and importing the
package changes no global state — the same rule section 26 gives drivers, for
the same reason.

One `Metrics` may instrument several stores. Registering one set of collectors
per store would make a program's metrics depend on how many stores it happened
to open.

## The metrics

| Metric | Type | Labels |
|---|---|---|
| `iqkvs_operations_total` | counter | driver, instance, operation, result |
| `iqkvs_operation_duration_seconds` | histogram | driver, instance, operation |
| `iqkvs_request_bytes_total`, `iqkvs_response_bytes_total` | counter | driver, instance, operation |
| `iqkvs_batch_size` | histogram | driver, instance, operation |
| `iqkvs_partial_failures_total` | counter | driver, instance, operation |
| `iqkvs_retries_total` | counter | driver, instance |
| `iqkvs_entries`, `iqkvs_key_bytes`, `iqkvs_value_bytes` | gauge | driver, instance |
| `iqkvs_evicted_total`, `iqkvs_expired_total`, `iqkvs_rejected_total` | counter | driver, instance |
| `iqkvs_expiration_backlog` | gauge | driver, instance |

The bytes are value bytes. Keys and protocol framing are not counted, because
what this wrapper can see is what passed through it.

`iqkvs_retries_total` comes from a retrying wrapper below this one, found by
unwrapping. It is the one metric on section 1's list that neither a store nor
any other wrapper can see: a retry is invisible to the caller by design and
invisible to the store, which sees two ordinary calls.

## instance, and why it is on everything

Two stores of the same driver are one label set, which Prometheus refuses to
collect twice and is right to refuse: a label set is the grouping key, and two
things published under one key are one thing. Sources sharing a label set are
summed.

`WrapInstance(store, "sessions")` is how a program with a session cache and a
rate-limit counter on two Redis instances gets two series rather than one.

## The expiration backlog costs a call

Section 1 names it, and unlike everything else on the list it is not in
`Stats`: it is the store's physical entry count less the entries a caller can
see, and the second of those is what `Len` returns. On a remote backend that is
a round trip, and a scrape that makes a round trip per store is a scrape that
can time out because the backend is slow — which is when you most want the
metrics.

So it is off by default and turned on with `WithExpirationBacklog()`. A scrape
that could not count publishes no backlog rather than a number derived from a
failure.

## The four forbidden labels

No metric carries a key, a value, a user identifier or an error string. The last
is the one that looks harmless: an error's text is unbounded, may carry an
address or a credential, and would turn one counter into a new time series per
distinct failure.

`WithKeySanitizer` records a key as a label, put through the caller's function
first. A sanitizer that returns the key unchanged makes one time series per key,
which is how a metrics backend is brought down; one that returns a bucket name
is what the option is for.

## Cost

Counting an operation allocates nothing. The wrapper builds its event on its own
frame and hands it over by value, and the client library's label lookup finds a
counter that already exists. That is asserted rather than assumed: the
allocation test compares an instrumented call against a wrapper that only
forwards.
