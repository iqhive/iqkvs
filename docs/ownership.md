# Reads and ownership

Four ways to read a value, and the difference between them is who owns the
bytes afterwards. Getting this wrong is not a compile error and not a test
failure; it is a value that changes under you, or memory that never comes back.

## The four

```go
store := memory.NewBalanced(memory.Config{})
_ = store.Set(ctx, "k", []byte("value"))

// 1. Get — the bytes are yours.
value, found, err := store.Get(ctx, "k")
_, _, _ = value, found, err

// 2. Append — into a buffer you own and reuse.
if r, ok := iqkvs.FeaturesOf(store).AppendReader(); ok {
	buf := make([]byte, 0, 4096)
	buf, _, _ = r.Append(ctx, "k", buf[:0])
	_ = buf
}

// 3. GetString — may alias the store's memory.
if r, ok := iqkvs.FeaturesOf(store).ImmutableReader(); ok {
	s, _, _ := r.GetString(ctx, "k")
	_ = s
}

// 4. View — borrowed for the duration of the call only.
if v, ok := iqkvs.FeaturesOf(store).Viewer(); ok {
	_, _ = v.View(ctx, "k", func(value []byte) error {
		// value is borrowed. Do not keep it. Do not write to it.
		_ = len(value)
		return nil
	})
}
```

| Method | Allocates | Who owns the result | May you modify it | May you keep it |
|---|---|---|---|---|
| `Get` | yes, one copy | you | yes | yes |
| `Append` | only if `dst` is too small | you | yes | yes |
| `GetString` | no | the store | it is a string, so no | yes, **with the hazard below** |
| `View` | no | the store | **no** | **no** |

## `Get` is the one to use

It copies, and the copy is yours. Modify it, keep it, put it in a struct, send
it to another goroutine. Nothing in the store changes.

That is the default because it is the behaviour almost every caller assumes and
almost no cache library provides. A store that handed back its own memory would
be corrupted by a caller that appended to the result, and the corruption would
appear somewhere else entirely.

## `Append` is the one to use on a hot path

It appends into a buffer you supply, and allocates only when the buffer lacks
capacity. With a `sync.Pool`, reading a value costs nothing per operation and
the result is still yours.

```go
store := memory.NewBalanced(memory.Config{})
pool := &sync.Pool{New: func() any { return make([]byte, 0, 4096) }}

r, ok := iqkvs.FeaturesOf(store).AppendReader()
if ok {
	buf, _ := pool.Get().([]byte)
	buf, found, err := r.Append(ctx, "k", buf[:0])
	if err == nil && found {
		_ = buf
	}
	pool.Put(buf[:0]) //nolint:staticcheck // the pool holds the slice header by value
}
```

This is the read to reach for when allocation is the thing you are removing. It
has no retention hazard: the bytes are in your buffer.

## The retention hazard

`GetString` and `View` can return without copying, because the memory engines
hold values immutably. What that means is that **the result points at the
store's memory**.

For `View` the rule is simple and absolute: the slice is borrowed for the
duration of the call. Do not retain it, do not modify it. Copy what you need
before returning. Retaining it produces a value that changes underneath its
holder; modifying it corrupts the store.

For `GetString` the rule is subtler, because a string is immutable and safe to
keep — and that is exactly the hazard. Keeping one keeps the backing memory
alive:

> A single retained string can hold an entire arena block live long after every
> other value in it has been deleted.

If you are storing values of a few bytes and keeping one string per request,
that is fine. If you are storing values of a megabyte and keeping one string in
a long-lived cache of your own, you have pinned a megabyte you cannot see in a
heap profile as belonging to you. Copy it — `strings.Clone` — when the lifetime
is long and the value is large.

## Which stores have which

`Get` is everywhere. The others are optional interfaces:

| | memory engines | `driver/file` | Redis | memcached, etcd |
|---|---|---|---|---|
| `Append` | ✓ | ✓ | ✓ | ✓ |
| `GetString` | ✓ | ✓ | – | ✓ |
| `View` | ✓ | ✓ | – | – |

The generated [capability matrix](capabilities.md) is the current answer; a
remote store cannot offer `View` at all, because the bytes arrived over a
network into a buffer that is going away.

Ask through `iqkvs.FeaturesOf`, as above, rather than a bare type assertion: a
wrapper withdraws from its feature set what it cannot serve, and a bare
assertion on the wrapper would reach the store underneath.

## Writes

The mirror image, and it has no hazard: **the store copies or fully consumes
what you give it before `Set` returns**. Modifying the slice afterwards does not
change what was stored, so a caller may reuse a write buffer freely.

The incumbent this library replaces did not do this — its memory backend kept
the caller's slice — and auditing for callers that relied on it is the largest
item in [that migration](migration/incumbent.md).

## Watch events

An event's `Value`, `Prev` and `Version` are yours, as the result of a `Get` is.
When several subscribers watch the same key of a memory store, each gets its own
copy, so one of them can decode or append in place without the others seeing it.

Those copies are made while the write holds its lock. A single subscriber costs
one copy of each value it asked for, and each further subscriber costs another.
Leave `WithValues` and `PrevValue` off where you only need to know that a key
changed.

## Where it is decided

the zero-allocation read path is the zero-allocation read API and the retention
hazard. the value-ownership rules are value ownership across `Get`, `Scan`,
`Watch` and `View`.
