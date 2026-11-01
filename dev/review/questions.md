# Questions for the reviewer

Each question names the decision that argued it, so that a reviewer can
see what was weighed before disagreeing with it. An answer of "this is fine" is
as useful as any other; a question nobody answers is the only unhelpful
outcome.

1. **The shape of a miss.** `Get` returns `(nil, false, nil)` for a key that is
   not there, and a miss is never an error of any kind
   (the miss representation). Is the three-value
   return the right shape for a caller, or does it invite the bug where `found`
   is ignored?
2. **What is on `Store` and what is not.** `Store` is `Get`, `Set` and `Delete`;
   everything else is a separate interface a store may implement, discovered by
   type assertion or through `FeaturesOf`, and `Close` is on `ManagedStore`
   rather than `Store`
   (the core interface scope). Is the
   split discoverable, and is `iqkvs.Close` enough for code that holds a
   `Store` it did not open?
3. **The descriptor.** A store publishes a `Descriptor` with capability bits,
   a support level per capability (`Native`, `EmulatedStrong`, `EmulatedWeak`)
   and a dozen semantic fields, and `Require` refuses a store that does not meet
   stated requirements
   (the capability model).
   Is it too much to read? Is any field one a caller would misread?
4. **Expiry.** A zero TTL is `ErrInvalidTTL`, not "no expiry", and expiry is a
   separate method rather than an option on `Set`
   (the TTL and write-option model). Is the
   refusal of zero surprising enough to be a trap?
5. **Versions.** A `Version` is opaque bytes a store hands out and takes back,
   and compare-and-swap compares them for equality only
   (the version representation). Would a caller
   want an ordering, and is it right to refuse one?
6. **Errors.** A failure is an `*OpError` carrying the operation, a `Kind`, a
   retry class and whether a write may have happened (`Ambiguous`)
   (the error and retry model).
   Is `Ambiguous` understood without reading the record? Is there a failure a
   caller needs to tell apart that these fields cannot?
7. **Iteration and watch.** Scans and watches are `iter.Seq2[T, error]`, a
   watch drops its oldest events when a subscriber falls behind and says how
   many, and a channel form is an adapter (`WatchStreamOf`)
   (the iteration and watch rules).
   Is the error in the second position of a sequence natural to use, and is
   dropping the oldest the right default?
8. **Ownership.** `Get` returns bytes the caller owns; `View` lends bytes for
   the duration of a callback, which is the zero-copy path and the one with a
   retention hazard
   (the zero-allocation read path,
   the value-ownership rules).
   Is the hazard named where a caller will see it?
9. **Transactions.** `Txn` is offered only by stores that can make it
   serialisable, and is absent rather than emulated everywhere else
   (the transaction admission rules).
   Is a narrow `Txn` more useful than a wide one that means different things on
   different stores?
10. **Counters.** A counter's encoding is in the descriptor, because stores
    disagree about whether a counter is decimal text or an integer
    (the counter semantics). Should
    that disagreement be visible to a caller at all?
11. **Connection strings and registration.** A driver registers a scheme with a
    `dsn.Registry`, either by a call or by a blank import of its `register`
    package, and the grammar of every scheme is generated from its `Config`
    (the module and registry layout).
    Is the blank import worth offering beside the call?
12. **Emulation.** The `emulate` wrapper adds a capability a store lacks, marks
    it `EmulatedWeak`, and never claims atomicity
    (the emulation wrapper).
    Is a wrapper that adds weak capabilities one a caller will use knowingly?
