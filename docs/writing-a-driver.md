# Writing and certifying a driver

A driver is a store over one backend. Writing one is mostly mechanical; getting
it accepted here is a checklist, and the checklist is the interesting part.

## Start from something green

`examples/driver-skeleton` is a driver over a Go map that passes
`kvtest.Conformance`, `kvtest.DriverReport` and `kvtest.CheckMapping` as it
stands, with a mapping document, a package comment carrying the four headings
item 14 asks for, a fuzz target over its configuration and a program that uses
it. Copy the directory, rename the package and the driver, and move each
operation onto the backend while the tests stay green; the places a real
backend changes something are marked in its comments. Its the driver report test
leaves `Package` empty only because the skeleton lives inside this
repository's examples module, and a copy in a module of its own sets it.

## Start from the checklist, not the code

the driver report of the design is the definition of done for a production
driver, and it is linked from every driver's `doc.go` because a driver is
listed as production-ready only when every item is true:

1. **The constructor** validates its configuration, returns structured errors,
   never returns `(nil, nil)`, never provisions anything at the backend,
   performs one bounded health check at `Open`, and renders its configuration
   with secrets redacted.
2. **Cancellation** is honoured on every operation that can block, and a
   context cancelled before the call never reaches the backend.
3. **`Close`** is idempotent, safe to call concurrently, leak-tested for
   goroutines, connections, file descriptors and timers, and closes only clients
   the store owns.
4. **The conformance suite passes**, core and every claimed capability, nested
   under `namespace.Prefix`, `iqkvs.Typed`, `emulate.Wrap` and `kvtest.Faulty`.
5. **The semantics match** the portable store contract: miss, expiry, delete, ownership,
   counter encoding and error classification. A miss is never an `*OpError`.
6. **The descriptor is complete**: profile, retention, durability, consistency,
   atomicity, ordering, expiration model and precision, scan and watch
   descriptors, limits, counter encoding, transaction isolation, and every
   server-probed field either filled or `Unknown`.
7. **Limits are validated before avoidable I/O**, and key rules the backend has
   are enforced client-side.
8. **Native errors survive `errors.As`**, ambiguous writes are classified, and
   nothing retries behind the caller's back.
9. **A secure production configuration and runnable examples exist**: transport
   security on, timeouts set, `Require` used, scans bounded.
10. **Integration tests run in CI** against pinned backend versions, with fault
    injection, unique randomised namespaces and cleanup.
11. **A raw-client-versus-adapter benchmark exists** and is published, with the
    overhead inside the budget or the difference documented.
12. **A fuzz corpus covers** the configuration and connection-string parsing and
    every parser or state machine the driver owns.
13. **The dependency set matches the committed allowlist**, `govulncheck` is
    clean, and the `CGO_ENABLED=0` build passes.
14. **The documentation states** the backend version window, the capabilities it
    does not have, what depends on backend configuration, and the native escape
    hatch.
15. **A named maintainer, a security-update plan and a conformance-mapping
    document exist**, and the capability matrix and release notes are updated.

`kvtest` has a checker for the items that can be checked mechanically, so most
of this list is a test rather than a promise.

## The conformance mapping

Every driver publishes one, next to its source, as `MAPPING.md`. It says what
each portable operation becomes at the backend, how well the backend does it,
and what the driver refuses.

It is not prose somebody keeps up to date. `kvtest.CheckMapping` opens a running
store and holds every row to it:

- a capability the store advertises and the document does not list fails;
- a row whose support level differs from the store's fails;
- a refusal of something the store advertises fails.

The front matter is a closed set of keys — `driver`, `tier`, `backend`,
`backend_versions`, `maintainer`, `security_plan`, `probed` — and a key the
checker does not read is refused rather than ignored, because a key nobody acts
on reads like a fact somebody is held to.

## The shape of the code

A driver is a module of its own, requiring the root module by version with no
`replace`, with a `deps.allow` listing its direct dependencies. Nothing runs at
package initialisation and there is no global state; registering the driver's
schemes with the shared connection-string registry is a separate `register`
subpackage a program imports blank, so that importing the driver does not change
anything global.

The code the drivers here share lives in `internal/driverutil`: key validation,
expiry rounding, counter encoding, error classification and the bounded health
check. A nested module may import it — Go's internal rule is about import paths
and every module here shares the prefix — and a new driver should, so that a fix
reaches all of them rather than the one whose bug was noticed.

## Tiers

the driver tier policy defines three, and they are about maintenance rather
than quality:

| Tier | Who maintains it | What CI does | What a release does |
|---|---|---|---|
| 1 | the core team | integration runs on every change | a regression blocks the release |
| 2 | the core team | integration runs on a schedule | a regression is noted |
| 3 | a named community maintainer | the contributor's | delisted if unmaintained |

The tier is read from the driver's own mapping document and recorded in
`compatibility.json`, so the manifest and the document cannot disagree.

Maturity — experimental, beta, stable — is deliberately absent. Nothing in the
design says what makes a remote driver stable, so a value in that field
would be an assertion no check could settle.

## Proposing one

Open a discussion first, with the backend, the tier you are proposing, who will
maintain it, and which capabilities it will have and will not. A driver whose
backend cannot do something is not a problem; a driver that claims it can is.
