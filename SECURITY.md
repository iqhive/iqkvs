# Security policy

## Reporting a vulnerability

Report privately through GitHub's private vulnerability reporting on this
repository, or by email to security@iqhive.com. Please do not open a public
issue, pull request or discussion for a suspected vulnerability.

Include the affected module and version, a description of the impact, and the
smallest reproduction you have. If you have a proof of concept, say so and we
will agree a channel for it.

We aim to acknowledge within three working days and to agree a remediation
timeline within ten. We follow 90-day coordinated disclosure by default and
will credit reporters who want credit.

## Supported versions

Pre-v1, only the latest tagged release of each module receives security
updates. After v1 this section will state the supported window per module.

## What this library does and does not protect

Threats the design takes seriously: hash flooding of the in-memory engines
(seeded, randomised hashing), oversized inputs (length checks before
allocation), secrets appearing in telemetry or error text (credential
redaction, and keys and values are never recorded by default), prefix confusion
in the namespace wrapper, compression bombs (bounded decompression), malformed
values and wire responses (fuzzed parsers), ambiguous writes (classified, never
automatically retried).

Explicit non-goals:

- **Key prefixing is not an authorization boundary.** The `namespace` wrapper
  scopes keys; it does not isolate tenants and must not be relied on for
  access control.
- **No guarantee of secret zeroization.** Go's runtime may copy values during
  garbage collection and stack growth. This library cannot guarantee that key
  or value bytes are erased from process memory, and it does not claim to.
- **No custom cryptography.** The `codec/aead` module uses standard library
  AEADs with a versioned envelope and key identifiers for rotation.
- **Encrypted values are not bound to their keys.** `codec/aead` authenticates
  the envelope version and the key identifier, not the key a value is stored
  under, so anybody who can write to the backend can move, swap or replay
  sealed values between keys and they still open.
  [docs/security.md](docs/security.md#what-it-explicitly-does-not-protect) says
  what an application can do about it.

## Supply chain

Module dependency pins and allowlists are checked by the configured security
jobs. GitHub Actions references must be pinned to commit SHAs. These checks
are release prerequisites, not evidence that a particular release passed.

The release workflow is configured to create Sigstore provenance bundles for
its artifacts. Verify each available `*.sigstore.json` bundle against the
artifact digest and the expected workflow identity before relying on it.
Attestation coverage must be established from that release's artifacts;
a tag or the presence of the workflow alone does not establish coverage.