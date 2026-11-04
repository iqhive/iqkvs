# Security and data handling

The [security policy](https://github.com/iqhive/iqkvs/blob/main/SECURITY.md) is
where to report a vulnerability and what is supported. This page is the part a
program has to act on: what this library does with your data, what it will
never write down, and where the boundaries are not where they look.

## Keys and values are never recorded

Not in a log line, not in a span attribute, not in a metric label, not in an
error message. That is a rule the code is built to rather than a convention:

- Every error names the operation, the driver and the cause, and has no field
  for a key. An `*OpError`'s own `Error` method cannot print one because it does
  not have one.
- A batch failure names the **positions** that failed, not the keys.
- A codec's refusal names the kind of failure and quotes nothing of the value.
  The libraries and methods a codec hands a value to do quote it (a JSON or
  CBOR decoder the key it found twice, `time` the text it could not parse, an
  LZ4 reader the checksum a frame stores), so their error is wrapped rather
  than printed: `errors.Is` and `errors.As` still reach it, and its text is
  printed only by a caller who takes it out on purpose. A codec written
  outside this repository, or a transform passed to `codec.Chain`, is held to
  what its own author wrote.
- The instrumentation wrappers build their event from a fixed set of
  attributes, and a key only enters that event if you supplied a sanitizer.
  With none, there is nothing for a recorder to record, which is structural
  rather than documented.
- `kvtest.CheckPrintedSecrets` reads the source of this repository and fails the
  build on a message that would print text it has just found a credential in.

A key is often personal data — a user id, an email, a session — and a log line
is copied further than a database row. If you want keys in your telemetry, you
opt in with a sanitizer that buckets them, and you own that decision:

<!-- fragment: one option, where bucketOf is the program's own function -->

```go
kvslog.WithKeySanitizer(func(key string) string { return bucketOf(key) })
```

A label with the raw key in it is one time series per key, which is also how a
telemetry backend is brought down.

## Credentials are redacted, in one place

A connection string carries a password. `dsn.Redact` is the one implementation
of redaction in this repository, because two implementations means fixing one
and leaving the other leaking. It removes the password from a userinfo that has
one and the whole of a userinfo that has none, because a scheme may read a lone
userinfo as the credential: NATS takes `nats://token@host` as a token. Drivers render their configuration for a startup
log through `driverutil.Render`, which decides field by field what may be
written rather than finding secrets in text that is already written.

Every remote driver's `Config` and store print that rendering under every `fmt`
verb, as JSON and through both `log/slog` handlers, and so does a parsed
`dsn.URL`, so dumping a configuration struct that holds one at startup writes no
password, token, API key or key material. What a driver's escape hatch returns
is the client library's own type and is not covered: the etcd client, the
Consul client and the NATS connection keep the credential they were built with
in fields a printer reaches, so print the store rather than the client.

Two things to know:

- **`iqkvsctl` never prints the connection string it was given**, in any verb
  or any error, and a test holds the tool and the bundle to that.
- **`dsn.Redact` does not understand the incumbent's Redis location format**,
  which puts the password in the path rather than in the userinfo. Run over
  `tls://host:6379/pa@ss` it returns `tls://host:***@ss`, which prints the tail
  of the password and looks redacted. `legacy.RedisLocation` has its own
  rendering for that format; see [the migration guide](migration/incumbent.md).

## Transport security

Every remote driver secures its connection the same way, and the rules are the
same in all of them: verification is on whenever transport security is, a
connection string can turn transport security on and can never turn it or its
verification off for a host other than this machine, and every mode that gives
something up there is a field of Go source whose name says what it costs, set
where a reviewer reads it. The one thing a connection string can turn off is
transport security to an emulator on the loopback interface: the Bigtable and
Firestore drivers' `emulator=` parameter selects a plaintext, unauthenticated
connection to one, and is refused for any other host.

The drivers that speak their own protocol, and Consul, share one configuration,
`Config.TLS`, which each exports under its own name (`redis.TLS`,
`goredis.TLS`, `memcached.TLS`, `etcd.TLS`, `nats.TLS`, `consul.TLS`) so that a program can
write it in the same literal as the rest of its configuration. Its zero value is
off. Once `Enabled` is set, the server's certificate is verified against the
host's certificate authorities, or against the private one `RootCAFile` or
`RootCAPEM` names; `ServerName` is the name it must carry when the address is
not that name; `ClientCertFile` and `ClientKeyFile`, or their PEM forms, supply
a client certificate; and `MinVersion` may raise the floor above TLS 1.2 but
never lower it. Material set while `Enabled` is off is refused rather than
ignored, because it is an operator who believes the connection is secured.
`InsecureSkipVerify` is the one way to accept any certificate at all.

| Driver | TLS is on with | Verification | What gives something up |
|---|---|---|---|
| `driver/redis`, `driver/goredis` | `rediss://`, or `Config.TLS.Enabled`; the cluster and sentinel forms are in [connection strings](connection-strings.md) | on | `TLS.InsecureSkipVerify` |
| `driver/memcached` | `memcacheds://`, or `Config.TLS.Enabled`; the server must be built with TLS support, and `New` refuses TLS over a lent client | on | `TLS.InsecureSkipVerify` |
| `driver/etcd` | `etcds://`, `Config.TLS.Enabled`, or `https://` endpoints; an `http://` endpoint beside TLS is refused | on | `TLS.InsecureSkipVerify` |
| `driver/nats` | `natss://`, `Config.TLS.Enabled`, or a `tls://` server address; `Config.TLS` beside a lent connection is refused | on | `TLS.InsecureSkipVerify` |
| `driver/consul` | `Config.HTTPS`, `?https=true`, or `Config.TLS.Enabled`; `CONSUL_HTTP_SSL=true` only with `ReadEnvironment` | on, and the environment cannot turn it off | `TLS.InsecureSkipVerify`; `InsecurePlaintext`: plain HTTP to an agent that is not on this machine |
| `driver/dynamodb` | always, unless an `http://` endpoint is named | on, by the AWS SDK | `InsecurePlaintext`: an `http://` endpoint that is not on this machine |
| `driver/bigtable` | always, unless `Emulator` is set or `ClientOptions` lend a connection of the caller's own | on, by the Google client library | `InsecurePlaintext`: an `Emulator` that is not on this machine |
| `driver/firestore` | always, unless `Emulator` is set; a connection lent in `ClientOptions` or a client lent in `Client` has the caller's own transport security, which the store does not inspect and never closes | on, by the Google client library | `InsecurePlaintext`: an `Emulator` that is not on this machine |

The plain schemes, `redis://`, `memcached://`, `etcd://` and `nats://`, are
plaintext by design and are accepted for any host, with any password in them
sent in cleartext; use the secure form for anything that leaves the machine.
The four drivers whose plaintext mode exists for local development — a Consul
agent on `127.0.0.1:8500`, DynamoDB Local on `localhost`, a Bigtable or
Firestore emulator beside the tests — accept it on the loopback interface, `localhost`,
`127.0.0.1` or `::1`, and refuse it anywhere else unless `InsecurePlaintext`
is set. A store's startup log record says `insecure_plaintext=true` while that
permission is in use, `insecure_skip_verify=true` for a NATS store with
verification off, and `emulator=true` for a Bigtable or Firestore store on an
emulator.

No driver reads the environment on a store's behalf unless asked. The Consul
client library's default configuration reads `CONSUL_HTTP_TOKEN_FILE`,
`CONSUL_HTTP_TOKEN`, `CONSUL_HTTP_AUTH`, the TLS variables and the Enterprise
namespace and partition; a Consul store builds its client from its `Config`
alone and removes from every request what the library took from there, and
`Config.ReadEnvironment` is the named opt-in to all of it.
[The Consul driver's page](drivers/consul.md) lists what each variable does,
and the startup record says `read_environment` and whether the ACL token came
from the environment. The Bigtable client library reads `BIGTABLE_EMULATOR_HOST`, which has the effect
`Emulator` has and which neither the loopback rule nor the startup record can
see; keep it out of any environment a production store is opened in.
`FIRESTORE_EMULATOR_HOST` is the opposite hazard: neither the Firestore driver
nor the generated client it speaks connects to the address it holds, so a
program that exports it and leaves `Emulator` empty would reach production with
its default credentials while its operator believes it is talking to an
emulator. The driver's `Open` therefore refuses, before any request, when the
variable is set and `Emulator` is empty, with a configuration error that names
the variable and not its value. It reads the variable only to refuse, which is
the one named exception to the rule that a constructor reads no environment
variable. `Config.Emulator` is the only way a Firestore store
reaches an emulator.

## What the design takes seriously

| Threat | What is done about it |
|---|---|
| hash flooding of the in-memory engines | seeded, randomised hashing |
| oversized inputs | length checks before allocation, and declared limits `validate` enforces before a request leaves the process |
| secrets in telemetry or error text | the rules above, checked by a gate |
| prefix confusion in the namespace wrapper | the prefix is applied and stripped in one place, and fuzzed |
| compression bombs | bounded decompression in `codec/compress` |
| malformed values and wire responses | fuzzed parsers on every wire format and the image loader |
| ambiguous writes | classified and never retried automatically |

## What it explicitly does not protect

**Key prefixing is not an authorization boundary.** `namespace.Prefix` scopes
keys so two subsystems do not collide. It does not isolate tenants, and a
caller that can reach the store can reach every key in the backend, prefix or
no prefix. Use separate credentials, separate databases or separate backends
for anything that is a security boundary.

**Secrets are not zeroized.** Go's runtime copies values during garbage
collection and stack growth. This library cannot guarantee that key or value
bytes are erased from process memory and does not claim to. If that matters,
the value should not be in a general-purpose store.

**There is no custom cryptography.** `codec/aead` uses standard library AEADs
with a versioned envelope and a key identifier so that keys can be rotated. It
encrypts values, not keys: a key has to be readable to be looked up, so an
encrypted store still discloses its key space to anybody who can enumerate it.

**An encrypted value is not bound to the key it is stored under.** The
associated data `codec/aead` authenticates is the envelope version and the
identifier of the encryption key; the store key is not in it, and nor is
anything about when the value was written, because a transform is given the
bytes of a value and nothing else. So anybody who can write to the backend,
without holding an encryption key, can copy or move a sealed value to another
key (under another namespace's prefix included), swap the values of two keys,
or put back a value a key held before, and each opens without an error. They
cannot read a value, alter one so that it still opens, or seal one of their
own.

An application for which that matters closes it itself:

- **Carry the key in the value.** Store a type that holds the key it belongs
  under, or a digest of it, and compare it with the key it was read under after
  every read. A value moved from another key fails the comparison, and being
  sealed, it cannot be edited to pass.
- **Carry a version in the value.** A counter or a time, checked against a
  record that the backend's writers cannot change, refuses an older value put
  back. Binding the store key would not stop a replay: an older value of a key
  was sealed for that same key.
- **Use a separate keyring** for values that must not be interchangeable, such
  as one per tenant, so that one's values do not open under another's.
- **Limit who can write to the backend.** Encryption protects what each value
  says, not which key holds it.

**`Unwrap` escapes the wrapper.** Unwrapping a namespaced or encrypting store
yields one without the namespace or the encryption, and writing through it
produces data the wrapper's own reads will not find or cannot decode. It is an
escape hatch and it escapes more than it looks.

## Supply chain

Every module's direct dependencies are pinned and checked against a committed
allowlist, and a dependency that is not on the list fails the build rather than
being noticed at review. The root module has none at all, tests included, which
a synthetic consumer proves by building against it and asserting its module
graph has exactly two lines.

Per-module vulnerability scans and commit-pinned actions are release
prerequisites. The release workflow is configured to generate Sigstore
provenance bundles, but coverage must be verified for each release. Check
each available bundle against the artifact digest and expected workflow
identity; neither a tag nor the workflow definition proves that an artifact
was attested.

## Reporting

Privately, through GitHub's private vulnerability reporting on the repository,
or by email to security@iqhive.com. Not in an issue, a pull request or a
discussion. The
[policy](https://github.com/iqhive/iqkvs/blob/main/SECURITY.md) has the
timelines.
