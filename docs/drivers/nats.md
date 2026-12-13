# The NATS driver

`driver/nats` keeps values in a NATS JetStream key-value bucket: a coordination
store with revisions and watches. It is Tier 2.

```go
store, err := nats.Open(ctx, nats.Config{
	Servers:        []string{"nats-0.internal:4222", "nats-1.internal:4222"},
	Bucket:         "config",
	Username:       "billing",
	Password:       os.Getenv("NATS_PASSWORD"),
	TLS:            nats.TLS{Enabled: true, RootCAFile: "/etc/billing/nats-ca.pem"},
	ConnectTimeout: 2 * time.Second,
})
```

Or `natss://user:pass@nats.internal:4222/config`, which is the same with TLS on
and the server verified against the host's certificate authorities;
`nats://user:pass@nats.internal:4222/config` is plaintext. A server that
authenticates by token takes `natss://token@nats.internal:4222/config`: a
userinfo with no password is a token, as the client library reads it, and it
lands in `Config.Token`, which is refused beside a user name. A user with an
empty password therefore cannot be written in a connection string; set
`Username` in Go. The package's
`Example` is the whole production configuration: TLS, bounds on dialling and on
every call, a strict `iqkvs.Require` and an enumeration with a limit.

## Transport security

`Config.TLS` is the transport security every remote driver in this repository
configures the same way. The `natss` scheme turns it on, and so does a server
written as `tls://host:4222`, which the client library reads as an instruction
to secure every server in the list. Once it is on, the server's certificate is
verified: against the host's authorities, or against the private one
`TLS.RootCAFile` or `TLS.RootCAPEM` names. `TLS.ClientCertFile` and
`TLS.ClientKeyFile` supply a client certificate for a server that verifies
clients. `TLS.InsecureSkipVerify` is the only way to turn verification off; it
is a field of Go source, no connection string can reach it, and the store's
startup log record says `insecure_skip_verify=true` when it is set.

A server that requires TLS is dialled over TLS even by a configuration that did
not ask for it, because the client library switches, and it is verified the
same way, so a certificate nobody vouches for is refused rather than accepted.
A lent `Config.Conn` was secured, or not, by whoever dialled it, and `Config.TLS`
beside one is refused.

Every credential is redacted wherever the configuration or the store is
printed: the password and token fields, and a password or a token written into
a server address as `nats://user:password@host` or `nats://token@host`. The
startup log record says `auth=token`, `user`, `none` or `lent`, and never what
the credential is. The connection
`Store.Conn` returns is the client library's own and keeps its options, the
credentials among them, in fields a printer reaches, so print the store rather
than the connection.

## What it is for

Configuration, leader-elected state and anything else a set of services reads,
changes with a revision check, and watches. Its conformance suite runs in every
build against a server started inside the test process.

## Revisions

A key's version is its revision, the stream sequence of its last message.
`Create` and `CompareAndSwap` are the server's own check: a publish names the
revision it expects and is refused if the key has moved. `Replace`,
`CompareAndSwapValue`, `Increment` and `Swap` are a read and such a publish,
repeated if refused, up to `CASAttempts` times.

Every read of a key goes to the stream's leader, even on a bucket that allows
direct gets, which any replica may answer from behind a write that has already
returned. A user with restricted permissions needs
`$JS.API.STREAM.MSG.GET.KV_<bucket>`.

## Keys

A key is part of a subject, so by default it is letters, digits and `-/_=.`,
with no empty token between dots, and anything else is refused before a request
is sent. `KeyEncoding: nats.KeyEncodingBase64URL` accepts any key and encodes
it, which other clients of the bucket then see.

## Expiry

Per-key expiry is the message's own TTL, which the server enforces, and it is
offered only when the bucket allows per-message TTLs and keeps one message per
key (`History: 1` with a `LimitMarkerTTL`, in the client library's terms). A
bucket that keeps history refuses an expiry, with delete markers or without,
because the server would remove the expired value and leave the one before it
as the key's value. Touching or persisting a key writes it again, with a new
revision.

The longest expiry is 36,500 days, published as `TTL.Max`, and a longer one is
refused with `ErrInvalidTTL`. The server keeps an expiry as nanoseconds since
1970, and one that ends after 2262 removes the value at once.

## Watching

A watch is revisioned: `FromVersion` resumes after a revision you saw. A
bucket keeps bounded history per key, so a resumption across a change the
stream no longer holds opens with `EventResyncRequired` rather than a silent
gap. A running watch that falls so far behind that the bucket discards changes
before they are delivered gets `EventLagged` with how many messages it missed.
That count covers the whole bucket, changes outside the watch's `Prefix` or
`Keys` included. Closing the store ends its watches with `ErrClosed`, over a
lent connection too.

## What it does not do

No batch and no transaction, no ordered or consistent scan, no previous value
on a watch event, no `Len` or `Clear`, no empty key. Construction creates
nothing: the bucket must exist.

## Where the detail is

[`driver/nats/MAPPING.md`](https://github.com/iqhive/iqkvs/blob/main/driver/nats/MAPPING.md).
