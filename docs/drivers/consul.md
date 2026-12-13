# The Consul driver

`driver/consul` keeps values in a Consul agent's key-value store, under a
prefix. It is Tier 2.

```go
store, err := consul.Open(ctx, consul.Config{Address: "127.0.0.1:8500", Prefix: "app/cache", Consistent: true})
```

Or `consul://:token@127.0.0.1:8500/app/cache?consistent=true`; the token
travels in a header, never in a URL.

## Transport security

`HTTPS: true`, or `?https=true`, dials the agent over TLS with its certificate
verified against the host's authorities, and `Config.TLS`, the configuration
every remote driver in this repository shares, names a private authority, a
client certificate and the name the agent's certificate must carry:

```go
store, err := consul.Open(ctx, consul.Config{
	Address: "consul.example:8501",
	HTTPS:   true,
	TLS:     consul.TLS{ServerName: "consul.example", RootCAFile: "/etc/billing/consul-ca.pem"},
	Token:   os.Getenv("BILLING_CONSUL_TOKEN"),
	Prefix:  "billing/",
})
```

`TLS.InsecureSkipVerify` is the one way to turn verification off. Without TLS
the agent is reached over plain HTTP, which `Open` accepts for an agent on this
machine, at `localhost`, `127.0.0.1` or `::1`, the address a local agent listens
on, or on a unix socket, and refuses for any other, because the ACL token
travels in a header and every key and value in the request. `Config.InsecurePlaintext` accepts plain
HTTP to another machine anyway; it is a field of Go source, no connection string
can set it, and the startup log record says `insecure_plaintext=true` while it
is in use. A client lent through `Config.Client` was built by the caller, none
of this reads it, and `TLS` or `ReadEnvironment` beside one is refused. The
package's `Example` is the whole production configuration.

## A unix socket

`Address: "unix:///var/run/consul/http.sock"` reaches an agent whose HTTP API
listens on a unix socket, and on Linux `unix://@name` reaches one in the
abstract namespace. The store dials the socket through its own transport,
through no proxy, so everything the rest of this page says about what a request
carries holds for a socket as it does for a port. The client library's
constructor reads a `unix://` address itself and would build a client of its
own for it, so the store hands the library the socket's name and keeps the
dialling to itself.

## The environment is read only when asked

A store that builds its own client builds it from its `Config` alone, which is
the design's rule that a constructor reads no environment variable. The
Consul client library's constructor still consults its default configuration,
and what it could take from the environment there, a token and an Enterprise
namespace and partition, is removed from every request before it is sent, so
none of the variables below changes what such a store sends.

`Config.ReadEnvironment` is the opt-in, for a program that wants the
environment the `consul` command reads. With it set:

| Variable | Effect on a store that builds its client with `ReadEnvironment` |
|---|---|
| `CONSUL_HTTP_ADDR` | none: `Config.Address` is required and replaces it |
| `CONSUL_HTTP_TOKEN_FILE`, `CONSUL_HTTP_TOKEN` | the ACL token sent when `Config.Token` is empty, the file's contents first |
| `CONSUL_HTTP_AUTH` | HTTP basic authentication, `user:password`, added to every request |
| `CONSUL_HTTP_SSL` | `true` dials TLS as `HTTPS` does, and satisfies the plain-HTTP rule |
| `CONSUL_CACERT`, `CONSUL_CAPATH` | the certificate authority an agent's certificate is verified against, when `Config.TLS` names none |
| `CONSUL_CLIENT_CERT`, `CONSUL_CLIENT_KEY` | a client certificate, when `Config.TLS` names no material |
| `CONSUL_TLS_SERVER_NAME` | the name the agent's certificate must carry, when `Config.TLS` names no material |
| `CONSUL_HTTP_SSL_VERIFY` | none: `false` there does not turn verification off |
| `CONSUL_NAMESPACE`, `CONSUL_PARTITION` | the Enterprise namespace and partition the keys are read and written in |

Without it a store reaches the agent's default namespace and partition; a
program that needs another lends a client it built itself. The startup log
record says `read_environment`, where the ACL token came from,
`acl_token=config`, `environment` or `none`, and whether `CONSUL_HTTP_AUTH`
supplied basic authentication, because those are the credentials a reader of
the configuration cannot see. Neither the record nor any rendering of the
configuration carries a credential.

## Versions and batches

A key's version is its modify index. `Create` and compare-and-swap are the
agent's own check-and-set. Compare-and-delete is an index check and a delete in
one transaction, because the agent's own conditional delete reports success for
a key that is already gone. Batches are KV transactions of up to sixty-four
operations, and the atomic batch is one transaction. A scan is one listing,
which the agent answers at one index, so it is a snapshot, in byte order.

## Keys

A key travels in a URL path, so it is UTF-8 with no empty, `.` or `..` segment;
anything else is refused before a request.

## Watching

A watch compares successive blocking-query listings, so it sees states: a key
written twice between two answers is one event, and a write of the value a key
already holds is none. It is best-effort and does not resume. Closing the store
ends every watch with `ErrClosed` and interrupts the blocking query it has in
flight, rather than waiting for the agent to answer it, which it does only
when the prefix changes or `WatchWait` has passed.

## Connections

A store that builds its own client keeps a pool of connections to the agent,
the client library's pooled configuration, and reuses them between requests.
`Close` closes the idle ones at once, whatever else is in flight, and interrupts
every watch's blocking query. Every other connection is closed once no request
on the store's client is in flight, over HTTP/1.1 and over the HTTP/2 an HTTPS
agent offers alike, so a store that has been closed and whose calls have
returned holds no connection. A client lent through `Config.Client` is the
caller's, and so are its connections: `Close` closes none of them, except that
interrupting a watch's query over HTTP/1.1 closes the connection the query was
on, as cancelling any request does; over HTTP/2 it resets only that query's
stream.

## What it does not do

No per-key expiry: a session's TTL releases locks and is not one. No exists
check without reading the value, no previous value on a watch event. A store
with no prefix does not offer `Clear`.

## A production configuration

The package's `Example`, in
[`driver/consul/example_test.go`](https://github.com/iqhive/iqkvs/blob/main/driver/consul/example_test.go), is the
configuration the driver report's ninth item asks a driver to publish. It talks to the
agent's HTTPS port with `HTTPS` on and the certificate verified, against the
host's authorities or the one `CONSUL_CACERT` names, and reads the token from
the environment. The configuration has no timeout of its own, so `Open` is
given a context with a deadline and `iqkvs.WithTimeout` bounds every operation
after it. `Consistent` is set, and a strict `iqkvs.Require` asks for the
linearizable reads it gives. Its enumeration carries a limit.

`go test` compiles it and does not run it, because running it needs an agent.
`TestTheExampleShowsWhatASecureConfigurationNeeds` reads its source and fails
the build when one of those clauses leaves it.

## Where the detail is

[`driver/consul/MAPPING.md`](https://github.com/iqhive/iqkvs/blob/main/driver/consul/MAPPING.md).
Its conformance suite runs under `IQKVS_IT` against the pinned
`hashicorp/consul` image.
