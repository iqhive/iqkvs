// Package nats stores values in a NATS JetStream key-value bucket: a
// coordination store with revisions, watches and per-key history, Beta.
//
//	store, err := nats.Open(ctx, nats.Config{Servers: []string{"localhost:4222"}, Bucket: "config"})
//
// Example, in example_test.go, is a production configuration: transport
// security on and verified, a bound on dialling, a stated requirement and a
// bounded enumeration.
//
// It is held to the driver report of the design, docs/writing-a-driver.md in
// this repository, by the report in driverreport_test.go, which runs against a
// server started in the test process.
//
// # The model
//
// A key is a subject token and its value is the last message on the subject.
// A message's stream sequence is the key's revision, so versions are native,
// and a publish can require the key's last revision to be a given one, so
// Create and compare-and-swap are the server's comparison rather than this
// driver's. Replace, value compare-and-swap, Increment and Swap are a read and
// such a publish, repeated when the key moved in between; Config.CASAttempts
// bounds the repetition.
//
// # Backend version window
//
// Servers with JetStream, 2.10 and later; per-key expiry needs per-message
// TTLs, which arrived in 2.11. The client library is the
// github.com/nats-io/nats.go version this module's go.mod requires, recorded
// for each release in compatibility.json, and the tests run the
// github.com/nats-io/nats-server/v2 version it requires in process.
//
// # Unsupported capabilities
//
// Keys are restricted to subject-token characters, so the empty key and binary
// keys are refused, before anything is sent. A bucket's keys have no order, so
// ordered, range, reverse and consistent scans are refused. There is no
// existence test that does not read the value, no batch, no transaction, no
// Len, Clear or Flush, and a watch carries no previous value. MAPPING.md says
// why for each.
//
// # Backend configuration the descriptor depends on
//
// The bucket's stream configuration, read at Open. Per-key expiry is offered
// only when the bucket allows per-message TTLs and keeps one message per key,
// because an expired value in a longer history uncovers the one before it,
// delete markers or not.
// Durability follows the storage type and the replica count, and retention
// says the backend decides when the bucket has an age, size or count limit.
// Construction creates nothing: the bucket must exist.
//
// # Transport security
//
// [Config.TLS] secures the connection, and the natss scheme, or a server
// written as tls://host:port, turns it on. Once it is on the server's
// certificate is verified against the host's certificate authorities, or
// against the one TLS.RootCAFile or TLS.RootCAPEM names, and a client
// certificate for a server that authenticates clients by one is set beside it.
// TLS.InsecureSkipVerify is the one way to turn verification off; it is a
// field of Go source, and no connection string can reach it. A server that
// requires TLS is dialled over TLS whatever the configuration says, because
// the client library switches to it, and verified the same way.
//
// # Connection strings
//
//	nats://localhost:4222/config
//	natss://user:password@nats-0.example:4222,nats-1.example:4222/config?name=billing
//
// The scheme says whether the transport is secured and the path is the bucket.
// A userinfo with a password is a user and a password; one with no password,
// natss://token@nats-0.example:4222/config, is a token, which is how the
// client library reads it and what Config.Token holds. Either is redacted
// wherever the configuration, the string or an error is printed.
//
// # The native escape hatch
//
// KeyValue returns the jetstream.KeyValue and Conn the *nats.Conn. A lent
// connection is the caller's and Close leaves it open. The connection keeps the
// options it was dialled with in its exported Opts field, the password and any
// token among them, and nothing in this repository can change a type it does
// not declare: print the store or its Config, which render every credential as
// a marker under every verb, as JSON and through log/slog, rather than the
// connection.
package nats
