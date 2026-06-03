// Package natsbench holds the NATS driver's raw-client-versus-adapter cells.
//
// The raw arm is a program written against nats.go's jetstream key-value API;
// the adapter arm is the same operations through driver/nats with raw keys.
// The server is nats-server, started inside the benchmark process with
// JetStream in memory, and reached over a loopback socket, so a figure here is
// the client, the adapter and a round trip, and says nothing about a
// replicated cluster.
//
// The seam figures are charged at the call site, one wait per portable
// operation on both arms, as the Redis and memcached cells charge them: the
// client library does not report per-caller requests, so the round trip and
// request columns are a model, and the table names them so.
//
// The two arms do not read the same way, and the difference is part of what
// the row measures: the raw arm's Get is the client library's, a direct get
// that any replica may answer; the adapter's is a message get from the
// stream's leader, which it uses so that a read sees every write that has
// returned, and which carries the headers expiry needs.
package natsbench
