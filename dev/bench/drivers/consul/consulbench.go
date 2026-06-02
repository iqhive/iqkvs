// Package consulbench holds the Consul driver's raw-client-versus-adapter
// cells.
//
// The raw arm is a program written against github.com/hashicorp/consul/api's
// KV client, Get and Put under a prefix; the adapter arm is driver/consul
// under a prefix of its own on the same agent, the dev-mode agent
// dev/integration/compose.yml pins. Both read consistently.
//
// What the difference prices is mostly the adapter's batch read, which is a
// transaction of get-or-empty operations where the raw arm's is a Get per key,
// and a write, which is the same Put on both. The seam figures are charged at
// the call site, as the Redis and memcached cells charge theirs, and the
// connection column is a model, because the client pools connections in its
// HTTP transport.
package consulbench
