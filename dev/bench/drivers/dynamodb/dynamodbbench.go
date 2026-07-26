// Package dynamodbbench holds the DynamoDB driver's raw-client-versus-adapter
// cells.
//
// The raw arm is a program written against the SDK's DynamoDB client the way
// a caller without this library would write one: GetItem and PutItem on a
// table of a key and a value. The adapter arm is driver/dynamodb over a table
// of its own in the same server. Both read strongly consistently. The server
// is DynamoDB Local from dev/integration/compose.yml, so a figure here prices
// the SDK, the adapter and a loopback HTTP round trip, and says nothing about
// the service.
//
// What the difference prices is mostly what the driver writes that the raw arm
// does not: a write is an UpdateItem with a condition and a version counter,
// where the raw arm's is a PutItem of two attributes, and a read decodes the
// version, the life and the expiry beside the value. The seam figures are
// charged at the call site, as the Redis and memcached cells charge theirs:
// the SDK does not report per-caller requests, and it pools connections in its
// HTTP client, so the connection column is a model too and is not compared.
package dynamodbbench
