// Package firestorebench holds the Firestore driver's raw-client-versus-adapter
// cells.
//
// The raw arm is a program written against the client library's high-level
// Firestore client the way a caller without this library would write one: a
// document's Get, a Set of a document holding the value in one bytes field,
// and GetAll for a batch, on a collection of its own. The adapter arm is
// driver/firestore in its default configuration over another collection of
// the same project. The server is the Firestore emulator from
// dev/integration/compose.yml, so a figure here prices the client library,
// the adapter and a loopback gRPC round trip to an emulator, and says nothing
// about the service.
//
// What the difference prices is mostly what the driver does that the raw arm
// does not: a key is encoded into a document ID and decoded back, a read asks
// for the expiry field beside the value and judges it, a write carries the
// expiry field's presence in its mask, and every call turns the client's own
// retries off. The seam figures are charged at the call site, as the DynamoDB
// cells charge theirs, because neither arm's client reports per-caller
// requests; each arm dials one connection, which is what the connection column
// reports.
package firestorebench
