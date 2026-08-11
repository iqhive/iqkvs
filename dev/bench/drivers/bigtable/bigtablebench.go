// Package bigtablebench holds the Bigtable driver's raw-client-versus-adapter
// cells.
//
// the driver report's eleventh item asks every driver in a module of its own for a
// benchmark that prices the adapter against the client library it is built on.
// Bigtable's is cloud.google.com/go/bigtable, so the raw arm is a program
// written against that client the way the incumbent wrote its Bigtable
// backend, and the adapter arm is the same operations through driver/bigtable.
//
// The server is bttest, the in-memory Bigtable the client library ships and
// the gcloud emulator is built from, started in this process and reached over
// a loopback socket. It is not Bigtable: it has no tablets, no replication and
// no disk, so a figure here is the cost of the client, the adapter and a gRPC
// round trip, and says nothing about a production instance. That is the right
// thing for this row to measure, because the adapter's cost is the question
// and the server is common to both arms.
//
// Three of the four seam figures of section 10 are counted at the transport,
// by a gRPC statistics handler both arms' connections are built with: the
// connections each arm dialled, and the requests each handle made, which a
// request's context carries to the handler. The wire bytes are not compared.
// The adapter's write sends more than the raw arm's on purpose: it deletes the
// column's older cells and any counter in the same mutation, which is how it
// keeps one cell per key where the incumbent let versions accumulate, and a
// comparison that required equal bytes would refuse the difference the row is
// partly about.
package bigtablebench
