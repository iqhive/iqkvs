// Package etcdbench holds the etcd driver's raw-client-versus-adapter cells.
//
// They carry no identifier. the driver report's eleventh item asks every Tier 1 driver
// for a comparison between its adapter and the client that adapter is built on,
// and the design names an identifier for the Redis comparison and for the
// memcached one and none for this. So the registration lists nothing under
// Provides and says so, rather than borrowing etcd lease allocation or etcd batched reads, which are
// the lease strategies and the batched-read forms and are computed from other
// cells entirely.
//
// It is a package of its own rather than a file in the cells package, for the
// reason every driver's bench package is: the cells package measures the memory
// engines and takes no network client, and a reader running the memory sweeps
// should not be linking a cluster client to do it. It is in the development
// module rather than beside the driver, unlike the lease and batch suites whose
// registrations sit in the same file as this one's, because these cells need no
// cluster of the driver's own making: they need the server the integration
// stack publishes, which this module can already name.
//
// Two properties of this backend shape what the cells can assert, and both are
// stated where they apply rather than discovered by a reader of a table.
//
// The byte figure is a model here rather than an observation. Both arms speak
// one protocol, which is the condition section 8 puts on comparing the
// bytes, but an etcd reply carries the key's modification revision beside the
// value, as a variable-width integer, and two arms that wrote the same keys at
// different moments are answered with different revisions. A count taken from
// the sockets is therefore not an agreement between the two arms even when they
// held one conversation, so the cells charge a model, the column says it is one
// and nothing is asserted about it. What the cell holds the arms to instead is
// the round trip count, which is counted where the requests are issued.
//
// That last sentence is this suite's alone. A round trip here is derived from
// what the statistics handler saw the transport begin, so a store that divides
// one batch into two transactions reports two waits where the client it is
// measured against reports one, and the cell refuses the pair. The Redis and
// memcached suites charge a wait at the call site of each portable operation
// instead, which reads the same on both of their arms whatever either arm did,
// so their fixtures declare the figure unobserved and their rows carry it under
// a name beginning model-. A reader comparing a round trip column across the
// three suites is comparing one measurement with two models.
//
// The goroutine half of the shape's sweep is written and skipped. A preparation
// populates the shape's keyspace one key at a time through the arm's own client,
// an etcd write is a quorum commit the cluster persists before it answers, and
// the guard a parallel cell's setup runs under is the share of the cell budget
// that a setup the iteration ramp repeats gets. Those cells therefore skip with
// that reason rather than failing the guard in the middle of a campaign, and the
// registration selects the cells that can run. The test in suite_test.go that
// offers the registry the shape those cells would need is where the same thing
// is said from the other side, by the registry rather than by this comment.
//
// Both halves of the topology sweep run. The standalone half reaches the pinned
// single server and the cluster half reaches the three-member service, with one
// client holding all three members' addresses, which is what a deployment's
// client holds and what makes the row more than a standalone row with a longer
// server behind it. The cluster half was skipped through the first campaign on
// the ground that the stack defined no such service, which it had defined since
// before the commit that campaign recorded itself at, and the registration
// charged the projection for both halves throughout: a run that produced half
// its rows therefore read as a suite that had been charged generously rather
// than as a sweep that had not been taken.
//
// The cells of a topology are measured on clients the family opens once. The
// framework calls a leaf once at an iteration count of one and again for every
// repeat, and the shape opens both arms of every cell, so a suite that opened a
// client where each cell asks for one pays a socket, a handshake and the health
// check the client is opened with on every one of those calls, against a member
// that commits before it answers. This client holds a smaller pool than a
// pooling Redis client does, so this suite has not walked the machine's
// ephemeral port range the way the memcached suite once did; what it was paying
// was the dialling. So a client is opened once for the cells that share a
// deployment and released when the sweep reaches the other topology. armCache
// says how, and three tests in inprocess_test.go decide it: that the cells of a
// deployment are handed one client, that a cached arm is still refused when its
// connection count moves, and that a cell reports the same figures whichever
// cell the family ran before it.
//
// The cells skip when the integration stack is not meant to be up, so an
// ordinary verify with no container running passes. What has also run is the
// apparatus, against an in-process cluster in inprocess_test.go: which arms the
// fixture builds, that the two arms of a cell hold one conversation, and that
// the cell refuses them when a configuration on one arm makes them hold two.
// No figure from that run may be published, because a server in this process is
// not the pinned server a campaign measures.
//
// The package holds no exported identifier and is empty outside its test files,
// which is what a benchmark package is: `go test` compiles the cells, and the
// suite registration in dev/bench/suites names this import path.
package etcdbench
