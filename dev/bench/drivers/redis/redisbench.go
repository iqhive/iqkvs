// Package redisbench holds B-RD-01, the Redis client comparison criterion
// criterion 38 is decided from.
//
// It is a package of its own rather than part of the cells package, for the
// reason every driver's bench package is: the cells package measures the memory
// engines and takes no network client, and a reader running the memory sweeps
// should not be linking two Redis clients to do it.
//
// What makes this suite different from every other driver's is that it has four
// subjects rather than two. Every Tier 1 driver owes a raw-client-versus-adapter
// comparison, which is one client against the adapter over it; criterion 38 asks a
// further question, which is which of two client libraries a caller with no
// existing one should prefer. So the sweep runs the shape twice, once for each
// library, and each run has its own raw arm and its own adapter arm. The four
// are interleaved inside one process and one invocation, because the benchmark policy
// concluded that this machine cannot gate on a difference between runs: a number
// from one run and a number from another are not comparable here, so the only
// comparison offered is one in which every subject meets the same noise.
//
// Both drivers ship permanently whichever way the comparison falls. Section 34
// is explicit that the loser is not deleted: the benchmark recommends one of
// them in the documentation, and a caller who already owns the other client
// library has a valid reason to ignore the recommendation. That is why this is a
// comparison and not an elimination, and why neither driver's documentation
// waits on it for anything except the recommendation itself.
//
// The cells of a column are measured on clients the family opens once. The
// framework calls a leaf once at an iteration count of one, again for every
// step of the ramp a cell that fans out counts its iterations with, and again
// for every repeat; the shape opens both arms of every cell; and the pooling
// library's arms hold a connection for each processor a benchmark may take. A
// suite that opened a client where each cell asks for one therefore asks the
// machine for that pool over and over, and the kernel holds every socket it
// gives back for as long as its recycling delay, which is what ended the first
// campaign run of the memcached suite. So a client is opened once for the cells
// that share a library and a deployment and released when the sweep reaches the
// next column. armCache says how, and three tests in inprocess_test.go decide
// it: that the cells of a column are handed one client, that a cached arm is
// still refused when its connection count moves, and that a cell reports the
// same figures whichever cell the family ran before it.
//
// What runs with no container is the apparatus. The assertion each cell makes
// about its two arms is driven against an in-process Redis, in
// inprocess_test.go: which library each cell's fixture builds, that the two
// arms of a cell hold one conversation with the server, and that the cell fails
// rather than reports when a configuration on one arm makes them hold two. What
// those tests do not produce is a figure anybody may publish, because an
// emulator in this process is not the pinned server a campaign measures, and
// what they cannot decide at all is the cluster half, since the emulator
// answers as one node whatever it is asked. The claims the cluster cells rest
// on are held against the stack instead, in cluster_test.go.
package redisbench
