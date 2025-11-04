// Package memcachedbench holds B-MC-01, the memcached driver's cells.
//
// It is a package of its own rather than a file in the cells package because
// of what it links. The cells package measures the memory engines and takes no
// network client; this one takes the memcached driver and the maintained client
// it adapts, and a reader running the memory sweeps should not be linking a
// socket library to do it.
//
// Everything here needs a server. The cells skip when the integration stack is
// not meant to be up and when a run is short, so an ordinary verify passes with
// no container running, and what a campaign records for a suite whose backend
// is absent is the runner's decision rather than this package's.
//
// All four of the figures the design asks a remote cell for are
// reported on all four protocols, and the connection count is the one that took
// the longest to get there. An overhead cell holds its two arms to the
// connections they used. The three wire implementations this driver writes
// itself dial through a dialler no configuration field or option reaches, so
// nothing here counts their dials and the driver has to say: what it publishes
// is how many connections a store opened for the operations its callers issue,
// which is a total taken at the dial like the maintained client's and leaves
// out the connection a protocol that cannot read a remaining expiry keeps for
// its diagnostics. Both arms of a cell then report the same kind of figure and
// the shape can hold them to it.
//
// The count is also what says that a pool was opened before a cell was timed.
// Every arm keeps one idle connection for each goroutine of its cell and opens
// them in the preparation, because a pool narrower than the cell closes a
// connection whenever a goroutine finishes while the free list is full and
// dials whenever the next finds it empty: its dialling is then a share of the
// operations rather than a fixed cost, every one of those dials is inside the
// timed region because a handle here opens nothing, and the sockets they leave
// hold the machine's ephemeral ports. That is what ended the first campaign run
// of this suite, and TestEveryArmOpensItsPoolBeforeTheCellIsTimed is what
// decides it.
//
// Opening a pool once for each goroutine is not the whole of that bill. The
// framework calls a parallel cell's body again for every step of its iteration
// ramp and again for every repeat, and the overhead family has a cell for every
// operation, value size and width on each of four columns, so an arm opened
// where the cell asks for one is a width of sockets opened over and over. The
// cells are therefore measured on clients the family opens once and keeps,
// bounded so that no more of them are open at a time than a server accepts;
// armCache says how, and TestTheFamilyOpensOnePoolPerColumnRatherThanOnePerCell
// is what decides it.
//
// The package holds no exported identifier and is empty outside its test files,
// which is what a benchmark package is: `go test` compiles the cells, and the
// suite registration in dev/bench/suites names this import path.
package memcachedbench
