// Package redisdecisions holds Redis deletion, Redis compare-and-swap and Redis watch delivery, the three suites
// the Redis driver's own criteria are argued from.
//
// It is separate from the package next door, which holds B-RD-01. That suite
// compares two client libraries and two adapters over them, so every cell of it
// runs four subjects in the raw-client-versus-adapter shape the harness owns.
// These three compare nothing between libraries at all: each of them asks what
// one driver should do with one backend, so the shape is the decision's rather
// than the harness's, and a reader who ran the client comparison has not run
// any of these. Keeping them apart is also what lets a run name which of the
// four questions it answered, since a suite is the unit a decision
// cites.
//
// The three questions, each a criterion of the Redis client choice:
//
// criterion 37 is which command removes a key. UNLINK exists so that a value which is
// expensive to free is freed in a thread other than the one that answered, and
// a server decides which values those are by an object's free effort rather
// than by the bytes it holds; a string's free effort is one however long the
// string is, and every value either Redis driver writes is a string. So both
// commands free in the thread that answered, at either size, on the servers
// this repository pins. BenchmarkRedisDeleteCommand is Redis deletion and reports
// latency by value size, which is the benchmark criteria's criterion, at the two sizes the
// design names; the sweep is what says the size does not separate the
// two commands here rather than what finds the point at which it does.
//
// criterion 34 is which of five compare-and-swap strategies a caller should get by
// default. BenchmarkRedisCASStrategy is Redis compare-and-swap and reports round trips,
// retries, script-cache reloads and storage overhead beside the time, because
// the criterion is the fewest round trips among the strategies that pass
// conformance everywhere, in that order, and a candidate that is quick and does
// not pass conformance is not a candidate.
//
// criterion 39 is which of two sources a watch is built on.
// BenchmarkRedisWatchSource is Redis watch delivery and measures how long a change takes to
// reach a caller and how many changes never reach one, against a ground truth
// this package records as it writes.
//
// # What no cell here claims
//
// Each suite carries one limit that is a property of the measurement rather
// than of the tree, and each cell says so in a line of its own output rather
// than leaving a reader to infer it from a number.
//
// Redis deletion measures a reply, and on these servers nothing is left behind it. A
// client-side stopwatch around either command times the round trip and the
// removal and would not see a free handed to another thread, and there is none
// to see here: the server chooses that thread by an object's free effort and a
// string's effort is one however long the string is. What the cells therefore
// cannot reach is the case UNLINK was added for, which is a value whose free
// effort exceeds the server's threshold. That is an aggregate past its compact
// encoding, no command this driver sends creates one, and a keyspace holding
// one through the escape hatch is where a deployment decides this beside a
// server whose own latency statistics can be read. Each cell also prints what
// the server answers for lazyfree-lazy-user-del, because a server with it on
// answers a DEL the way it answers an UNLINK and a pair of rows taken there
// would be one behaviour measured twice.
//
// Redis compare-and-swap cannot reach every server its criterion names, and the clause is
// narrower than it reads. "Everywhere" is Valkey 9 and a three-node cluster as
// well as the servers the integration stack pins; this suite has no server axis
// and every cell of it opens the one service its registration names, so what it
// measures is the cost of the candidates on one deployment and a default read
// off it is provisional on the other two. What the suite records instead is
// derived rather than asserted: the census asks the server it opened what it is,
// and each cell prints the deployments of the criterion that no server of the
// run answered as, beside what it did reach. A run that reached one of them
// prints one line fewer. Giving the suite the server axis is what would let the
// lines disappear altogether, and it is a sweep somebody has to pay the campaign
// ceiling for rather than a sentence anybody can edit.
//
// Redis deletion's rows are also a figure about a database rather than about a prefix
// wherever they carry an enumeration. The prefix removal enumerates before it
// removes and an enumeration walks every key of the database whatever pattern it
// carries, so those cells measure in a database of their own and report how many
// keys it held, rather than reporting whatever a shared one had been left
// holding.
//
// Redis watch delivery measures two best-effort sources and presents neither as what a
// revisioned watch does. A keyspace notification carries no value and arrives
// over publish and subscribe, so nothing is delivered while the subscription is
// down; a RESP3 invalidation is a statement about this connection's cache
// rather than about the keyspace, so it says nothing about a key this process
// never read. Neither is equivalent to etcd, and the cells report loss rather
// than assuming there is none.
//
// # What has been run
//
// Every cell of the three that this deployment can run has run against the
// pinned Redis 8.2 service of dev/integration/compose.yml, once, at the loop
// its registration declares. Four cells did not run at all, and the paragraph
// below names them: a cell that skipped did not reach the server, did not seed
// and did not sweep, so counting it among the cells that ran would be counting
// a measurement nobody took. That run is evidence about these suites rather
// than about the driver: what it decides is that the cells which ran reach a
// server, seed what they remove, remove what they seeded, report the figures
// their criteria name and sweep the keys they wrote. It is also the run that
// first answered the two things an emulator cannot answer. The large value size
// of Redis deletion is one: those cells are driven in process as well, and what they
// decide there is the wiring rather than the figure, because an emulator copies
// a value by handing on the string it already holds and frees one the way Go
// frees anything. The tracking cells of Redis watch delivery are the other: they need a
// server that tracks what a connection reads and invalidates it, which the
// emulator does not do at all, and against a real one the cell whose key is
// cached reports the staleness window it is written to report.
//
// That server also settled which of Redis compare-and-swap's candidates it can run, and the
// four cells that did not run are its. The function candidate refuses because
// the library is not loaded, which is the deployment a constructor may not
// perform; the native candidate refuses because this server's own documentation
// of SET does not name the comparing modifier. Both refusals are the
// unsupported class, both become a skip at each of the two contention levels,
// and the three candidates that need nothing deployed run at both levels.
//
// # What a skip leaves behind, and what the cells print instead
//
// A skipped benchmark prints nothing a campaign keeps. Not the name, not the
// reason, not a line: the framework prints a skipped sub-benchmark only when
// the run is chatty, and the runner does not make it chatty. So the first
// campaign published three of criterion 34's five candidates with nothing anywhere
// saying that two were missing, and the two that were missing are the two that
// cost one command, which is the first term of that suite's own criterion; and
// it published three of Redis watch delivery's four cells with no trace of the fourth, which
// was the one criterion 39 turns on. Both are now carried by cells that do run, since a
// running benchmark's log does reach a campaign's raw file.
//
// Redis compare-and-swap takes a census: the first cell of a run that reaches the server opens
// every strategy once, and every cell of that run prints which of them refused,
// what each refusal said and how many of criterion 34's candidates the table beside it
// covers. Redis watch delivery's fourth cell no longer skips. Nothing is delivered for a key
// this connection never read, so there is no delivery to time, and what it
// measures instead is what a caller has to do about that silence, which is read
// the key; its row reports that read under a name of its own and reports that
// no answer came from the cache, which is the fact criterion 39 rests on.
//
// What is still owed is what no cell here has reached. Redis compare-and-swap's criterion
// names Valkey 9 and a three-node cluster, and every cell of these suites opens
// the one service its registration names, so no cell has run against either
// whatever the compose file has grown since. Each cell prints them as untested,
// and the lines are computed from what the server answered rather than written
// out: the census reads the implementation, the version and the member count
// off the deployment it opened, and a line is printed for a deployment of the
// criterion that no server of the run matched. The old pair of sentences
// under-claimed, which made nothing published wrong and made nothing about them
// checkable either: they would have printed unchanged beside a raw file full of
// cluster rows. The cluster line still says what a cluster would need first,
// which is a hash tag on keys whose version key has to reach the same node. The
// two candidates that refuse above have been measured nowhere, so no table yet
// covers five.
//
// The apparatus is driven with no container as well, and inprocess_test.go says
// how much of it. Every cell of Redis deletion runs end to end, at both value sizes,
// because the emulator copies a value by handing on the string it already
// holds rather than by moving its bytes, so the large cells ask it for no
// transfer the small ones do not, and the size that reaches the wire is still
// the size the check reads; three of Redis compare-and-swap's five candidates run at both
// contention levels, which are the three that need nothing an operator
// deployed; and both of
// Redis watch delivery's feed cells run against a server made to publish a notification for
// every write, which a real Redis does and the emulator does not. The parts no
// in-process server can answer are driven from the refusing side instead: the
// two candidates that need a deployment, and a watching store on a server that
// publishes nothing, each refuse, and what the tests read is the class of the
// refusal, because that class is what a cell turns into a skip rather than a
// failure.
//
// Those in-process runs decide the axes as well as the apparatus, which is the
// difference between a cell that ran and a cell that measured what its name
// says. A row's command, its call site, the size of the values it removed, the
// strategy it opened, the version that strategy was asked to keep and the
// buffer its consumer subscribed with are all in the name and in nothing a
// reader of the result can see, so each is read back: the command and the call
// site from what the server was sent, the size from the length of the one value
// the server copies the pool from and from every key of that pool being copied
// and removed on every iteration, the strategy from the mode the store the cell
// opened reports, the version from the shape of that same store and from the
// overhead its own row reports, and the buffer from whether the consumer named
// for falling behind lost anything to this driver's ring. A wiring that sent
// the other command, removed through the other call site, seeded the other
// size, opened the other strategy, forgot to ask for the version or subscribed
// with the other buffer fails those checks, and would otherwise publish a table
// no reader could tell from the truth.
//
// What a cell says about itself while it runs is visible to those tests, and
// for one shape of cell it was not. A cell that counts its iterations with
// b.Loop is called once, so a failure at any iteration stops the framework
// before it records anything and the count comes back as nought, which is why a
// check written against the count held the cells of Redis deletion and Redis watch delivery. A cell
// that counts with b.N is called again for every larger count of the ramp, and
// the count of the last call is recorded whatever that call said; the framework
// also hands a benchmark an output writer that throws away what it wrote.
// Redis compare-and-swap's cells are the second shape, so a guard of theirs that fired after
// the first calibration iteration returned a result nothing could tell from a
// cell that passed, and the check written against that count was passing
// whatever the cell said. The runs above read the failure off the benchmark
// rather than off its count, and cellrun_test.go is the control that says the
// two differ. They read what the cell said as well, out of the buffer the
// framework would have printed it from, because the first of these checks to
// fail on CI reported only that a cell had failed, and why is something nobody
// can ask a CI runner afterwards.
//
// What a cell reads about its own wall clock is deliberately not held in those
// runs. A campaign holds a cell to four figures outside its loop, and each is
// about the pinned server: the harness's guard on every setup, the seeding
// Redis deletion's registration declares, and Redis watch delivery's bound on a subscription
// delivering anything and the drain its registration declares. The emulator
// does none of the work those figures price, and on a busy runner the clock
// mostly measures the other processes. Held there, the seeding failed the
// coverage job and the setup guard failed Redis compare-and-swap's cells on a busy
// processor. So the runs there wait for what they wait for rather than for a
// duration, and each figure is held instead by a server that is slow on purpose,
// against which the cell a campaign runs has to fail, or count what came late
// as lost, and the in-process run has to finish.
//
// Two of those checks were added after a reader went looking for what the axes
// could not see, and each closes a case where a cell would have published a row
// no reader could tell from the truth. Redis deletion's guards read what the server was
// sent and never a reply, and a copy whose source is missing answers nought
// without an error, so a cell whose pool was never created sent every command a
// working cell sends and published the suite's transfer rates for bytes that
// were never there; the cells now read the pool back from the server before the
// loop and after it, and the check is driven from the failing side against an
// emulator whose copy is answered the way a server answers one with nothing to
// copy. Redis watch delivery's tracking cell was the same shape of hole: with the
// client-side cache taken off the reader, the cell ran to the end and published
// its staleness figure, because the loop reads until the answer is the new one
// and a reader with nothing cached gets the new one first. It now counts the
// reads that were answered with what this connection held, refuses a cached cell
// where there were none and an uncached cell where there were any, and the guard
// is driven from both sides with no server at all.
//
// Redis compare-and-swap's contention is the one axis here that no in-process cell reads back,
// and it is worth being exact about where it is read back instead. The guard
// the cells carry declines to speak below a floor of operations, because a
// short run at any contention may refuse nothing by luck, and the loop these
// cells are driven at with no container is shorter than that floor. Against the
// pinned server the loop is thousands of operations, so there the guard does
// speak, and the run it spoke on is the one recorded above: the contended cells
// reported refusals and the uncontended ones reported none, which is both
// halves of its condition met by a run rather than by a parameter.
//
// What is driven with no container is the guard itself rather than a contended
// cell, because contention is a race. A cell at fifty per cent against an
// in-process server refuses on some runs and not on others, so a check that
// insisted on a refusal would fail this package on the runs where nobody lost
// the race. So the guard is handed the counts a cell would hand it, at a loop
// past its floor, and it is held to failing the two cells whose refusals
// contradict the contention in their names and to leaving alone the two that
// agree with theirs. What the next reader would add is the same axis decided
// without a server at all, which needs a contended cell whose losers are
// arranged rather than raced for.
package redisdecisions
