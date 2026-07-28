// Package redisdrivers holds the checks that hold the two Redis drivers to
// being one store.
//
// the design ships two drivers for one backend and deprecates
// neither: driver/redis over rueidis and driver/goredis over go-redis, with the
// same mapping and the same conformance obligations, because a caller who
// already owns one of those client libraries has a valid reason to keep it.
// That creates a class of defect a single driver cannot have. Two adapters over
// one backend are one store only if they answer the same program the same way,
// publish the same description of the server, and write the same bytes under
// the same keys; and every one of those can drift without a single test inside
// either module going red.
//
// Nothing inside either driver module can decide it either, and that is a rule
// rather than an inconvenience. Section 13 requires a driver module's direct
// requirements to be a subset of its own allowlist, so a driver that imported
// the other would put both client libraries in the graph of every consumer who
// wanted one. The checks therefore live here, in the module that is never
// released, whose deps.allow names both drivers and both clients with the
// reason recorded.
//
// Four things are decided here and each is a different kind of agreement.
//
// One conformance table drives both drivers, through the four nestings the
// toolkit provides in one call, so a case added for one is a case the other
// must pass rather than a case somebody remembers to copy. It runs twice: once
// against an in-process server, which is what a pull request can afford and is
// the only run that can move a clock, and once against every server and the
// cluster the compose file publishes, which is where a caller meets them.
//
// A descriptor comparison opens both against one server, under every
// configuration in a named matrix, and requires every field to agree except the
// ones on a list a person wrote down with a reason beside each. That list is
// where a real asymmetry between the two client libraries is recorded, and a
// field that reached it without somebody writing the reason is a failure. The
// matrix is there because a comparison of one configuration compares one
// configuration: it names the Config fields it moves, so a field of either
// driver's Config that no row names and nobody has written down is itself a
// failure. Named is what that delivers rather than exercised, and the rounds
// below say what the difference is and who owes the rest.
//
// A cross-read test writes through one driver and reads through the other, both
// ways, over values, expiries and counters. It exists because the two modules
// now read one copy of the formats that go on the wire rather than each
// carrying their own, so the promise costs nothing to keep and a caller
// changing client libraries need not migrate their data.
//
// A differential run drives one program through both drivers and through the
// stores this repository implements itself, and compares everything observable.
// It needs no live backend, which is what makes it affordable on a pull request
// and is why a differential between two live Redis servers is not proposed
// instead.
//
// # What was driven from the failing side, and by whom
//
// A check with an allow-list is worth what removing an entry costs, and a check
// that has only ever passed is a check nobody has seen work. Three of the four
// were therefore driven from the failing side before this was written down, by
// changing driver/goredis in a scratch edit and putting it back:
//
//   - the descriptor's Atomicity was changed from multi-key-scoped to
//     single-key, and TestTheTwoDescriptorsAgreeFieldByField/Atomicity failed
//     naming both values;
//   - SET was given a key prefix of its own, and both
//     TestAStoreWrittenThroughOneDriverIsReadableThroughTheOther and
//     TestTheKeyAndValueOnTheWireAreTheSameBytes failed;
//   - Swap was renamed out of the method set, and
//     TestBothDriversImplementTheSameInterfaces/Swapper failed saying that a
//     caller's type assertion would succeed against one driver and fail against
//     the other.
//
// The fourth, the differential, found a defect of its own on its first campaign
// rather than needing one introduced: two arms shared one keyspace, so the
// second ran against the first's writes, and the symptom was a conditional
// write refused for no reason. It is recorded in differential_test.go beside
// the fix.
//
// # The two checks nobody had broken, broken
//
// Two of the four had never been driven from the failing side by anybody: the
// conformance table and the differential. Both have been now, each against a
// change made to driver/goredis in a copy of the tree outside the repository
// and never put back into it. What each change was, and what caught it:
//
//   - Exists was changed to answer with n >= 0 rather than n > 0, so the driver
//     reports every key as present. TestOneConformanceTableDrivesBothDrivers
//     failed under goredis in all five nestings, and the same table against the
//     containers failed on every one of the five deployments, each naming the
//     Exists case. None of the other three agreements noticed: the descriptor
//     comparison, the cross-read and the interface comparison all passed, which
//     is the argument for the conformance table stated as a result rather than
//     as a claim.
//   - Create was changed to overwrite a key that holds an empty value, by
//     reading the key first and treating an empty value as absence. This is the
//     shape the differential exists for and the conformance suite does not
//     reach: a condition that holds except in one state, where the state is one
//     nobody wrote a case about. Every other check in this package passed,
//     TestOneConformanceTableDrivesBothDrivers included, and
//     FuzzRedisDrivers_Differential failed naming the arm and the symptom, "a
//     conditional write on \"a\" returned true, the model says false".
//
// One thing the second of those found that is not about either driver. The
// first attempt at it reversed the order GetMany returns its results in, and
// the differential was blind to it through a campaign: its program alphabet has
// Get, Set, Delete, SetTTL, Exists, Create, Replace, Increment, Swap and
// DeleteMany, and no batch read. The conformance table caught that one instead,
// so nothing was uncovered, but a differential that cannot express a batch read
// cannot compare one, and that is owed to whoever widens the alphabet.
//
// # What a reader found, and what now catches it
//
// A reader has since done that exercise four times, and each time the same two
// checks were empty: the first pass found two that decided nothing, and each
// pass after it found the route round the replacements the pass before had
// written. Every rewrite is driven by the reader's own mutation, applied in a
// scratch copy outside the repository and put back, and each round is recorded
// below with what was changed and what now names it. The fourth round is also
// where two of the classes were found to have no end, and what was written there
// is a narrower sentence rather than another replacement.
//
// The first claimed that both driver modules read one copy of the formats that
// go on the wire, and asked the shared package instead of either driver: it
// called the shared encoder, the shared slot arithmetic and the shared programs
// and compared their answers to constants. The reader gave driver/goredis a
// private slot function of its own, pointed the batch code at it, and this
// package printed ok for the whole run. What replaced it is in wire_test.go and
// its subject is each driver: the slot is observed in what each driver refuses
// as cross-slot and in the commands one batch becomes on a server addressed as
// a cluster, the prefix escaping in the MATCH argument each driver sends, and
// the envelope and the programs in the bytes and the digests driver/redis puts
// on the wire, with the shared package as the oracle rather than the subject.
//
// The reader then got past that as well, with a private slot that ran the same
// hash over the same hash tag and divided it by one slot fewer. It is a wrong
// slot for nearly every key, and both observations were blind to it, because
// changing the divisor mostly relabels slots and both observations, the refusal
// and the partition, are about which keys are together rather than about what
// their slot is called. The case now carries a pair of keys whose hashes differ
// and which one slot count alone brings together, so the refusal and the
// partition both move when the divisor does, and each driver in turn was given
// that private slot to show the two failures. What is still not observable in
// this process is the slot number itself, since the one server owns every slot
// and a slot that is wrong and still groups the keys identically routes every
// command to the same place; wire_test.go says so, and says that the number is
// settled by a command arriving at the node that owns its keys, which is owed to
// the three-node cluster of checkpoint 3.3(c).
//
// The second kept the Notes exemption narrow with a list of four substrings
// matched anywhere in a note, two of which were ordinary words a note about the
// server naturally contains. The reader added one note to driver/goredis alone,
// saying that the server retries nothing on a caller's behalf and that an
// eviction is silent, which is a fact about the backend stated by one driver and
// dropped by the other, and the word "retries" inside it made it exempt. That
// list became [exemptNotes], matching the note's opening sentence by equality.
//
// The reader got past that one too, by putting the same sentence about the
// server into the second position of the note about client-side caching, whose
// opening sentence was exempt: the exemption matched the opening and the rest of
// the note went uncompared. An entry now names the note whole, word for word,
// beside the driver that publishes it, so a sentence added to an exempt note is
// a sentence somebody has to write into the list and be seen to exempt; and an
// entry naming a note neither driver publishes any more, one they both publish,
// or one whose wording has since moved on, is itself a failure that names the
// sentence that was added.
//
// The reader has now been round a third and a fourth time, and every route was
// the same shape: a claim that was true of the cases the check happened to carry
// rather than of the thing it named. Two of the classes turned out to have no
// end, and what the fourth round did with those was narrow the sentence to what
// the check delivers and write down what the next reader would add.
//
// The note comparison opened both drivers through one fixed configuration,
// which set neither Config.AllowFlush nor Config.ClientSideCacheTTL, so every
// note published only under some other configuration was outside the comparison
// rather than exempt from it. The reader moved a fact about the server into
// driver/goredis's AllowFlush-conditional note and the package printed ok; and
// driver/redis had all along published a note under ClientSideCacheTTL that
// driver/goredis has no counterpart for, in neither the divergence list nor the
// note exemptions because nothing had ever opened a store that published it.
// What replaced it is the matrix in configurations_test.go: thirteen named
// configurations, each saying which Config fields it moves and which drivers'
// notes it changes, with every field of either Config either moved by a row,
// set by the configuration every row starts from, or written down as one an
// in-process server cannot reach. Three notes are now exempt that were
// previously invisible, and the reader's own mutation fails naming the sentence
// it added.
//
// The reader then got past the matrix as well, twice, and both routes are the
// distance between a field being named and a field being exercised. One note
// was published in driver/goredis under Config.MaxKeysPerRequest == 1, which is
// a field the Batched row names and sets to eight; the other under
// Config.Cluster and Config.AllowFlush together, which are two fields two rows
// name separately and no row sets at once. Neither class has an end to
// enumerate: a field with a range has more values than anybody will write rows
// for, and thirteen options have more combinations than a matrix holds. So the
// claim is narrowed instead, in configurations_test.go, in descriptor_test.go
// and here: what the matrix delivers is that every field of either Config is
// named by somebody, and that every named field with more than two values says
// in optionsOpenedAtOneValue which value a row opens it at and what the rest of
// the range would decide. A bool is the one kind the matrix does exhaust,
// because the plain configuration and the row give it both its values.
//
// What is owed after that is written down beside the check rather than here in
// summary: a row for each combination somebody can argue for rather than for all
// of them, and the cheaper close, which is a driver publishing the setting it is
// running at in a descriptor field instead of in prose, since a field is
// compared under every row and a sentence is compared only where a row publishes
// it.
//
// The wire test claimed that a driver computing its own slot would disagree
// with the oracle on the wire. The reader gave driver/goredis a slot using the
// same hash and the same number of slots, taking the last brace pair rather
// than the first and treating an empty pair as the tag, and the package printed
// ok: every key in the case set carried at most one hash tag, so no case could
// tell one extraction rule from another. The case set now carries a key with
// two tags and a key whose only pair is empty, and wire_test.go holds the set
// itself to telling the shared arithmetic from every slot function in a named
// list of the ones somebody plausibly writes, so a set that stopped
// discriminating fails rather than quietly passing everything below it.
//
// The fourth round found two more rules that set could not see, and both are
// about the shapes an extraction rule stops short of rather than about where the
// tag is: one where an opening brace that is never closed hashes what follows it
// rather than the whole key, which puts "{user" and "user" in one slot, and one
// that walks past an empty pair to the first non-empty one, which puts "{}{ab}x"
// and "{ab}y" together. Both are now in the list of wrong rules and the set
// carries the two shapes they need, so each was driven from the failing side
// through the refusal and through the partition. That part is closed, and the
// sentence above it is narrowed: what wire_test.go decides of an extraction rule
// is the key shapes its set carries, so a rule that differs from the shared one
// only on a shape the set has not got is a rule every observation there agrees
// with, and the next such rule is owed a pair carrying its shape.
//
// What is still not decided here is the slot number. The observations are made
// against the one in-process server, which owns every slot, so a slot that is
// wrong and still groups the keys identically routes every command to the same
// place; and that server cannot be asked either, since CLUSTER KEYSLOT is
// refused by an instance with cluster support disabled. The three-node cluster
// checkpoint 3.3(c) owed is now in the compose file and both cross-driver
// tables reach it, so what is left is not a deployment but the case: wire_test.go
// still makes its slot observations in process and names the case that would
// decide the number against the cluster.
//
// # What the containers decided
//
// integration_test.go runs both the descriptor matrix and the conformance table
// against five deployments: redis 7.4, redis 8.2, valkey 8.1, valkey 9 and the
// three-node cluster. The compose file publishes a sixth server, the one whose
// default user is denied CONFIG, and that one is deliberately outside these
// tables for the reason written beside the list: every row that records a note
// moving is a row whose note comes from the probe, and against a server that
// refuses the probe the matrix would be failing on its own shape rather than on
// either driver.
//
// Three of the things the descriptor comparison turns on are things the
// in-process server scripts rather than reports: the eviction policy each
// driver publishes a note about, the CLIENT subcommands the client-side cache
// is built on, and the version of the server answering. Against the containers
// the cache is a real tracking table and the policy is a real configuration,
// and each row is held to publishing what it says it publishes, so a run that
// reached none of the configurations would fail rather than pass.
//
// A row that needs something of the server now asks the deployment whether it
// has it. That is a correction rather than a tidying: the gate used to be
// whether the row needed anything at all, and it printed that the pinned stack
// had no cluster while a cluster was running on the next three ports. Two rows
// skip and each says which deployment it asked. The one that needs a server
// whose maxmemory-policy evicts skips everywhere, because setting that on a
// shared container is changing a database somebody else is reading; the one
// that names a database other than the first skips on the cluster, because a
// cluster has one database and both drivers refuse that configuration rather
// than sending a SELECT the cluster would reject.
//
// The conformance table reaches the containers for the first time: both drivers
// over five deployments, through the unwrapped store and the four nestings,
// against servers published on this machine's loopback interface. What it does
// not decide there is the expiries. The suite
// moves an injected clock when it is given one and nothing in this process can
// move a clock in a container, so every case that waits for an expiry skips;
// those are decided in process, where the clock fast-forwards the emulator, and
// against a real server by each driver's own opt-in run that waits them out.
//
// What none of them reaches is the native escape hatch. It exists to hand back
// the client library's own client, the client library is the one thing the two
// drivers do not share, and so it is the one part of the surface no check here
// can cover. Each driver's own tests decide that its hatch works.
package redisdrivers
