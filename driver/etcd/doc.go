// Package etcd is the iqkvs driver for etcd.
//
// etcd is the one backend in this repository whose semantics are stronger than
// the portable model rather than weaker. A read is linearizable by default, a
// conditional write is a transaction on the key's version rather than a command
// with a flag, an enumeration can be taken at a revision, and a watch carries a
// revision that a later subscription resumes from. The job of this driver is to
// publish that strength honestly rather than to flatten it, which is what the
// descriptor does and what [Store.Descriptor] is worth reading before anything
// else here.
//
// # The version window
//
// This driver is written and tested against [BackendVersions]. The
// design's own window begins at 3.5 and nothing in this repository
// reaches a 3.5 node, so the window stated here is narrower than the
// design's; the departure is recorded rather than papered over, and the
// same sentence appears in MAPPING.md and is checked against this one.
//
// # What each portable operation becomes
//
// Get is a range request for one key, linearizable unless
// [Config.Serializable] asks otherwise. Set is a put, and a put with no lease
// detaches whatever lease the key had, so a persistent write clears an expiry
// by construction. SetTTL is a lease and a put. Create and Replace are
// transactions on the key's version, which etcd reports as zero for a key that
// does not exist. CompareAndSwap and CompareAndDelete are transactions on its
// modification revision, which is what the portable version token carries.
// Swap is a put asking for the previous value, which comes back in the same
// reply. Scan is a ranged read with a limit, paged, ordered bytewise and pinned
// to the revision its first page returned. Watch is a watch from a revision.
// Len is a count-only read, Clear is a ranged delete, and Increment is a
// bounded compare-and-swap loop over the decimal encoding
// internal/driverutil owns, reported as emulated rather than native and
// returning [iqkvs.ErrConflict] when its attempts run out rather than looping
// until the context dies.
//
// The portable transaction is the largest thing that summary hides. [iqkvs.Tx]
// must read the transaction's own writes and etcd's native transaction cannot,
// so [Store.Txn] is an optimistic commit: the closure's reads are remembered
// with the revisions they came at, its writes are collected, and the commit is
// one etcd transaction whose comparisons are those revisions. A commit that
// holds is equivalent to having run alone, which is serialisability and is what
// the descriptor declares.
//
// # Expiries and leases
//
// etcd has no per-key expiry. A key expires when the lease it is attached to
// does, so every expiry is a lease, and which lease to attach is criterion
// criterion 41. [LeaseDedicated] is the default and grants one lease per write.
// [LeaseReuseExact] shares a lease with a write whose expiry is two seconds
// shorter than the one that lease was granted for, which is the only step the
// cluster's whole-second reporting leaves it, [LeaseBucketed] shares one with
// every write in a bucket, and [LeaseHybrid] shares the short expiries and not
// the long ones. [ChooseLease] is the pure function all of them go through and
// [LeaseInvariant] is the property every one of them keeps: the life remaining
// at the moment of attachment, on the cluster's clock, is at least the expiry
// the caller asked for after rounding up.
// [LeaseProvided] is implemented behind the same seam and refused at Open, for
// the reason its own documentation gives.
//
// Every expiry is raised to the cluster's minimum lease life, raised again by a
// margin that covers the interval between fixing a lease's life, by granting it
// or by reading what it has left, and the cluster accepting the write, rounded
// up to a whole second, and under a pooled strategy rounded up again to the
// width of the bucket the keys share. The margin covers that interval only
// while it is short, and two things lengthen it: a cluster slow to accept the
// write, and a large batch under the dedicated strategy, whose leases are
// granted one after another before the batch is sent, so the first item's has
// been running for every grant after it on a cluster of any speed. A write
// whose lease no longer covers its expiry once the cluster has accepted it
// renews the lease, which restarts the lease's life from after the write; a
// quick write sends nothing more. A key therefore lives at least as long as the
// caller asked, from the moment the cluster accepted it, and never less.
//
// TTL.Resolution in the descriptor is the bound on how much longer it may
// live, counted from that moment, or from the last renewal of its lease where
// there was one. Because the steps above are applied one after another it is
// their sum rather than the coarsest of them: the margin plus the second a
// lease is granted in, plus the bucket's width under a strategy that pools,
// and plus one further second under [LeaseReuseExact], which attaches on a
// report of a lease's life that the cluster truncates to a whole second and so
// may attach to a lease holding that second more. What a key actually gets is
// a multiple of a second, or of the bucket, rather than of that sum, so the
// field is published as the bound on the overrun rather than as a modulus; the
// mapping document records that choice. It is also why a pooled strategy
// reports approximate expiration where the others report coarse.
//
// A renewal lengthens every key its lease carries, which under a pooled
// strategy includes other writes' keys, and it is bounded so that it cannot do
// so for ever: the lease leaves the pool before it is renewed, so it is renewed
// only by writes that had already found it there, at most once by each, and a
// run of late writes moves on to new leases rather than keeping one alive.
// Under the dedicated, bucketed and hybrid strategies a lease is granted for
// no more than any key on it asked, raised to TTL.Min, plus TTL.Resolution,
// which is what makes the bound above hold from a renewal; a cluster that
// raises a grant above the minimum lease life this store was configured with
// lengthens it by the difference. Under the bucketed and hybrid strategies the
// renewal can be a later write's, on a lease a key shares, so counted from that
// key's own write the overrun can exceed TTL.Resolution by as much as that
// write was late. Under [LeaseReuseExact] a key can attach to a lease granted
// for an earlier write's longer expiry, and a key on such a lease that is
// renewed lives that longer life from the renewal; the descriptor's notes say
// so for a store using that strategy.
//
// TTL.Max is the longest expiry this store accepts, which is the longest lease
// the cluster will grant less that same margin. An expiry beyond it is refused
// with ErrInvalidTTL rather than silently shortened.
//
// # Scope, and why Clear is conditional
//
// [Config.Prefix] is this store's scope: everything it enumerates, counts,
// watches and clears is inside it. A store with no prefix has the cluster's
// whole keyspace as its scope, and section 16 forbids a Clearer to be that, so
// such a store does not advertise the capability, does not offer the interface
// through [Store.Features] and refuses [Store.Clear]. [Config.AllowFlush] is
// how a caller says that emptying the cluster is what they meant.
//
// # Backend configuration the descriptor depends on
//
// Three things that bound what this store will accept are not readable through
// the client API: the cluster's --max-txn-ops, its --max-request-bytes and its
// minimum lease life. [Config.MaxTxnOps], [Config.MaxRequestBytes] and
// [Config.MinLeaseTTL] state them. A store that took the defaults publishes
// Limits.ConfigDependent, and a strict [iqkvs.Require] then refuses it, which is
// the honest outcome for a store publishing numbers nobody verified.
//
// What the probe does read is Status and MemberList, inside the one bounded
// check the constructor is allowed. The member count is what decides the
// durability: a cluster of one member writes to one disk, and calling that
// replicated would be a claim nobody checked.
//
// A deployment with access control may refuse them separately, and which it
// refuses is the server's decision rather than this driver's. The member list
// needs no administrator. Status is a maintenance call that etcd 3.6.7 admits
// only for the root role and 3.6.14 admits for any authenticated user. So
// against the older server a store whose user may use its own keyspace and
// administer nothing learns its durability, publishes the capability Status
// would have decided as unknown, and is refused by a strict [iqkvs.Require]
// for that half alone, and against the newer one it learns both.
//
// The renewal a late write makes is checked too: etcd renews a lease for a user
// only when that user may write every key the lease carries. A store's leases
// carry only keys inside its own prefix, so a user who may write the store's
// keyspace may renew them, and one who may not had its writes refused first.
//
// # The native escape hatch
//
// [Store.Client] and [Store.Unwrap] both return the etcd client this store
// issues its requests through. It is how a caller reaches what this driver
// deliberately does not wrap: the member API, authentication, maintenance,
// elections and locks. A caller who closes it has closed this store's
// connection too.
//
// Do not print it. What comes back is go.etcd.io/etcd/client/v3's own
// *clientv3.Client, and that value carries the credential in two independent
// places. It keeps the user name and the password it authenticated with in
// exported fields called Username and Password, and it keeps the whole
// clientv3.Config it was built from, credential included, by value in an
// unexported field. Package fmt prints an unexported field's contents as
// readily as an exported one, so a printer walking the struct writes the
// password twice over, under %v, %+v, %#v, %s and every other verb, and through
// log/slog's handlers as well; so does a debugger dump, an error that embeds
// the client and anything that reflects over it. the telemetry contract's rule that a
// credential reaches no log holds everywhere this driver's own types go and
// stops at the hatch.
//
// Nothing here can close it. A Format method only answers for a type its own
// package declares, and this type is somebody else's. The three things that
// look like fixes are each worse than the warning: returning a wrapper instead
// of the client is not an escape hatch, because the point of one is the native
// API; clearing the two exported fields after Open breaks the client's own
// re-authentication, which reads them again whenever its token is refused, and
// would not touch the copy in the configuration anyway; and a client built
// without the credential is a second client that cannot authenticate and is not
// the one this store issues its requests through. So the leak is documented,
// and TestTheEscapeHatchStillPrintsItsCredential holds both halves of it to
// being real: the day go.etcd.io stops keeping the credential where a printer
// reaches it, that test fails and this paragraph comes out.
//
// A caller who wants to log something about the client logs the store, which
// renders itself redacted under every verb, or [Store.ProbeReport], or
// [Config.String]. A caller who needs the client's own endpoints logs
// Client.Endpoints(), which carries no credential because this driver refuses a
// configured endpoint that has one.
//
// # Beyond the portable interface
//
// [Store.Enumerate] is [Store.Scan] with the resumption point kept, which the
// portable model has no way to hand out. [Store.TxnWithOptions] is a
// transaction with the retry bound named, which [iqkvs.Transactor] has nowhere
// to put. [Store.SetWithOptions] is an unconditional write that takes write
// options, which [iqkvs.Writer] does not. [Store.ProbeReport] says what the
// probe learnt and what it could not, and [Store.Reprobe] asks again without
// changing the descriptor.
//
// # Unsupported capabilities
//
// The mapping document's refusals table is the list and the reason for each.
// In short: the empty key, because etcd refuses it; a compare-and-swap on the
// value, because etcd's transaction compares a revision and not a value; the
// zero-copy view, because a value arrives decoded from a reply and there is no
// stored memory to borrow; the image, because etcd's snapshot is the cluster's
// database and not this store's scope; the flush, because a write is durable
// when the cluster answers it; and the portable snapshot, because a revision is
// a number rather than a view a caller can hold open.
//
// # What this driver does not do
//
// It never retries a write. The client library retries a range request whose
// connection was never established and never retries a write, and nothing here
// changes either half: a write that may have been applied carries Ambiguous in
// its error and a retry class that forbids retrying it, and what to do about
// that is the caller's decision. That includes a write refused because the
// cluster's quota is exhausted, which is full, ambiguous and unsafe to retry:
// etcd refuses a write for its quota before proposing it, but it applies the
// write that crosses the quota and then gives it the same refusal, so a write
// that met it may be stored. A caller for whom the difference matters reads
// the key back. A write with an expiry whose lease the cluster refuses to grant
// for the quota is not in that doubt, because the lease is granted before the
// write is sent: it is full and to be retried after a pause, and succeeds once
// space is freed. The refused grant may have left a lease behind, which
// carries no key and expires on its own.
//
// A write whose lease had to be renewed after the cluster accepted it, and
// whose renewal failed, is in the same doubt from the other side: it was
// applied, and its expiry could not be made whole, so the key may have less
// life left than its caller asked or may already be gone. Its error carries
// [ErrExpiryNotKept], Ambiguous and a retry class that forbids retrying it;
// its kind is a conflict when the lease had ended before the renewal reached
// it, and the renewal's own failure otherwise. Like every error here it comes
// with no result of the operation, even though the write that produced one was
// made, and a caller for whom the key matters reads it back. The renewal is
// made under the caller's context, so a late write that used up its deadline
// is reported this way, with a timeout's kind, even when its lease still
// covers most of the expiry: a call is bounded by what its caller allowed it,
// renewal included, and the key's life is then the caller's to check.
//
// It never logs. [Config.Logger] receives the lifecycle events and nothing
// else, and the client library's own logger is replaced with one that writes
// nothing, because a library that printed to standard error on a caller's
// behalf would be one this repository could not ship.
//
// # Connection strings
//
// The scheme says whether the transport is secured and the path is the keyspace
// this store owns:
//
//	etcd://localhost:2379
//	etcds://user:password@etcd.example:2379/myapp
//	etcd://a:2379,b:2379,c:2379/myapp?leases=bucketed&serializable=true
//
// Nothing in the query string can turn transport security off. The fields that
// would are fields of [Config], set in Go where a reviewer sees them. An
// address carrying a credential in its own text is refused, because an address
// is printed in logs and in errors and a credential in one travels with it.
//
// dsngen:grammar begin (generated from the Config tags; edit those, not this)
//
//	etcd|etcds://[user[:password]@]host[,host...]/path[?allowflush=&autosync=&batchconcurrency=&batchreads=&casattempts=&clockskew=&dialtimeout=&disablehealthcheck=&healthtimeout=&keepalive=&keepalivetimeout=&leasebucket=&leasehybrid=&leases=&maxperrequest=&maxrequestbytes=&maxtxnops=&minleasettl=&name=&probe=&rejectoldcluster=&scanbatch=&serializable=]
//
//	allowflush          true|false                                — AllowFlush permits [Store.Clear] on a store whose scope is the whole cluster's keyspace, which is a store with no Prefix
//	autosync            duration, such as 100ms or 5s             — AutoSyncInterval is how often the client re-reads the member list, so that a cluster which gained or lost a member is followed
//	batchconcurrency    integer                                   — BatchConcurrency is how many reads [BatchReadConcurrent] has in flight at once
//	batchreads          transaction|concurrent                    — BatchReads selects which of criterion 42's two forms a multi-key read takes
//	casattempts         integer                                   — CASAttempts bounds the compare-and-swap loops this driver runs
//	clockskew           duration, such as 100ms or 5s             — ClockSkewBound is how far this process's clock may be from the cluster's
//	dialtimeout         duration, such as 100ms or 5s             — DialTimeout bounds establishing one connection
//	disablehealthcheck  true|false                                — DisableHealthCheck opens without reaching the cluster at all, for a program that must start when its backend is down and has its own way of coping
//	healthtimeout       duration, such as 100ms or 5s             — HealthTimeout bounds the one check Open performs, which is the liveness call and the probe together
//	keepalive           duration, such as 100ms or 5s             — KeepAlive is how often an idle connection is probed, which is what detects a connection the other end has silently stopped answering on
//	keepalivetimeout    duration, such as 100ms or 5s             — KeepAliveTimeout is how long such a probe waits for its answer before the connection is treated as dead
//	leasebucket         duration, such as 100ms or 5s             — LeaseBucket is the width of one bucket under [LeaseBucketed] and [LeaseHybrid]
//	leasehybrid         duration, such as 100ms or 5s             — LeaseHybridThreshold is the expiry at and above which [LeaseHybrid] takes a dedicated lease
//	leases              dedicated|reuse|bucketed|provided|hybrid  — Leases selects how an expiry becomes a lease, which is criterion 41
//	maxperrequest       integer                                   — MaxKeysPerRequest is how many keys one request carries before a divisible batch is split into several
//	maxrequestbytes     size, such as 64KiB or 2MB                — MaxRequestBytes is the cluster's --max-request-bytes, which is what really bounds a value, a batch and a transaction
//	maxtxnops           integer                                   — MaxTxnOps is the cluster's --max-txn-ops
//	minleasettl         duration, such as 100ms or 5s             — MinLeaseTTL is the shortest life this cluster will keep a lease for, and is the number every expiry is rounded up to at least
//	name                string                                    — Name identifies this store in its descriptor, for telling two apart
//	probe               true|false                                — ProbeServer decides whether Open asks the cluster about itself
//	rejectoldcluster    true|false                                — RejectOldCluster refuses to open against a cluster whose members do not agree on their version, which is a cluster in the middle of an upgrade
//	scanbatch           integer                                   — ScanBatchSize is how many entries one page of an enumeration asks for when the caller names no batch size
//	serializable        true|false                                — Serializable serves reads from whichever member answers, without the quorum round trip a linearizable read costs
//
// dsngen:grammar end
package etcd
