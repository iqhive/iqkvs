package etcd

import (
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"runtime/debug"
	"strings"
	"sync"
	"time"
)

// BackendVersions is the version window this driver is written and tested
// against.
//
// It is one sentence in one place, read by the package documentation, by the
// mapping document's front matter and by the test that holds the three to each
// other. The design's own window begins at 3.5 and nothing in this
// repository reaches a 3.5 node, so the window stated here is narrower than the
// design's and the departure is recorded rather than papered over.
const BackendVersions = "etcd 3.6"

// describe builds the store's description of itself, before the probe runs.
//
// Everything here follows from this driver's own code and from the caller's
// configuration. What follows from the cluster instead is left for the probe to
// fill in, and is reported as unknown when the probe did not run or was
// refused, which is section 4's rule and the reason a caller can act on this
// value at all.
func (s *Store) describe() iqkvs.Descriptor {
	caps := iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch |
		iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapCounter | iqkvs.CapSwap |
		iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan |
		iqkvs.CapWatch | iqkvs.CapWatchValues | iqkvs.CapWatchPrev |
		// Len and Bytes are one interface, so a store that answers the count
		// advertises the size as well and cannot drop it. What it can do is say
		// how well each is supported, which settleSupport does: the count is
		// exact and the size is the documented unknown.
		iqkvs.CapLen | iqkvs.CapExactLen | iqkvs.CapBytes |
		iqkvs.CapTxn | iqkvs.CapPrefixDelete | iqkvs.CapPrefixLen |
		// etcd writes every accepted proposal to a raft log on disk before it
		// answers, so the data outlives the process by construction rather than
		// by a setting somebody might have turned off.
		iqkvs.CapPersistent | iqkvs.CapDistributed |
		// A key is bytes on the wire and in the store, so any byte sequence is
		// a key. The empty string is not: etcd refuses it, which is why
		// CapEmptyKey is absent in every configuration.
		iqkvs.CapBinaryKey
	if s.scopeIsOwn() {
		caps |= iqkvs.CapClear
	}

	consistency := iqkvs.Linearizable
	if s.cfg.Serializable {
		// A serialisable read is answered by whichever member the client is
		// talking to, from the state that member has applied. A member behind
		// the leader answers with what it has, so a read can miss a write this
		// same process made a moment ago. Eventual is the field that says so,
		// and a caller who cannot have that states a stronger model in Require
		// and is refused rather than being told about it in a note nothing
		// branches on.
		consistency = iqkvs.Eventual
	}

	return iqkvs.Descriptor{
		Driver:         driverName,
		Implementation: s.implementation(),
		Revision:       clientRevision(),
		// etcd is the coordination store the profile is named for: a small
		// keyspace, strong reads, watches and leases, and no eviction.
		Profile:      iqkvs.ProfileCoordinationKV,
		Capabilities: caps,
		// Support is filled in after the probe, so that a capability the probe
		// could not verify keeps the Unknown the probe gave it.
		Support: map[iqkvs.Capability]iqkvs.SupportLevel{},

		CounterEncoding: iqkvs.DecimalASCII,
		// The portable transaction is an optimistic commit whose compare list
		// is built from the modification revisions the closure read, so a
		// commit that succeeds is equivalent to having run alone: every key the
		// closure read is proved unchanged at the moment the writes are
		// applied. That is serialisability rather than snapshot isolation, and
		// it is what the descriptor says.
		TxnIsolation: iqkvs.Serializable,
		// etcd discards nothing to stay within a limit. It refuses writes when
		// its backend quota is full, which is a different thing and arrives as
		// a capacity error rather than as a key going missing.
		Retention: iqkvs.NoEviction,
		// Filled in by the probe from the member list: a cluster of one member
		// writes to one disk, and calling that replicated would be the sort of
		// claim this repository exists to stop a driver making.
		Durability:  iqkvs.DurabilityUnknown,
		Consistency: consistency,
		// A transaction spans any keys, wherever they are: etcd's keyspace is
		// not partitioned, so there is no scope within which atomicity is
		// bounded other than the transaction's own size limit.
		Atomicity:  iqkvs.MultiKey,
		Ordering:   iqkvs.Bytewise,
		Expiration: s.expirationModel(),
		TTL: iqkvs.TTLDescriptor{
			// The shortest life the cluster keeps a lease for. It is
			// configuration rather than something the client API reports, and
			// Limits.ConfigDependent says so when nobody stated it.
			Min: s.cfg.minLeaseTTL(),
			// The longest expiry this store will accept, which is the longest
			// lease the cluster will grant less the margin every expiry is
			// raised by. The driver refuses anything above it with
			// ErrInvalidTTL, so leaving the field at zero would publish "no
			// maximum" for a store that has one and knows the number.
			Max:        MaxLeaseLife - s.cfg.leaseMargin(),
			Resolution: s.expiryResolution(),
		},
		Scan: iqkvs.ScanDescriptor{
			Ordered: true,
			// Every enumeration this driver takes is pinned to the revision its
			// first page returned, so a scan is a single point in time whether
			// or not the caller asked for one. That is what makes the next two
			// fields false and the one after it true.
			Snapshot:     true,
			MayDuplicate: false,
			MayMiss:      false,
			Resumable:    true,
			ServerSide:   true,
		},
		Watch: iqkvs.WatchDescriptor{
			// The first store in this tree to reach the revisioned tier: a
			// subscription names a revision, resumes from one, and is told when
			// the history it asked for has been discarded.
			Tier:                iqkvs.WatchRevisioned,
			ValueBearing:        true,
			PrevBearing:         true,
			SubjectToCompaction: true,
		},
		Limits: s.cfg.limits(),
		Notes:  s.notes(),
	}
}

// scopeIsOwn reports whether this store's scope is a keyspace it owns rather
// than the whole cluster's.
//
// It is what decides whether Clear is advertised at all. Section 16 says a
// Clear removes everything in the store's scope, and with no prefix that scope
// includes whatever else the cluster is being used for, so the capability is
// withheld unless a prefix bounds it or Config.AllowFlush says the caller means
// it.
func (s *Store) scopeIsOwn() bool { return s.cfg.Prefix != "" || s.cfg.AllowFlush }

// expirationModel says how faithfully an expiry is kept.
//
// A lease is the cluster's own timer, so the model is native rather than
// logically enforced. It is coarse because a lease is a whole number of seconds
// and every expiry is rounded up to one, and it becomes approximate under the
// pooled strategies that round further, up to a bucket boundary, so that
// several keys can share one lease.
func (s *Store) expirationModel() iqkvs.ExpirationModel {
	switch s.cfg.Leases {
	case LeaseBucketed, LeaseHybrid:
		return iqkvs.ApproximateExpiration
	case LeaseProvided:
		// The life is whatever the application's lease has left, which this
		// driver reads and refuses to under-promise but does not control.
		return iqkvs.ApproximateExpiration
	case LeaseDedicated, LeaseReuseExact:
		return iqkvs.NativeCoarse
	default:
		return iqkvs.NativeCoarse
	}
}

// expiryResolution is the bound on how much longer a key may live than the
// expiry its caller asked for.
//
// Four things lengthen an expiry here and none of the four can shorten one: a
// lease is granted for a whole number of seconds, so the life a write needs is
// rounded up to one; every expiry is raised by the margin that covers the
// interval between fixing a lease's life and the cluster accepting the write;
// a strategy that attaches to a lease somebody else granted is working from a
// report of that lease's life which the cluster truncates to a whole second,
// so the lease may hold up to a second more than the strategy was told and the
// key it carries lives that second too; and a pooled strategy rounds the
// result up again to the boundary of the bucket its keys share. They compose by addition rather
// than by replacement, because each is applied to what the one before it
// produced, so the bound is their sum.
//
// Publishing the coarsest of the four instead, which is the shape a reader
// expects of a resolution, would publish a number a caller can watch being
// exceeded: a store bucketing at half a minute with a five second skew bound
// grants a key asked for twenty five seconds a minute of life, which
// [iqkvs.ExpirationReader] reports and which no half minute bounds.
//
// One thing this number is not, said here because the root module's field
// documents the other reading. A life granted here is a multiple of a second,
// and under a pooled strategy a multiple of the bucket, rather than a multiple
// of this sum; the sum is the bound on the overrun rather than the modulus the
// life is rounded to. A caller who reads it as "my key will not outlive what I
// asked for by more than this" is reading it correctly, and that is the reading
// the portable suite and the expiry-reporting interface both take. The mapping
// document and the descriptor's own notes say the same thing in words.
//
// It is counted from the moment the cluster accepted the write, or from the
// last renewal of the key's lease where there was one. A write the cluster
// accepts later than the margin covers renews its lease (see
// [leaseSeam.settle]), and a renewal restarts the life the lease was granted
// for. Under the dedicated, bucketed and hybrid strategies that life is at most
// the expiry of any key the lease carries, raised to TTL.Min where it was
// below it, plus this sum, because a lease is granted for, and found under,
// the life its writes' expiry rounds up to; so a key on a renewed lease lives
// at most that past the last renewal. A cluster that raises a grant above the
// minimum lease life this store was configured with lengthens it by the
// difference, which no configuration here can see. The renewal takes a pooled
// lease out of the pool before it is made, so the lease is renewed only by
// writes that found it in the pool before then, at most once by each, and the
// first of those renewals comes while the lease still has life to give. Under reuse a lease can have been granted for an earlier
// write's longer expiry, and a key on it renewed lives that longer life from
// the renewal, which this sum does not bound; the descriptor's notes say so for
// a store using that strategy.
func (s *Store) expiryResolution() time.Duration {
	resolution := LeaseResolution + s.cfg.leaseMargin()
	if s.reusesOnATruncatedReport() {
		resolution += LeaseResolution
	}
	if s.bucketsExpiries() {
		resolution += s.cfg.leaseBucket()
	}
	return resolution
}

// reusesOnATruncatedReport reports whether the configured strategy attaches to a
// lease on the strength of a life the cluster reported in whole seconds, which
// is what puts the second above into the sum.
//
// Exact reuse is the one strategy that does and the one that has to carry the
// second. It accepts a candidate whose reported life is at most the expiry
// asked for, the margin and a second, and a report of that life is truncated
// downwards, so the lease may in truth hold up to a second more than the
// comparison saw and the key attached to it outlives its own expiry by that
// much again. Refusing the second instead would refuse every candidate there
// is: the only report this strategy can accept at all is the one a second above
// what the write needs, for the reason [chooseExactReuse] derives, so a bound
// that did not carry the truncation would be a bound on a strategy that never
// reused anything.
//
// The bucketed strategies attach to a lease too and are not here, because what
// bounds the life they attach to is the grant rather than the report: the
// candidate they are offered is the lease filed under the bucket their own
// requirement maps to, so it was granted for that bucket and holds no more than
// it whatever the report said, and the bucket is already in the sum. The
// dedicated strategy attaches to nothing: its lease is granted for this write,
// and what the cluster granted is a number it stated rather than a number it
// rounded.
func (s *Store) reusesOnATruncatedReport() bool {
	switch s.cfg.Leases {
	case LeaseReuseExact:
		return true
	case LeaseDedicated, LeaseBucketed, LeaseHybrid, LeaseProvided:
		return false
	default:
		return false
	}
}

// bucketsExpiries reports whether the configured strategy rounds an expiry up
// to a bucket boundary, which is what puts the bucket's width into the
// resolution above.
//
// Exact reuse shares leases as well and is not one of them: it reuses a lease
// only while what that lease has left is what the request needs, within a
// second of it, so it lengthens nothing by a bucket's width. What it does
// lengthen by is the second the cluster's truncated report can hide, and
// [Store.reusesOnATruncatedReport] is where that second is added; a bucket is
// not the right name for it and adding a bucket's width for a strategy that
// has none would publish a bound nothing here produces.
//
// The hybrid strategy is one of them, even though an expiry at or above its
// threshold takes a lease of its own and lands on a whole second: the
// descriptor is read by a caller who does not know which side of the threshold
// their expiry falls, so the coarser of the two is the answer that is true for
// all of them.
//
// The application-provided strategy is listed here for the arithmetic's sake
// and is the one case where no bucket would bound anything: a key on a caller's
// own lease lives as long as that lease, which this driver neither chose nor
// can read ahead of time. [Config.Validate] refuses the strategy, so no store
// publishes a descriptor for it, and the mapping document says why.
func (s *Store) bucketsExpiries() bool {
	switch s.cfg.Leases {
	case LeaseBucketed, LeaseHybrid, LeaseProvided:
		return true
	case LeaseDedicated, LeaseReuseExact:
		return false
	default:
		// An unknown strategy grants its own lease, which Validate refuses
		// before a store opens, so this is the dedicated answer for the same
		// reason ChooseLease falls back to the dedicated choice.
		return false
	}
}

// implementation names the deployment precisely enough to tell two
// configurations apart, which is what the descriptor's field is for.
func (s *Store) implementation() string {
	out := "etcd client v3, " + s.cfg.Leases.String() + " leases, " + s.cfg.BatchReads.String() + " batch reads"
	if s.cfg.Serializable {
		out += ", serialisable reads"
	}
	switch {
	case s.own.OwnsClient() && s.cfg.TLS.Enabled:
		out += ", transport security on"
	case !s.own.OwnsClient():
		out += ", transport security the caller's"
	}
	if s.cfg.Name != "" {
		out = s.cfg.Name + ": " + out
	}
	return out
}

// notes carries the facts no descriptor field can express.
//
// Callers display them and nothing branches on them, so each is a thing a
// person needs to know before they rely on this store and cannot find in a
// field.
func (s *Store) notes() []string {
	notes := []string{
		"The cluster is shared. Another client can change or delete any key this store holds, and a key attached to a lease disappears when that lease expires whoever granted it.",
		"An expiry is a lease, and a lease is a whole number of seconds. Every expiry is raised to the cluster's minimum lease life, then raised again by a margin that covers the interval between fixing a lease's life and the cluster accepting the write, then rounded up to a second, and under a pooled strategy up again to the width of the bucket its keys share. A write the cluster accepts later than the margin covers renews its lease once it has been accepted. A key therefore lives at least as long as the caller asked, from the moment its write was accepted, and never less. TTL.Resolution is the bound on how much longer it may live, counted from that moment, or from the last renewal of its lease where there was one, and because those steps are applied one after another it is their sum rather than the coarsest of them; the life a key actually gets is a multiple of a second, or of the bucket under a pooled strategy, rather than of that sum. A renewal takes a pooled lease out of the pool, so it is renewed only by writes that had already found it there, at most once each, and a run of late writes moves on to new leases rather than keeping one alive.",
		"A watch reports an expiry as a deletion. etcd deletes a key whose lease has gone and its event says so; nothing in the response says the deletion was an expiry, so this driver does not invent the distinction.",
		"Bytes reports unknown, for ever. etcd can weigh its whole backend database and not this store's scope, and reporting the cluster's size would be reporting somebody else's number. The capability is advertised because Len and Bytes are one interface and the descriptor must agree with the method set; its support level is the unknown that a strict Require refuses.",
		"An enumeration is pinned to the revision its first page returned, so it is a single point in time and cannot duplicate or miss a key. The cost is that a cluster which compacts past that revision while the scan is running ends it with a classified error rather than a short answer.",
		"The transaction limit, the request limit and the minimum lease life are configuration this driver cannot read. Config.MaxTxnOps, Config.MaxRequestBytes and Config.MinLeaseTTL state them; a store that left any of the three to its default publishes Limits.ConfigDependent and a strict Require refuses it.",
		"Append reads a value into the caller's buffer. It is the allocation-aware read of the portable model rather than a read-modify-write that appends to the stored value, which is what the phase plan's one-line summary of this mapping calls it.",
	}
	if !s.scopeIsOwn() {
		notes = append(notes,
			"There is no Clear. This store has no prefix, so its scope is the cluster's whole keyspace and a clear would remove keys this store never wrote. Set Config.Prefix to give the store a scope of its own, or Config.AllowFlush to say that emptying the cluster is what was meant.")
	}
	if s.cfg.Leases == LeaseReuseExact {
		notes = append(notes,
			"Under reuse a key can attach to a lease granted for an earlier write's longer expiry. A renewal restarts that longer life, so a key on a renewed lease lives as long as the lease was granted for, counted from the renewal, which may be more than TTL.Resolution beyond what it asked; it is never less than it asked.")
	}
	if s.cfg.BatchReads == BatchReadConcurrent {
		notes = append(notes,
			"GetMany is the concurrent form. Each key is read by its own request, so a batch can observe a write that happened halfway through it. The transaction form returns every key at one revision and is the default.")
	}
	return notes
}

// clientModule is the import path of the client library, which is what the
// revision is looked up by.
const clientModule = "go.etcd.io/etcd/client/v3"

// clientVersionWrittenAgainst is the version this driver was written against,
// and the answer when the binary carries no build information.
//
// A test binary or one built from a source tree without module information has
// none, and publishing an empty revision would be a different fact from the one
// this states.
const clientVersionWrittenAgainst = "v3.6.6"

// clientRevision names the client library and the version this binary is
// actually linked against.
//
// It is read from the build information rather than written out, because a
// constant here says what somebody meant at the time and a caller reading a
// descriptor wants to know what is in the process. Reading it is not input or
// output: the information is in the binary, and it is read at Open rather than
// in Descriptor, which performs neither.
func clientRevision() string {
	version := clientVersionWrittenAgainst
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == clientModule && dep.Version != "" {
				version = dep.Version
				break
			}
		}
	}
	return "etcd client " + version
}

// settleSupport gives every advertised capability a level, leaving whatever the
// probe marked as unknown alone.
//
// The levels are not decoration. A caller that must have an indivisible
// multi-key write reads the level rather than the bit, and a capability this
// driver composes from several requests is reported as emulated so that such a
// caller can refuse it.
func (s *Store) settleSupport() {
	if s.desc.Support == nil {
		s.desc.Support = map[iqkvs.Capability]iqkvs.SupportLevel{}
	}
	// A capability the probe removed keeps no entry, because the descriptor's
	// contract is that every entry describes a bit that is set.
	for capability := range s.desc.Support {
		if s.desc.Capabilities&capability == 0 {
			delete(s.desc.Support, capability)
		}
	}

	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if s.desc.Capabilities&bit == 0 {
			continue
		}
		if _, settled := s.desc.Support[bit]; settled {
			// The probe could not verify it, and an unverified capability stays
			// unverified.
			continue
		}
		s.desc.Support[bit] = s.levelFor(bit)
	}
}

// levelFor says how well this driver performs one capability.
func (s *Store) levelFor(bit iqkvs.Capability) iqkvs.SupportLevel {
	switch bit {
	case iqkvs.CapBytes:
		// Nothing this driver can ask reports the size of its own scope, so
		// Bytes answers with the documented unknown for ever.
		//
		// Unknown is the weakest thing the descriptor can say about it. The bit
		// cannot be cleared, because Len and Bytes are one interface and a
		// descriptor that dropped the bit while the method stayed would be the
		// disagreement between the descriptor and the method set that the
		// conformance suite exists to report; and the level cannot be
		// Unsupported, because the descriptor's own contract is that no entry
		// for a bit that is set is Unsupported. So a strict requirement for a
		// byte count refuses this store and a requirement that is not strict
		// does not.
		return iqkvs.Unknown
	case iqkvs.CapCounter:
		// A counter is a read, an addition and a transaction on the revision
		// that was read, retried a bounded number of times. It is composed
		// rather than native, and it keeps the property a caller wants:
		// concurrent increments either both take effect or one is reported as
		// a conflict, never both writing the same total.
		return iqkvs.EmulatedStrong
	case iqkvs.CapTxn:
		// The portable transaction reads the closure's own writes, which etcd's
		// native transaction cannot, so it is an optimistic commit built from
		// reads and one transaction. It keeps serialisability, which is what
		// the isolation field declares.
		return iqkvs.EmulatedStrong
	case iqkvs.CapBatch:
		return s.batchSupport()
	default:
		return iqkvs.Native
	}
}

// batchSupport says how well the batch reads keep their meaning, which is where
// criterion 42's two forms differ by more than speed.
//
// The transaction form answers every key at one revision, so a batch is a
// single observation of the keyspace and the emulation is strong. The
// concurrent form issues one request per key, so a batch can contain two keys
// read at two different moments, and no amount of care in this driver changes
// that.
func (s *Store) batchSupport() iqkvs.SupportLevel {
	if s.cfg.BatchReads == BatchReadConcurrent {
		return iqkvs.EmulatedWeak
	}
	return iqkvs.EmulatedStrong
}

// ErrCompacted reports that the revision an operation named is no longer held
// by the cluster.
//
// It is the failure that has no portable sentinel and that a caller of this
// backend has to handle: an enumeration pinned to a revision and a subscription
// resumed from one both name a point in history, and a cluster that has
// compacted past it cannot answer. The remedy is always the same, which is to
// start again from the present, so the error carries [iqkvs.KindConflict] and a
// retry class that says an immediate retry of the whole operation will work.
//
// A watch reports the same fact as an event rather than as an error, because a
// subscription that ended would lose the events after the compaction as well;
// see [Store.Watch].
var ErrCompacted = errors.New("iqkvs/etcd: the revision has been compacted")

// ErrNoLease reports a write that asked to keep an expiry the key does not
// have, or that named a lease the cluster has already let go.
var ErrNoLease = errors.New("iqkvs/etcd: the lease does not exist")

// ErrExpiryNotKept reports a write the cluster applied whose expiry this
// driver could not then make whole.
//
// A write whose lease no longer covers its expiry by the time the cluster has
// accepted it is followed by a renewal of that lease, which restores the
// expiry, as the package documentation describes under expiries and leases.
// This is the renewal failing: the lease had ended, by running out or by being
// revoked, so the key may already be gone, or the renewal itself was refused
// or lost on its way. The write was applied all the same, so the error is
// ambiguous and its retry class forbids retrying it automatically. Its kind is
// a conflict when the lease had ended, as wherever this driver meets a lease
// that has gone, and the renewal's own failure otherwise. The renewal runs
// under the caller's context, so a late write that has used up its deadline
// gets this error, with a timeout's kind, even when its lease still covers
// most of the expiry. As with every error
// this driver returns, no result of the operation comes with it, so a Swap's
// previous value, an Increment's new value and a CompareAndSwap's version are
// not reported even though the write that produced them was made. A caller
// for whom the key matters reads it back.
var ErrExpiryNotKept = errors.New("iqkvs/etcd: the write was applied and its expiry could not be kept")

// classify turns a client library error into the judgement every driver has to
// make: what kind of failure it was, whether a retry could help, and whether a
// write may have been applied anyway.
//
// The cluster's own errors are the part that is specific to this backend. Every
// transport failure goes to [driverutil.Classify], where the ambiguity rule is
// written once for every driver in the repository.
//
// The distinction that matters most here is between a request the cluster
// refused and one it may have applied. etcd answers a write during a leader
// change with a timeout or with the leader having changed, and in both cases
// the write may already be in the raft log: nothing in this driver retries such
// a write, and the classification is how a caller is told not to either.
//
// sent says whether the request had reached the connection. A caller that
// cannot tell must pass true, because a write that may have been applied must
// not be retried automatically.
func classify(err error, isWrite, sent bool) driverutil.Classification {
	if err == nil {
		return driverutil.Classification{}
	}
	err = asEtcdError(err)

	switch {
	case errors.Is(err, ErrCompacted), errors.Is(err, rpctypes.ErrCompacted):
		// The revision is gone. Nothing was written and nothing is wrong with
		// the cluster: the caller named a point in history that has been
		// discarded, and starting again from the present succeeds.
		return driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate}
	case errors.Is(err, rpctypes.ErrFutureRev):
		// A revision the cluster has not reached. On a member that is behind
		// this is temporary; on a caller's own arithmetic it is a mistake. The
		// weaker reading is the safe one, because retrying a read costs a round
		// trip and changes nothing.
		return driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff}
	case errors.Is(err, rpctypes.ErrLeaseNotFound), errors.Is(err, ErrNoLease):
		// The lease expired between being chosen and being used. The write did
		// not happen, and granting another lease and writing again succeeds.
		return driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate}
	case errors.Is(err, rpctypes.ErrNoSpace):
		// The cluster's backend quota is full: every write that stores data,
		// and every lease grant, is refused until somebody compacts and
		// defragments or raises the quota and disarms the alarm.
		//
		// It is not a refusal that shows the write did not happen. The server
		// refuses a write for its quota before proposing it, and again while
		// applying it once the alarm is raised, but it applies the write that
		// crossed the quota and then gives it this same error (quotaApplierV3
		// in server/etcdserver/apply/apply.go at v3.6.14), and the client
		// cannot tell the three apart. So a write that was sent may have been
		// applied, and is reported the way the error model reports every such
		// write: ambiguous, and unsafe to retry.
		//
		// A write that never left is not in doubt: it was not applied, and the
		// same write succeeds once somebody has freed space, so it may be
		// retried after a pause. That is the write whose lease the cluster
		// refused to grant, which is asked for before the write is sent; see
		// wrapLeaseError. A read never meets the refusal.
		switch {
		case isWrite && sent:
			return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryUnsafe, Ambiguous: true}
		case isWrite:
			return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
		default:
			return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryNever}
		}
	case errors.Is(err, rpctypes.ErrTooManyRequests):
		return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
	case errors.Is(err, rpctypes.ErrTooManyOps), errors.Is(err, rpctypes.ErrRequestTooLarge),
		errors.Is(err, rpctypes.ErrEmptyKey), errors.Is(err, rpctypes.ErrDuplicateKey),
		errors.Is(err, rpctypes.ErrInvalidSortOption), errors.Is(err, rpctypes.ErrLeaseTTLTooLarge):
		// The cluster read the request and said the request was wrong. None of
		// these becomes right by being sent again.
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	case errors.Is(err, rpctypes.ErrCorrupt):
		return driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever}
	case errors.Is(err, clientv3.ErrNoAvailableEndpoints):
		// No connection was made, so nothing was sent and nothing was applied.
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}
	}

	if permissionDenied(err) {
		// A credential that may not do this. It is a fact about the deployment
		// rather than about the cluster's health, and nothing is retried.
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	}

	if code, ok := grpcCode(err); ok {
		return classifyCode(code, isWrite, sent)
	}
	return driverutil.Classify(err, isWrite, sent)
}

// asEtcdError turns a transport status the cluster produced into the client
// library's own error type, and leaves everything else alone.
//
// The client library does this for the calls it makes, but not for every path a
// response reaches a caller by: a watch's cancellation reason and an error read
// out of a transaction's own reply arrive as a plain status. Normalising before
// the comparisons below means one list of causes rather than one list and a
// second list of the same causes spelled as text.
func asEtcdError(err error) error {
	if errors.As(err, new(rpctypes.EtcdError)) {
		return err
	}
	if converted := rpctypes.Error(err); converted != nil {
		if _, ok := converted.(rpctypes.EtcdError); ok { //nolint:errorlint // the conversion returns the concrete type or the input unchanged
			return converted
		}
	}
	return err
}

// classifyCode maps what the transport said about a request whose own error the
// driver does not recognise.
//
// It is deliberately coarse. The named errors above are the ones a caller
// branches on; this is the net that keeps an unrecognised failure from being
// reported as unknown when the code already says whether it is an outage, a
// deadline or a refusal.
func classifyCode(code codes.Code, isWrite, sent bool) driverutil.Classification {
	switch code {
	case codes.Unavailable:
		// A leader change, a stopped member or a request that timed out inside
		// the cluster all arrive here. A write may already be in the log.
		return driverutil.Classification{
			Kind:      iqkvs.KindNotAvailable,
			Retry:     retryClass(isWrite, sent),
			Ambiguous: isWrite && sent,
		}
	case codes.DeadlineExceeded:
		return driverutil.Classification{
			Kind:      iqkvs.KindTimeout,
			Retry:     retryClass(isWrite, sent),
			Ambiguous: isWrite && sent,
		}
	case codes.Canceled:
		return driverutil.Classification{
			Kind:      iqkvs.KindTimeout,
			Retry:     iqkvs.RetryNever,
			Ambiguous: isWrite && sent,
		}
	case codes.ResourceExhausted:
		return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
	case codes.InvalidArgument, codes.OutOfRange, codes.PermissionDenied,
		codes.Unauthenticated, codes.FailedPrecondition, codes.NotFound:
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	case codes.DataLoss:
		return driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever}
	case codes.Unimplemented:
		return driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever}
	default:
		return driverutil.Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever}
	}
}

// retryClass says whether a failure of this shape may be retried automatically.
//
// A write that may have been applied never may, because retrying it applies it
// twice; a read always may, because reading twice costs a round trip and
// changes nothing. It is the same rule [driverutil.Classify] applies to a
// transport error, applied here to a cluster's own.
func retryClass(isWrite, sent bool) iqkvs.RetryClass {
	if isWrite && sent {
		return iqkvs.RetryUnsafe
	}
	return iqkvs.RetryBackoff
}

// grpcCode returns the transport's own code for an error, when it has one.
//
// status.FromError reports a code for every error, including a plain one, which
// it calls unknown. Telling the two apart matters: an error that is not a
// transport status is one [driverutil.Classify] can say something useful about,
// and reporting it as unknown here would throw that away.
func grpcCode(err error) (codes.Code, bool) {
	var etcdErr rpctypes.EtcdError
	if errors.As(err, &etcdErr) {
		return etcdErr.Code(), true
	}
	if st, ok := status.FromError(err); ok {
		return st.Code(), true
	}
	return codes.Unknown, false
}

// permissionDenied reports a credential the cluster would not let do this.
func permissionDenied(err error) bool {
	return errors.Is(err, rpctypes.ErrPermissionDenied) ||
		errors.Is(err, rpctypes.ErrAuthFailed) ||
		errors.Is(err, rpctypes.ErrInvalidAuthToken) ||
		errors.Is(err, rpctypes.ErrUserEmpty) ||
		errors.Is(err, rpctypes.ErrAuthNotEnabled)
}

// wrap turns a client library error into the portable one, classifying it.
//
// isWrite and sent are what decide whether a failure is ambiguous: a write that
// reached the cluster and then lost its leader may have been applied, and
// nothing in this repository retries such an operation on the caller's behalf.
//
// The scrub happens between the classification and the wrapping, so that both
// judgements are made on the error the client library returned and whatever is
// added to the chain afterwards survives it.
func (s *Store) wrap(op iqkvs.Operation, err error, isWrite, sent bool) error {
	if err == nil {
		return nil
	}
	class := classify(err, isWrite, sent)
	compacted := errors.Is(err, rpctypes.ErrCompacted)
	err = s.cfg.scrub(err)
	if compacted {
		err = fmt.Errorf("%w: %w", ErrCompacted, err)
	}
	return driverutil.Wrap(op, driverName, err, class)
}

// conflict reports a conditional operation that did not hold, or a bounded
// retry loop that ran out of attempts.
//
// It carries [iqkvs.ErrConflict] rather than a backend error because there is
// no backend error: the cluster answered, the comparison was false, and the
// caller's expectation about the key was wrong.
func conflict(op iqkvs.Operation, reason string) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: %s", iqkvs.ErrConflict, reason),
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
}

// invalid reports a caller's mistake this driver detected before sending
// anything.
func invalid(op iqkvs.Operation, sentinel error, reason string) error {
	return driverutil.Invalid(op, driverName, fmt.Errorf("%w: %s", sentinel, reason))
}

// unsupported reports an operation this store's configuration does not offer.
//
// It carries [iqkvs.KindUnsupported] rather than the invalid kind, because a
// caller distinguishing an operation this store cannot perform from an argument
// it did not like reads the kind and not the text.
func unsupported(op iqkvs.Operation, reason string) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: %s", iqkvs.ErrUnsupported, reason),
		driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}

// secrets returns the values in this configuration that must never appear in an
// error, a log, a trace or a metric.
//
// The password is the whole of the list because it is the whole of what leaves
// this process as an argument. The transport security material is bytes handed
// to the transport and never written into a request, and the renderer already
// prints a byte slice's length rather than its contents.
//
// An endpoint is on the list when it carries credentials in its own text, which
// the client library accepts and which a caller copying a URL out of a
// deployment tool writes. The cluster quotes the endpoint back in a dial
// failure, so that text is the second place a credential travels.
func (c Config) secrets() []string {
	var out []string
	if c.Password != "" {
		out = append(out, c.Password)
	}
	for _, endpoint := range c.Endpoints {
		if credential, ok := endpointCredential(endpoint); ok {
			out = append(out, credential)
		}
	}
	return out
}

// endpointCredential returns the credential embedded in an endpoint's userinfo,
// when there is one.
//
// It is parsed by hand rather than with net/url because the endpoints this
// driver is given are mostly not URLs, and a parser that failed on host:port
// would leave the case this exists for unhandled.
func endpointCredential(endpoint string) (string, bool) {
	_, rest, ok := strings.Cut(endpoint, "://")
	if !ok {
		rest = endpoint
	}
	userinfo, _, ok := strings.Cut(rest, "@")
	if !ok {
		return "", false
	}
	_, password, ok := strings.Cut(userinfo, ":")
	if !ok || password == "" {
		return "", false
	}
	return password, true
}

// redactedText is what replaces a credential in text that is about to be
// logged. It is the same marker the configuration renderer uses, so an operator
// reading either sees the same thing where a secret was.
const redactedText = "***"

// shortestCredentialRun is the shortest run of a credential this driver will
// look for in an error.
//
// A backend that quotes back the input it did not understand may truncate it,
// so the text can carry a prefix of the password rather than the whole of it,
// and a scrub that looked only for the whole would leave that prefix behind.
// The floor is here because below it the search stops protecting anything: a
// run of a few characters occurs in text that is nobody's credential, and
// replacing it would destroy the message without hiding a secret that was never
// recoverable from that much of it.
const shortestCredentialRun = 8

// scrub removes this configuration's credentials from an error.
//
// An error whose text carried a credential is replaced rather than wrapped. A
// wrapped error is still reachable with errors.Unwrap and still prints the
// credential when somebody reaches it, and the guarantee this repository makes
// is about the error and not only about its outermost message. The cost is that
// errors.As no longer reaches the client library's type for that one error,
// which is the error that was about to put a password in a log; every other
// error keeps its chain, because the text is compared before anything is
// replaced and an error that carried no credential is returned unchanged.
func (c Config) scrub(err error) error {
	if err == nil {
		return nil
	}
	secrets := c.secrets()
	if len(secrets) == 0 {
		return err
	}
	text, found := scrubText(err.Error(), secrets)
	if !found {
		return err
	}
	return &scrubbedError{text: text}
}

// scrubText replaces every run of every secret it finds, and reports whether it
// replaced anything.
//
// It works from the longest run down so that a text carrying the whole of a
// credential loses the whole of it rather than a prefix, and it keeps going
// afterwards so that a text carrying two differently truncated copies loses
// both. Removing a run that was never a credential is the right way round for
// text about to be logged.
func scrubText(text string, secrets []string) (string, bool) {
	found := false
	for _, secret := range secrets {
		for length := len(secret); length >= 1; length-- {
			if length < shortestCredentialRun && length != len(secret) {
				break
			}
			run := secret[:length]
			if !strings.Contains(text, run) {
				continue
			}
			text = strings.ReplaceAll(text, run, redactedText)
			found = true
		}
	}
	return text, found
}

// scrubbedError is an error's text with the credentials taken out of it.
//
// It deliberately does not unwrap to the error it was made from: an error that
// can be unwrapped is an error somebody prints, and the whole point of this type
// is that the text it replaced is not printable anywhere. What the failure was
// is preserved in the classification the driver attaches beside it, which is
// what a caller branches on.
type scrubbedError struct{ text string }

// Error returns the text with every credential replaced.
func (e *scrubbedError) Error() string { return e.text }

// semaphore bounds how many holders hold a place at once. It is a mutex and a
// count rather than a buffered channel, because the house rules keep channels
// to signals: a waiter waits on a channel of its own, which is closed when a
// place is handed to it, and no channel ever holds more than that signal.
//
// A place given back while somebody waits goes to the longest waiter, and the
// count does not move, so a waiter queued behind the bound is never overtaken
// by an arrival that found the count below it.
type semaphore struct {
	mu      sync.Mutex
	size    int
	held    int
	waiters []chan struct{}
}

// newSemaphore returns a semaphore with size places.
func newSemaphore(size int) *semaphore { return &semaphore{size: size} }

// acquire takes a place, waiting for one to be given back if none is free.
func (s *semaphore) acquire() {
	s.mu.Lock()
	if s.held < s.size {
		s.held++
		s.mu.Unlock()
		return
	}
	ready := make(chan struct{})
	s.waiters = append(s.waiters, ready)
	s.mu.Unlock()
	<-ready
}

// release gives a place back, to the longest waiter if there is one.
func (s *semaphore) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.waiters) > 0 {
		ready := s.waiters[0]
		s.waiters = s.waiters[1:]
		close(ready)
		return
	}
	s.held--
}
