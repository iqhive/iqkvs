package etcd

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/stats"
	"iter"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// LeaseResolution is the granularity etcd expresses a lease life at.
//
// A lease is granted for a whole number of seconds and its remaining life is
// reported in whole seconds, so every expiry this driver sets is rounded up to
// a second and the descriptor publishes coarse expiration rather than exact.
const LeaseResolution = time.Second

// MaxLeaseLife is the longest life etcd will grant a lease for.
//
// It is the cluster's own maximum rather than a limit of this driver's, and an
// expiry that needs more than it is refused rather than quietly shortened: a
// write that asked for three centuries and got nine is a write whose caller was
// told nothing.
const MaxLeaseLife = 9_000_000_000 * time.Second

// LeaseState is what is known about a lease that a write might attach to.
//
// Remaining is the cluster's own answer rather than this process's arithmetic,
// and ReadAt is when that answer arrived here. Keeping the two apart is what
// makes the invariant checkable: the life left at the moment of attachment is
// the reported life less the time since the report, and a strategy that lost
// either half could not be shown to satisfy anything.
type LeaseState struct {
	// ID is the lease, or zero when there is no candidate.
	ID int64
	// Known reports whether Remaining was actually read from the cluster. A
	// candidate whose life nobody read is not a candidate, and saying so is
	// different from saying its life is zero.
	Known bool
	// Remaining is the life the cluster reported the lease had.
	Remaining time.Duration
	// ReadAt is when that report was taken, on this process's clock.
	ReadAt time.Time
}

// LeaseRequest is every input the choice of lease depends on.
//
// It is a value rather than a set of arguments because the choice is a pure
// function of it, which is what criterion 41's proof obligation comes down to: a
// function with no hidden state can be exercised by a property test and by a
// fuzz target over inputs no live cluster would produce, and a strategy that
// shortens an expiry can be shown to shorten it without a cluster at all.
type LeaseRequest struct {
	// Strategy is which of the five is in force.
	Strategy LeaseStrategy
	// Requested is the expiry the caller asked for, before any rounding.
	Requested time.Duration
	// Now is this process's clock.
	Now time.Time
	// Candidate is the pooled or application-provided lease, if there is one.
	Candidate LeaseState
	// MinTTL is the shortest life the cluster will keep a lease for.
	MinTTL time.Duration
	// Margin is what covers the disagreement between this process's clock and
	// the cluster's, and the interval between reading a lease's life and
	// attaching to it. It is never less than [LeaseResolution], because the
	// cluster reports a lease's life in whole seconds and a margin finer than
	// that would claim a precision the answer does not carry.
	Margin time.Duration
	// Bucket is the width of one pooled lease's bucket.
	Bucket time.Duration
	// Threshold is the expiry at and above which the hybrid strategy takes a
	// dedicated lease.
	Threshold time.Duration
	// ProvidedID is the lease the application granted, for the provided
	// strategy.
	ProvidedID int64
}

// LeaseChoice is what a strategy decided: which lease to attach, and how much
// life it is claimed to have.
//
// Claimed is the load-bearing field. It is what the driver promises the caller
// about the key it is about to write, and [LeaseInvariant] is the statement
// that it is never less than the expiry the caller asked for.
type LeaseChoice struct {
	// Attach is the existing lease to use, or zero when a lease is to be
	// granted or nothing is to be attached.
	Attach int64
	// Grant reports that a new lease is to be granted for GrantTTL.
	Grant bool
	// GrantTTL is the life to ask the cluster for, a whole number of seconds.
	GrantTTL time.Duration
	// Claimed is the life the attached lease is claimed to have from now.
	Claimed time.Duration
	// Refusal says why no lease could be chosen, and is empty when one was.
	//
	// Refusing is a legitimate outcome rather than a failure of the function.
	// A caller who provided their own lease and let it run down has asked for
	// an expiry the lease cannot give, and attaching it anyway would be
	// promising a life that does not exist.
	Refusal string
}

// RequiredLife is the life a lease must have for a request to be honoured.
//
// It is the caller's expiry raised to the cluster's minimum lease life, plus
// the margin, rounded up to a whole second. Up at every step: a key that
// disappears before the caller asked is data loss and one that lingers is
// untidiness, and that asymmetry is the whole reason this function exists
// rather than a division.
func RequiredLife(req LeaseRequest) time.Duration {
	if beyondALease(req) {
		// Saturated rather than overflowed. The addition below would wrap for a
		// request near the largest duration there is, and a negative
		// requirement would be rounded to nothing and granted as a lease of no
		// seconds at all, which is a key that vanishes at once. [ChooseLease]
		// refuses such a request before this value is used for anything.
		return MaxLeaseLife
	}
	want := max(req.Requested, req.MinTTL)
	margin := max(req.Margin, LeaseResolution)
	return driverutil.RoundUpTTL(want+margin, LeaseResolution)
}

// beyondALease reports a request no lease can carry, which is one whose expiry
// and margin together exceed what the cluster will grant.
func beyondALease(req LeaseRequest) bool {
	want := max(req.Requested, req.MinTTL)
	margin := max(req.Margin, LeaseResolution)
	return want > MaxLeaseLife-margin
}

// RemainingAt returns the life a candidate lease has at an instant, from what
// the cluster reported and when.
//
// It never returns more than was reported and never returns less than zero. A
// clock that went backwards between the report and now would otherwise make a
// lease look longer-lived than it is, which is exactly the direction that
// breaks the invariant.
//
// Nor does it take the time since the report to be less than [clockTick],
// whatever the two readings say. The report is the answer to a round trip, so
// some time has always passed by the time it is used, and a clock that moves
// in ticks can read the same before the request and after the answer. Windows'
// does, and on CI's Windows legs a write took a report of exactly its
// requirement to be exactly its requirement still, and attached to a lease
// that [chooseExactReuse] says is under the requirement by then: a claim of
// life the lease no longer had.
func (s LeaseState) RemainingAt(now time.Time) time.Duration {
	if !s.Known || s.ID == 0 {
		return 0
	}
	elapsed := max(now.Sub(s.ReadAt), 0) + clockTick
	if remaining := s.Remaining - elapsed; remaining > 0 {
		return remaining
	}
	return 0
}

// clockTick is the most a reading of this process's monotonic clock can trail
// the moment it was taken at.
//
// It is Windows' figure. Go reads the monotonic clock there from the
// interrupt time, which moves once per timer tick, and a tick is 15.625
// milliseconds unless something on the machine has asked for finer, so a
// reading can be most of a tick behind and two readings a round trip apart can
// be equal. Elsewhere the clock is read far more finely than that. One figure
// for every platform is the simpler statement, and what it costs a fine clock
// is sixteen milliseconds out of a margin that is never less than a second.
const clockTick = 16 * time.Millisecond

// ChooseLease decides which lease a write with an expiry attaches to.
//
// It is the seam criterion 41 is about, and it is a pure function of
// [LeaseRequest] so that the property it must have can be stated and checked
// without a cluster. That property is [LeaseInvariant]: whatever strategy is in
// force, the life remaining at the moment of attachment is at least the expiry
// the caller asked for after rounding up.
//
// Every strategy honours it by the same mechanism, which is that a candidate
// lease is used only when the life the cluster reported, less the time since
// that report, less the margin, is still enough. A strategy that reused a lease
// on the strength of what it was granted for rather than what it has left would
// pass every test written against a quiet cluster and shorten expiries under
// one that is busy.
func ChooseLease(req LeaseRequest) LeaseChoice {
	if beyondALease(req) {
		return LeaseChoice{Refusal: "the expiry asked for is longer than any lease this cluster will grant, and shortening it silently would be worse than refusing it"}
	}
	required := RequiredLife(req)

	switch req.Strategy {
	case LeaseProvided:
		return chooseProvided(req, required)
	case LeaseReuseExact:
		return chooseExactReuse(req, required)
	case LeaseBucketed:
		return choosePooled(req, required, bucketLife(required, req.Bucket))
	case LeaseHybrid:
		if req.Requested >= req.Threshold {
			return dedicated(required)
		}
		return choosePooled(req, required, bucketLife(required, req.Bucket))
	case LeaseDedicated:
		return dedicated(required)
	default:
		// An unknown strategy grants its own lease. Validate refuses one before
		// a store opens, so reaching this means the field was changed under a
		// running store, and the correctness-first answer is the right one to
		// fall back to.
		return dedicated(required)
	}
}

// dedicated is the choice that grants one lease for this write alone.
func dedicated(required time.Duration) LeaseChoice {
	return LeaseChoice{Grant: true, GrantTTL: required, Claimed: required}
}

// choosePooled reuses the candidate when it still has enough life, and grants a
// lease of the pool's own width when it does not.
//
// grantLife is what a new lease is granted for, which is the bucket's width
// under the bucketed strategy and under the pooled half of the hybrid one. The
// claim is what the candidate actually has left rather than what it was granted
// for, because those are different numbers and only one of them is true.
//
// There is no upper bound on the candidate's life here, and there is one in
// [chooseExactReuse], because these strategies publish the bucket in the
// resolution they advertise: a key attached to a lease holding a whole bucket
// more life than the request asked for is inside what the descriptor said.
func choosePooled(req LeaseRequest, required, grantLife time.Duration) LeaseChoice {
	if remaining := req.Candidate.RemainingAt(req.Now); remaining >= required {
		return LeaseChoice{Attach: req.Candidate.ID, Claimed: remaining}
	}
	// A bucket narrower than the requirement cannot hold it. Granting the
	// requirement instead keeps the invariant and costs the pool one lease that
	// does not line up with a bucket boundary.
	grantLife = max(grantLife, required)
	return LeaseChoice{Grant: true, GrantTTL: grantLife, Claimed: grantLife}
}

// chooseExactReuse attaches a pooled lease whose remaining life is the life this
// request needs, and grants a lease of exactly that life when none has it.
//
// Both ends of the comparison are load bearing and the upper one is what makes
// this strategy different from the bucketed one. The lower end is the invariant:
// a lease with less left than the request needs would shorten the expiry. The
// upper end is the descriptor: this strategy publishes coarse expiration and a
// resolution of a second and the margin, so a key attached to a lease with far
// more life than the request asked for would outlive its expiry by more than the
// store has told its caller it might, and [iqkvs.ExpirationReader] would report
// that longer life to somebody who had read the resolution and believed it. A
// caller who wants keys to share leases whatever their expiries buys that with a
// bucket, which is a width they chose and which the resolution then carries.
//
// What those two ends leave is one reported second, and it is worth working out
// rather than describing, because it is the whole of what this strategy can do.
// The cluster reports a lease's remaining life truncated to a whole second, the
// requirement is a whole second, and the time the report took to arrive, never
// less than [clockTick], is subtracted from it before it is compared. So a
// lease reporting the requirement is already under it by the time it would be
// attached, a lease reporting two seconds more than the requirement is over the
// ceiling, and the one report that is accepted is the requirement and a second.
//
// Two things follow, and [LeaseReuseExact] says what a caller does with them. A
// lease has to have been granted for at least two seconds more than this write
// needs, because a lease never reports more than it was granted for and it has
// been alive for some part of a second by the time anybody reads it. And it is
// reusable for one second of its life rather than throughout: a lease granted
// for two seconds more than the requirement is reusable during its first
// second, and one granted for longer becomes reusable later, when it has run
// down to a second above the requirement. Where the cluster's clock moves in
// ticks, as a member's does on Windows, a lease read in the tick it was granted
// in has lost no time and reports its whole granted life, which is over the
// ceiling, so there the window opens a tick after the grant rather than at it.
func chooseExactReuse(req LeaseRequest, required time.Duration) LeaseChoice {
	remaining := req.Candidate.RemainingAt(req.Now)
	if remaining >= required && remaining <= reuseCeiling(req) {
		return LeaseChoice{Attach: req.Candidate.ID, Claimed: remaining}
	}
	return LeaseChoice{Grant: true, GrantTTL: required, Claimed: required}
}

// reuseCeiling is the longest life a lease may report and still be reusable for
// a request, which is the expiry the caller asked for, the margin, and the
// second a lease is granted in.
//
// It bounds what the cluster reported rather than what the lease holds, and the
// two differ by up to a second because the report is truncated. That second is
// published rather than argued away: the resolution this strategy's descriptor
// carries is this sum and one more second, and [Store.reusesOnATruncatedReport]
// is where it is added. Tightening this bound by the second instead would empty
// the window altogether, because the only report a candidate can be accepted on
// is already the shortest one that clears [RequiredLife].
//
// It is never below [RequiredLife], because the requirement is that same sum
// rounded up to a whole second and rounding up adds less than a second, so the
// window this bounds is never empty.
func reuseCeiling(req LeaseRequest) time.Duration {
	want := max(req.Requested, req.MinTTL)
	margin := max(req.Margin, LeaseResolution)
	return want + margin + LeaseResolution
}

// chooseProvided attaches the application's own lease, or refuses.
//
// It never grants. A caller who asked for their lease to carry the keys has
// said that lease life is theirs to manage, and a driver that quietly granted
// another one would leave a key outliving the session the caller was scoping it
// to.
func chooseProvided(req LeaseRequest, required time.Duration) LeaseChoice {
	switch {
	case req.ProvidedID == 0:
		return LeaseChoice{Refusal: "no lease was provided, and zero is etcd's own word for no lease"}
	case !req.Candidate.Known || req.Candidate.ID != req.ProvidedID:
		return LeaseChoice{Refusal: "the provided lease's remaining life has not been read from the cluster, so no expiry can be promised from it"}
	case req.Candidate.RemainingAt(req.Now) < required:
		return LeaseChoice{Refusal: "the provided lease has less life left than the expiry asked for"}
	default:
		return LeaseChoice{Attach: req.ProvidedID, Claimed: req.Candidate.RemainingAt(req.Now)}
	}
}

// bucketLife rounds a requirement up to a bucket boundary, and then up to a
// whole second.
//
// Up rather than to the nearest, which is the whole difference between a pooled
// strategy that is approximate and one that is wrong. A bucket that rounded
// down would give a key less life than the caller asked for on every request
// that did not land exactly on a boundary, and it would do so invisibly.
//
// The second rounding is there because a bucket is a duration a caller chose
// and need not be a whole number of seconds. A bucket of ten seconds and eight
// nanoseconds produced a life of the same shape, and a lease is granted in
// whole seconds, so the cluster would have rounded it however it pleased.
// [FuzzEtcd_LeaseBucketing] found that; the configuration is also normalised,
// and this is the net under a caller who reaches the pure function directly.
func bucketLife(required, bucket time.Duration) time.Duration {
	bucket = max(bucket, LeaseResolution)
	return driverutil.RoundUpTTL(driverutil.RoundUpTTL(required, bucket), LeaseResolution)
}

// LeaseInvariant reports whether a choice honours the rule every strategy is
// held to, and describes the violation when it does not.
//
// The rule, in one sentence: the life remaining at the moment of attachment, on
// the cluster's clock, is at least the expiry the caller requested after
// rounding up. It is checkable here because the choice records what it claims
// rather than only what it did, so a strategy that attached a lease with two
// seconds left to a write asking for ten is caught by arithmetic rather than by
// somebody noticing a key had gone.
//
// It is the definition of "provably" this checkpoint works to. A strategy is
// proved when this function holds for every input a property test and
// [FuzzEtcd_LeaseBucketing] can reach, when the inputs it reads are the
// cluster's own answers rather than this process's arithmetic, and when the
// deliberately broken variants beside it fail this function. A paragraph of
// reasoning is not a proof; a function that fails on a strategy known to be
// wrong is as close as a checkpoint can get.
func LeaseInvariant(req LeaseRequest, choice LeaseChoice) error {
	required := RequiredLife(req)

	if choice.Refusal != "" {
		if choice.Attach != 0 || choice.Grant {
			return leaseViolation("the choice refuses and attaches at the same time")
		}
		return nil
	}

	switch {
	case choice.Claimed < required:
		return leaseViolation("the life claimed is shorter than the expiry the caller asked for after rounding up")
	case choice.Grant && choice.Attach != 0:
		return leaseViolation("the choice both grants a lease and attaches an existing one")
	case choice.Grant && choice.GrantTTL < choice.Claimed:
		return leaseViolation("the lease is to be granted for less than the life it is claimed to have")
	case choice.Grant && choice.GrantTTL%LeaseResolution != 0:
		return leaseViolation("the lease is to be granted for a fraction of a second, which the cluster rounds as it pleases")
	case choice.Grant && choice.GrantTTL < req.MinTTL:
		return leaseViolation("the lease is to be granted for less than the cluster's minimum lease life")
	case !choice.Grant && choice.Attach == 0:
		return leaseViolation("the choice neither grants, attaches nor refuses")
	case !choice.Grant && choice.Attach != req.Candidate.ID:
		return leaseViolation("the choice attaches a lease that is not the candidate whose life was read")
	case !choice.Grant && choice.Claimed > req.Candidate.RemainingAt(req.Now):
		return leaseViolation("the life claimed is longer than the candidate has left at the moment of attachment")
	}
	return nil
}

// leaseViolation builds the error [LeaseInvariant] reports, which names the rule
// rather than the numbers, because the numbers are derived from a caller's
// expiry and the rule is what a reader needs.
func leaseViolation(reason string) error {
	return invalid(iqkvs.OpSet, iqkvs.ErrInvalidTTL, "the lease strategy broke its own invariant: "+reason)
}

// leaseSeam is the running half of criterion 41: it reads the cluster, calls the pure
// choice function and performs whatever the choice decided.
//
// The split is deliberate. Everything that can be decided without a cluster is
// in [ChooseLease], which a property test drives; everything that needs one is
// here, where the only judgements left are which candidate to offer and whether
// the cluster honoured the grant.
type leaseSeam struct {
	// cfg is behind a pointer for the reason [Store] holds its own that way:
	// a printer that walks this struct would otherwise render the password
	// the configuration carries.
	cfg    *Config
	client *clientv3.Client

	// choose is the pure choice function. It is a field so that a test can put
	// a deliberately broken strategy behind the same seam and show the
	// end-to-end assertion failing, which is the other half of what a proof of
	// this kind has to demonstrate.
	choose func(LeaseRequest) LeaseChoice

	// now is this process's clock, a field for the same reason.
	now func() time.Time

	// renew restarts a lease's life at the length it was granted for. It is
	// the renewal [leaseSeam.settle] makes, a field so that a test can switch
	// it off: settle renews whatever lease does not cover a write's expiry, for
	// whatever reason, so it rescues a strategy that attached the wrong lease
	// as well as a write the cluster was slow to accept, and a test showing a
	// broken strategy failing end to end has to show the strategy alone.
	renew func(context.Context, clientv3.LeaseID) error

	mu sync.Mutex
	// pool maps a lease life to the lease granted for it, for the strategies
	// that share one. It holds no lease under the dedicated strategy and one
	// entry under the provided strategy, which is the application's own.
	pool map[time.Duration]int64
}

// newLeaseSeam builds the seam for a configuration.
func newLeaseSeam(cfg Config, client *clientv3.Client) *leaseSeam {
	return &leaseSeam{
		cfg:    driverutil.KeepConfig(cfg),
		client: client,
		choose: ChooseLease,
		now:    time.Now,
		renew: func(ctx context.Context, id clientv3.LeaseID) error {
			_, err := client.KeepAliveOnce(ctx, id)
			return err
		},
		pool: map[time.Duration]int64{},
	}
}

// margin is what covers the cluster's clock and the interval between reading a
// lease's life and attaching to it.
//
// It is the configuration's, rather than a second statement of the same rule,
// because the descriptor publishes a resolution computed from it and two
// definitions that drifted apart would make the descriptor describe a different
// store from the one writing the keys.
func (l *leaseSeam) margin() time.Duration { return l.cfg.leaseMargin() }

// attachment is the lease a write is about to carry, and the earliest the
// cluster can let that lease go.
//
// It is what [leaseSeam.settle] needs once the write has been accepted. The
// expiry a caller asks for runs from the moment the cluster accepts the write,
// and a lease's life runs from the moment it was granted, or from whenever its
// life was last read: both are earlier, by however long the cluster took to
// answer the requests in between. The margin every expiry is raised by is what
// pays for that interval, and nothing bounds the interval itself.
type attachment struct {
	// lease is the lease to attach, or [clientv3.NoLease] for a write with no
	// expiry.
	lease clientv3.LeaseID
	// lasts is the instant, on this process's clock, before which the lease
	// cannot expire. It is taken before the request that established it was
	// sent, so it is never later than the cluster's own instant.
	lasts time.Time
	// asked is the expiry the caller asked for, before any rounding.
	asked time.Duration
}

// attach returns the lease a write with this expiry must carry, and how long
// it is known to last.
//
// A zero expiry returns no lease, which is a persistent write: etcd detaches
// whatever lease a key had when it is written without one, so a persistent
// write clears an expiry by construction rather than by a second call.
func (l *leaseSeam) attach(ctx context.Context, op iqkvs.Operation, ttl time.Duration) (attachment, error) {
	if ttl <= 0 {
		return attachment{}, nil
	}

	req, choice, err := l.plan(ctx, op, ttl)
	if err != nil {
		return attachment{}, err
	}
	if choice.Refusal != "" {
		return attachment{}, invalid(op, iqkvs.ErrInvalidTTL, choice.Refusal)
	}
	if !choice.Grant {
		// The cluster computed the life it reported after the request for it
		// left, so the lease lasts at least that long from the moment it left.
		return attachment{
			lease: clientv3.LeaseID(choice.Attach),
			lasts: req.Candidate.ReadAt.Add(req.Candidate.Remaining),
			asked: ttl,
		}, nil
	}
	return l.grant(ctx, op, choice, ttl)
}

// settle keeps the promise a write's expiry made, once the cluster has
// accepted the write.
//
// The promise is that a key lives at least as long as its caller asked from
// the moment the cluster accepted it, and the margin keeps it only while the
// grant or the read that fixed the lease's life and the write itself are
// answered within that margin of each other. Anything that puts more than the
// margin between them breaks it, by however much more it was. A cluster slow
// to accept the write is one: a write of twenty seconds that reaches the
// cluster two and a half seconds after its lease was granted has eighteen and
// a half, and CI's Windows legs, whose members synced every entry to a slow
// disk, read a key written for twenty seconds back with nineteen left. A large
// batch is another, on a cluster of ordinary speed: under the dedicated
// strategy its leases are granted one after another before the batch is sent,
// so the first item's lease has been running for every grant after it. So a
// lease whose known life no longer covers the expiry from the moment this is
// called is renewed, which restarts its life at the full length it was granted
// for, from a moment after the write was accepted.
//
// It is called only after a write the cluster accepted, and costs nothing
// unless the write was late: what decides it is this process's clock rather
// than a request. It does not ask why the life falls short, so it covers a
// strategy that attached the wrong lease as surely as a slow write; the
// strategies are held to their invariant without it, by the property test and
// by an end-to-end test that switches it off. What it measures is this
// process's clock, and the margin, which a clock skew bound widens, still
// stands between that clock and the cluster's.
//
// A renewal lengthens the life of every key the lease carries, which under a
// pooled strategy is other writes' keys too. That is the direction a key's
// life may err in, since one that lingers is untidy and one that goes before
// its caller asked is lost data, but it has to be bounded, or a run of writes
// each slower than the margin would renew one pooled lease for as long as the
// run lasted and keep a key written before the run alive throughout. So a
// lease leaves the pool before it is renewed: no write that looks for a lease
// afterwards finds it, and the next write of its length takes a new one. A
// write that found it before then, and is still reading its life or waiting
// for its own write to be accepted, can attach to it and renew it all the
// same, once, so the lease is renewed at most once by each write that found it
// in the pool before its first renewal. A key on a renewed lease therefore
// lives until the lease's granted life has run from its last renewal, and that
// renewal was made by a write that found the lease while it still had life to
// give; [Store.expiryResolution] says what that comes to against the published
// resolution.
//
// The renewals one call needs are made together, at most [renewalsInFlight]
// at a time, because a batch can need one per item. A renewal that cannot be
// made is reported rather than swallowed, after every other one has been
// tried: the write was applied and what it was asked to do was not done, and
// [ErrExpiryNotKept] says so.
//
// The application-provided lease is never renewed. Its life is the
// application's to manage, which is the whole of what that strategy means;
// [Config.Validate] refuses the strategy, so this is the seam's answer for the
// property test rather than one a store gives.
func (l *leaseSeam) settle(ctx context.Context, op iqkvs.Operation, attached ...attachment) error {
	if l.cfg.Leases == LeaseProvided {
		return nil
	}
	// The write was accepted before this reading, and the reading may trail the
	// moment it was taken by a tick.
	accepted := l.now().Add(clockTick)
	var due []clientv3.LeaseID
	for _, a := range attached {
		if a.lease == clientv3.NoLease || a.lasts.Sub(accepted) >= a.asked || slices.Contains(due, a.lease) {
			continue
		}
		due = append(due, a.lease)
	}
	if len(due) == 0 {
		return nil
	}

	for _, id := range due {
		l.forgetID(int64(id))
	}
	failures := make([]error, len(due))
	if len(due) == 1 {
		failures[0] = l.renew(ctx, due[0])
		return renewalError(l.cfg, op, failures)
	}
	slots := newSemaphore(renewalsInFlight)
	var wg sync.WaitGroup
	for i, id := range due {
		slots.acquire()
		wg.Go(func() {
			defer slots.release()
			failures[i] = l.renew(ctx, id)
		})
	}
	wg.Wait()
	return renewalError(l.cfg, op, failures)
}

// renewalsInFlight bounds the renewals one call to [leaseSeam.settle] has
// outstanding at once.
//
// Each is a stream of its own on the client's connection. Enough at once that
// a long batch's renewals take a few round trips rather than one each, and few
// enough that a batch does not open a stream per item at the same moment.
const renewalsInFlight = 8

// plan reads the cluster and applies the pure choice function, without
// performing the choice.
//
// It is separate from attach so that the inputs and the decision can be
// inspected together: the invariant is a statement about a request and a
// choice, and a test that could see only the lease that came back could not
// check it.
func (l *leaseSeam) plan(ctx context.Context, op iqkvs.Operation, ttl time.Duration) (LeaseRequest, LeaseChoice, error) {
	req := LeaseRequest{
		Strategy:   l.cfg.Leases,
		Requested:  ttl,
		Now:        l.now(),
		MinTTL:     l.cfg.minLeaseTTL(),
		Margin:     l.margin(),
		Bucket:     l.cfg.leaseBucket(),
		Threshold:  l.cfg.hybridThreshold(),
		ProvidedID: l.cfg.LeaseID,
	}

	candidate, err := l.candidate(ctx, op, RequiredLife(req))
	if err != nil {
		return req, LeaseChoice{}, err
	}
	req.Candidate = candidate
	// The clock is read again after the round trip the candidate cost, so that
	// the choice is made about the moment it is being made in rather than about
	// the moment the request started.
	req.Now = l.now()
	return req, l.choose(req), nil
}

// candidate offers the strategy whatever lease it might reuse, with its life
// read from the cluster.
//
// The read is the correctness-first half of criterion 41 and it is also its cost: a
// pooled strategy pays a round trip per write to learn what it is attaching to,
// and a strategy that skipped the read to save that round trip would be relying
// on what the lease was granted for rather than what it has left.
func (l *leaseSeam) candidate(ctx context.Context, op iqkvs.Operation, required time.Duration) (LeaseState, error) {
	id, ok := l.candidateID(required)
	if !ok || id == 0 {
		return LeaseState{}, nil
	}

	readAt := l.now()
	resp, err := l.client.TimeToLive(ctx, clientv3.LeaseID(id))
	if err != nil {
		return LeaseState{}, wrapLeaseError(l.cfg, op, err)
	}
	if resp.TTL <= 0 {
		// The cluster has let the lease go. It is not a candidate and it is not
		// an error: under a pooled strategy the next write grants another one,
		// and under the provided strategy the refusal says what happened.
		l.forgetID(id)
		return LeaseState{ID: id, Known: true, Remaining: 0, ReadAt: readAt}, nil
	}
	return LeaseState{
		ID:        id,
		Known:     true,
		Remaining: time.Duration(resp.TTL) * time.Second,
		ReadAt:    readAt,
	}, nil
}

// candidateID returns the lease a strategy would reuse for this requirement.
//
// The exact-reuse strategy asks for the shortest pooled lease that could still
// be accepted for the requirement, and the two pooled strategies ask for the
// lease their bucket holds. The difference is what each of them pools by: a
// bucket is a key both the lookup and the grant agree on, while exact reuse
// files a lease under the requirement that produced it and a later request has
// a requirement of its own, so a lookup under that request's own key would only
// ever find a lease granted for exactly it, which is a lease with less than the
// requirement left by the time it is read. That was the defect this replaces:
// the strategy could not reuse a lease on any input, and the case its
// documentation names, a shorter expiry following a longer one by two seconds,
// is the case [leaseSeam.pooledReusable] finds.
func (l *leaseSeam) candidateID(required time.Duration) (int64, bool) {
	switch l.cfg.Leases {
	case LeaseProvided:
		return l.cfg.LeaseID, true
	case LeaseReuseExact:
		return l.pooledReusable(required)
	case LeaseBucketed:
		return l.pooled(bucketLife(required, l.cfg.leaseBucket()))
	case LeaseHybrid:
		return l.pooled(bucketLife(required, l.cfg.leaseBucket()))
	case LeaseDedicated:
		return 0, false
	default:
		return 0, false
	}
}

// pooled returns the lease held for a life, if there is one.
func (l *leaseSeam) pooled(life time.Duration) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	id, ok := l.pool[life]
	return id, ok
}

// pooledReusable returns the pooled lease granted for the shortest life that
// could still be accepted for a requirement, if the pool holds one.
//
// Two seconds more than the requirement is the bar rather than the requirement
// itself, and the arithmetic is [chooseExactReuse]'s: the only report that
// function accepts is the requirement and a second, a lease never reports more
// than it was granted for, and a lease has been alive for part of a second by
// the time its life has been read. So a lease granted for the requirement, or
// for a second more than it, cannot be accepted on any input, and offering one
// would spend a round trip on an answer that is known here. Every grant this
// strategy makes is filed under its own requirement, so the pool always holds
// exactly such a lease for a length the store has written before; without the
// bar that lease is the shortest thing covering the next write of that length,
// so it is offered and refused on every one of them for ever.
//
// The shortest of what is left rather than the longest, and only one of them,
// because a write reads one candidate's life from the cluster and that read is
// what this strategy pays for. A lease granted for exactly two seconds more is
// in the window during its first second, and a longer one is in the window only
// once it has run down, so the shortest is the one most likely to be accepted
// when a store is writing steadily. The read is still what decides: a candidate
// over the bar may have aged past the window, and nothing here can know that
// without asking.
//
// The scan is linear in the number of distinct lives the pool holds, which is
// the number of distinct expiries a store has been asked for rather than the
// number of keys it has written.
func (l *leaseSeam) pooledReusable(required time.Duration) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	var (
		id       int64
		shortest time.Duration
		found    bool
	)
	for life, held := range l.pool {
		if life < reusableGrant(required) {
			continue
		}
		if !found || life < shortest {
			id, shortest, found = held, life, true
		}
	}
	return id, found
}

// reusableGrant is the shortest life a lease can have been granted for and
// still be worth reading for a request that needs the given life.
//
// It is the requirement and two seconds, for the reason
// [leaseSeam.pooledReusable] gives, and it is a function rather than an
// expression so that the bar and the window [chooseExactReuse] compares against
// are read together by anybody changing either.
func reusableGrant(required time.Duration) time.Duration {
	return required + 2*LeaseResolution
}

// grant asks the cluster for a lease and checks that it got what it asked for.
//
// The check is not a formality. A cluster raises a grant below its minimum
// lease life silently, and a driver that assumed the grant was honoured would
// publish an expiry the cluster never agreed to. Raising is harmless and is
// accepted; anything shorter than the claim is refused, because the claim is
// what the caller is about to be promised.
//
// The life it reports is counted from before the request was sent, because the
// cluster starts a lease's life when it applies the grant, which is later.
func (l *leaseSeam) grant(ctx context.Context, op iqkvs.Operation, choice LeaseChoice, ttl time.Duration) (attachment, error) {
	seconds := driverutil.TTLSeconds(choice.GrantTTL)
	sent := l.now()
	resp, err := l.client.Grant(ctx, seconds)
	if err != nil {
		return attachment{}, wrapLeaseError(l.cfg, op, err)
	}
	life := time.Duration(resp.TTL) * time.Second
	if life < choice.Claimed {
		return attachment{}, invalid(op, iqkvs.ErrInvalidTTL,
			"the cluster granted a lease shorter than the expiry asked for, so the write would expire early")
	}

	if pooled, pooling := l.poolLife(choice); pooling {
		l.mu.Lock()
		l.pool[pooled] = int64(resp.ID)
		l.mu.Unlock()
	}
	return attachment{lease: resp.ID, lasts: sent.Add(life), asked: ttl}, nil
}

// poolLife says which pool entry a newly granted lease is kept under, and
// whether it is kept at all.
func (l *leaseSeam) poolLife(choice LeaseChoice) (time.Duration, bool) {
	switch l.cfg.Leases {
	case LeaseReuseExact, LeaseBucketed, LeaseHybrid:
		return choice.GrantTTL, true
	case LeaseDedicated, LeaseProvided:
		return 0, false
	default:
		return 0, false
	}
}

// forgetID drops a lease the cluster has let go, so that the next write grants
// another rather than reading the same dead lease again.
func (l *leaseSeam) forgetID(id int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for life, held := range l.pool {
		if held == id {
			delete(l.pool, life)
		}
	}
}

// forget drops every pooled lease without revoking any of them.
//
// Revoking would delete the keys they carry, which under a pooled strategy are
// keys written by calls that have already returned successfully. A lease
// expires on its own, which is what it is for.
func (l *leaseSeam) forget() {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pool = map[time.Duration]int64{}
}

// wrapLeaseError classifies a failure of the lease calls.
//
// It is a function rather than a method on Store because the seam is built
// before the store is, and because a lease call is never the write itself: it
// is made before the write is sent, and a write whose lease call failed was
// never sent, so there is no ambiguity to carry. It is classified as exactly
// that, a write that was not sent, which for every failure but one is what a
// read would be given. The one is a grant refused because the cluster's quota
// is exhausted: the write was certainly not applied and succeeds once space
// is freed, so it is full and to be retried after a pause, where a read would
// be told never. Such a grant may have created a lease all the same, as etcd
// applies the request that crosses the quota before refusing it, and that
// lease carries no key and expires on its own.
//
// The configuration arrives as a pointer because that is how the seam holds it,
// for the reason [Store] holds its own that way.
func wrapLeaseError(cfg *Config, op iqkvs.Operation, err error) error {
	return driverutil.Wrap(op, driverName, cfg.scrub(err), classify(err, true, false))
}

// renewalError reports the renewals [leaseSeam.settle] could not make, or
// nothing when it made them all.
//
// It differs from [wrapLeaseError] in the one way that matters: a renewal is
// made after the write was applied rather than before it was sent, so every
// failure of one is a write in doubt, ambiguous and not to be retried
// automatically, whatever [classify] would say of the same error from a
// request that had not been preceded by a write. The cause is
// [ErrExpiryNotKept] with each distinct failure beneath it, once, and how many
// leases it happened to where that was more than one: a batch whose context
// ran out fails every renewal it needed for the same reason, and saying so
// once per item would put kilobytes of the same sentence in a log.
//
// A lease the cluster no longer has is the plainest case. It ran out, or
// another client revoked it, after the cluster accepted the write and before
// the renewal reached it, and either way its keys went with it. Its kind is a
// conflict, as it is wherever this driver meets a lease that has gone: the key
// was changed by something this write did not do. etcd's own error stays in
// the chain beneath an explanation, as every native error does here, so that
// a caller can still reach it; what [classify] would make of it, a write that
// did not happen and may be made again at once, is not what is reported,
// because the classification is this error's own and nothing classifies it
// again. A renewal that failed for any other reason keeps the kind [classify]
// gives it.
func renewalError(cfg *Config, op iqkvs.Operation, failures []error) error {
	type cause struct {
		err   error
		text  string
		count int
	}
	var (
		causes []cause
		kind   = iqkvs.KindUnknown
	)
	for _, err := range failures {
		if err == nil {
			continue
		}
		switch {
		case errors.Is(asEtcdError(err), rpctypes.ErrLeaseNotFound):
			kind = iqkvs.KindConflict
			err = fmt.Errorf("%w: %w", errLeaseEnded, err)
		default:
			if kind == iqkvs.KindUnknown {
				kind = classify(err, true, true).Kind
			}
		}
		err = cfg.scrub(err)
		text := err.Error()
		if i := slices.IndexFunc(causes, func(c cause) bool { return c.text == text }); i >= 0 {
			causes[i].count++
			continue
		}
		causes = append(causes, cause{err: err, text: text, count: 1})
	}
	if len(causes) == 0 {
		return nil
	}
	format := "%w: %w" + strings.Repeat("; %w", len(causes)-1)
	args := make([]any, 0, len(causes)+1)
	args = append(args, ErrExpiryNotKept)
	for _, c := range causes {
		if c.count > 1 {
			args = append(args, fmt.Errorf("%w (%d leases)", c.err, c.count))
			continue
		}
		args = append(args, c.err)
	}
	return driverutil.Wrap(op, driverName, fmt.Errorf(format, args...),
		driverutil.Classification{Kind: kind, Retry: iqkvs.RetryUnsafe, Ambiguous: true})
}

// errLeaseEnded is the cause [renewalError] gives for a lease the cluster no
// longer had when it was asked to renew it.
var errLeaseEnded = errors.New("the lease the write carries ended, by running out or by being revoked, " +
	"after the cluster accepted the write and before it could be renewed, so the key may already have gone")

// Watch subscribes to changes in this store's scope.
//
// It is the first subscription in this tree at the revisioned tier, and the
// three things that makes true are worth stating separately. It is resumable:
// [iqkvs.WatchOptions.FromVersion] names a version this caller has already
// seen, and the subscription begins with the change after it, so a consumer
// that stopped and started again misses nothing in between. It is complete
// while it runs: the consumer's pace holds the cluster's stream back rather
// than events being dropped, so there is no lagged event here and
// WatchOptions.Buffer is unread. And it is subject to compaction: a resumption
// from a revision the cluster has discarded arrives as an
// [iqkvs.EventResyncRequired] with Compacted set, which is the driver contract's
// answer.
//
// Section 7 gives EventReset for a subscription that cannot continue, and
// the driver contract gives EventResyncRequired for a compaction. This driver follows
// 9.4, because [iqkvs.Event.Compacted] exists for exactly this case and a
// consumer that branches on it would never see it if the event were a reset.
// The mapping document records that this is a choice between two sentences of
// the design rather than a reading of one.
//
// An expiry arrives as a deletion. etcd deletes a key whose lease has gone and
// its event says delete; nothing in the response distinguishes that from a
// deletion somebody asked for, so this driver does not invent the distinction.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	if err := s.guard(ctx, iqkvs.OpWatch); err != nil {
		return watchError(err)
	}
	from, err := s.watchFrom(o)
	if err != nil {
		return watchError(err)
	}

	return func(yield func(iqkvs.Event, error) bool) {
		// The subscription's own context, so that a consumer who stops
		// iterating stops the stream. Without it the watcher would outlive the
		// loop and the goroutines behind it would be a leak a Close could not
		// reach.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		// A watcher of this subscription's own rather than the client's shared
		// one, so that closing it ends this subscription's stream and nothing
		// else's.
		watcher := clientv3.NewWatcher(s.client)
		defer func() { _ = watcher.Close() }()

		key, end := prefixRange(s.cfg.Prefix + o.Prefix)
		options := []clientv3.OpOption{clientv3.WithRange(end)}
		if from > 0 {
			options = append(options, clientv3.WithRev(from))
		}
		if o.PrevValue {
			options = append(options, clientv3.WithPrevKV())
		}

		for resp := range watcher.Watch(ctx, key, options...) {
			if !s.deliver(resp, o, yield) {
				return
			}
		}
	}
}

// deliver turns one watch response into events, and reports whether the
// subscription continues.
func (s *Store) deliver(resp clientv3.WatchResponse, o iqkvs.WatchOptions, yield func(iqkvs.Event, error) bool) bool {
	if resp.Canceled {
		if resp.CompactRevision > 0 {
			// The history the caller asked to resume from has been discarded.
			// It is reported as an event rather than as an error because the
			// consumer's next move is to resynchronise and subscribe again,
			// and an error would tell them only that something went wrong.
			yield(iqkvs.Event{
				Type:      iqkvs.EventResyncRequired,
				Compacted: true,
				Version:   versionOf(resp.CompactRevision),
				Time:      time.Now(),
			}, nil)
			return false
		}
		if err := resp.Err(); err != nil {
			yield(iqkvs.Event{}, s.wrap(iqkvs.OpWatch, err, false, true))
		}
		return false
	}
	if err := resp.Err(); err != nil {
		yield(iqkvs.Event{}, s.wrap(iqkvs.OpWatch, err, false, true))
		return false
	}

	for _, ev := range resp.Events {
		event, ok := s.event(ev, o)
		if !ok {
			continue
		}
		if !yield(event, nil) {
			return false
		}
	}
	return true
}

// event turns one change into a portable event, or reports that it is not one
// this subscription asked for.
func (s *Store) event(ev *clientv3.Event, o iqkvs.WatchOptions) (iqkvs.Event, bool) {
	key, inScope := s.portable(string(ev.Kv.Key))
	if !inScope {
		return iqkvs.Event{}, false
	}
	// Prefix is already the range the subscription took; Keys is the filter
	// etcd has no equivalent of, because a watch covers one key or one range
	// and a set of keys is neither.
	if len(o.Keys) > 0 && !slices.Contains(o.Keys, key) {
		return iqkvs.Event{}, false
	}

	event := iqkvs.Event{
		Key:     key,
		Version: versionOf(ev.Kv.ModRevision),
		Time:    time.Now(),
	}
	switch ev.Type {
	case mvccpb.DELETE:
		event.Type = iqkvs.EventDelete
	default:
		event.Type = iqkvs.EventPut
		if o.WithValues {
			// Non-nil even when the value holds no bytes: protocol buffers give
			// back a nil slice for an empty field, and nil is what the portable
			// event uses to say there is no value at all. A subscriber reading
			// events would otherwise be told that a key holding no bytes has
			// none, which is a different fact, and a typed store reading the
			// same events would decode it as a valid zero value while every
			// other read of that key reports it as corrupt.
			event.Value = presentValue(ev.Kv.Value)
		}
	}
	if o.PrevValue && ev.PrevKv != nil {
		event.Prev = presentValue(ev.PrevKv.Value)
	}
	return event, true
}

// presentValue returns a value that is there, distinguishing it from one that
// is not.
//
// etcd hands back a nil slice for a value of no bytes, because that is what a
// protocol buffers field of zero length decodes to, and the portable event uses
// nil to mean no value.
func presentValue(v []byte) []byte {
	if v == nil {
		return []byte{}
	}
	return v
}

// watchFrom turns a caller's resumption point into the revision the
// subscription starts at.
//
// One past the version the caller names, because the caller has seen the change
// at that version and delivering it again would be a duplicate rather than a
// resumption. A zero version starts from the present, which is what a
// subscription with no resumption point means.
func (s *Store) watchFrom(o iqkvs.WatchOptions) (int64, error) {
	if o.FromVersion.IsZero() {
		return 0, nil
	}
	revision, err := revisionOf(iqkvs.OpWatch, o.FromVersion)
	if err != nil {
		return 0, err
	}
	return revision + 1, nil
}

// watchError returns a subscription that yields one error and ends, so that a
// refusal reaches the caller through the sequence they are already ranging
// over.
func watchError(err error) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) {
		yield(iqkvs.Event{}, err)
	}
}

// native returns the cluster key a portable key is stored under.
//
// It is a concatenation rather than an encoding: etcd accepts arbitrary bytes
// in a key, so the caller's key survives unchanged and a person reading the
// cluster sees what the caller wrote.
func (s *Store) native(key string) string { return s.cfg.Prefix + key }

// portable returns the caller's key for a cluster key, and reports whether the
// key belongs to this store's scope at all.
//
// A key outside the scope is skipped rather than returned with the prefix
// still on it, which is the mistake that makes an enumeration look correct and
// hand back keys no subsequent Get will find.
func (s *Store) portable(nativeKey string) (string, bool) {
	if s.cfg.Prefix == "" {
		return nativeKey, true
	}
	return strings.CutPrefix(nativeKey, s.cfg.Prefix)
}

// scopeRange returns the key and range end covering everything this store owns.
//
// The empty prefix is etcd's own convention for the whole keyspace, which is a
// key and an end of one zero byte, and it is why a store with no prefix needs
// [Config.AllowFlush] before it may clear anything.
func (s *Store) scopeRange() (key, end string) {
	return prefixRange(s.cfg.Prefix)
}

// prefixRange returns the key and range end covering every key under a prefix.
func prefixRange(prefix string) (key, end string) {
	if prefix == "" {
		return "\x00", "\x00"
	}
	return prefix, clientv3.GetPrefixRangeEnd(prefix)
}

// rangeOptions turns a portable enumeration into the range one request asks
// for.
//
// The three bounds compose: the scope this store owns, the prefix the caller
// asked for inside it, and the explicit start and end. Each narrows the last,
// and a caller who names a start outside the scope gets the scope's own bound
// rather than a range that reaches another application's keys.
//
// The third result says whether the end is etcd's whole-keyspace sentinel
// rather than a key. The two are the same byte and mean opposite things: a
// range end of one zero byte asks for every key there is, while a key of one
// zero byte is the smallest key a caller can write. Nothing that compares the
// end against a key can tell them apart, so the answer is carried rather than
// recovered.
func (s *Store) rangeOptions(o iqkvs.ScanOptions) (key, end string, whole bool) {
	key, end = prefixRange(s.cfg.Prefix + o.Prefix)
	whole = s.cfg.Prefix+o.Prefix == ""
	if o.Start != "" {
		if start := s.native(o.Start); start > key {
			key = start
		}
	}
	if o.End != "" {
		if stop := s.native(o.End); whole || stop < end {
			end, whole = stop, false
		}
	}
	return key, end, whole
}

// versionOf builds the portable version token from a modification revision.
//
// etcd's revisions are store-wide, monotonic and never reused, so a token needs
// nothing beyond the number: there is no birth stamp here of the kind
// driver/file needs, because no revision this cluster issues can ever name two
// different states of a key.
//
// Eight bytes big-endian rather than decimal text, because the token is opaque
// to callers and a fixed width costs no allocation to compare.
func versionOf(revision int64) iqkvs.Version {
	token := make([]byte, 8)
	//nolint:gosec // a revision is etcd's own counter and is never negative, so the sign change cannot lose information
	binary.BigEndian.PutUint64(token, uint64(revision))
	return iqkvs.Version{Driver: driverName, Token: token}
}

// revisionOf reads the modification revision out of a portable version token.
//
// A zero version is not an error: it is the caller saying they expect the key
// not to exist, and it becomes a comparison on the key's create revision rather
// than on its modification revision.
func revisionOf(op iqkvs.Operation, v iqkvs.Version) (int64, error) {
	if v.IsZero() {
		return 0, nil
	}
	if v.Driver != driverName || len(v.Token) != 8 {
		return 0, invalid(op, iqkvs.ErrInvalidVersion,
			"the token was produced by another driver or is the wrong length; a version belongs to the store that issued it")
	}
	//nolint:gosec // the token was written by versionOf from a non-negative revision, and revisionOf reads only tokens this driver issued
	return int64(binary.BigEndian.Uint64(v.Token)), nil
}

// encodeCursor renders a resumption point for an enumeration.
//
// It carries the revision as well as the key, because an enumeration this
// driver takes is pinned to a revision: a cursor that named only a key would
// resume against whatever the present happened to be, which is the
// enumeration's own definition of a missed key.
func encodeCursor(revision int64, lastKey string) string {
	buf := make([]byte, 8, 8+len(lastKey))
	//nolint:gosec // a revision is etcd's own counter and is never negative
	binary.BigEndian.PutUint64(buf, uint64(revision))
	buf = append(buf, lastKey...)
	return base64.RawURLEncoding.EncodeToString(buf)
}

// decodeCursor reads a resumption point back, for the store whose scope it must
// have come from.
//
// A cursor that does not parse is the caller's mistake rather than the
// cluster's, and it is refused before anything is sent: resuming from a cursor
// this driver cannot read would silently start the enumeration again from the
// beginning, which duplicates everything the caller has already seen.
//
// Parsing is not the whole of reading it. Any text that is base64 of eight
// bytes or more decodes into a revision and a key, and a foreign cursor that
// happened to decode named a revision no cluster has reached and a key outside
// this store, which ended the enumeration at once and handed the caller an
// empty answer rather than a refusal. So the two facts the cursor carries are
// checked against what this store could have written: a revision is positive,
// and a key is inside the scope.
func (s *Store) decodeCursor(cursor string) (revision int64, lastKey string, err error) {
	refuse := func() (int64, string, error) {
		return 0, "", invalid(iqkvs.OpScan, iqkvs.ErrInvalidArgument,
			"the scan cursor is not one this driver issued")
	}
	raw, decodeErr := base64.RawURLEncoding.DecodeString(cursor)
	if decodeErr != nil || len(raw) < 8 {
		return refuse()
	}
	//nolint:gosec // the cursor was written by encodeCursor from a non-negative revision
	revision, lastKey = int64(binary.BigEndian.Uint64(raw[:8])), string(raw[8:])
	if revision <= 0 || !strings.HasPrefix(lastKey, s.cfg.Prefix) {
		return refuse()
	}
	return revision, lastKey, nil
}

// successorOf returns the smallest key greater than the one given, which is how
// a forward enumeration resumes just past what it has already yielded.
func successorOf(key string) string { return key + "\x00" }

// connections counts the transport connections a client this driver built
// currently holds.
//
// Section 10 asks a remote driver to report its connection count and no
// portable Store surface can answer it: a connection is the client library's
// business, and the only seam a driver owns is the one it gives the library
// when it builds the client.
//
// The seam chosen here is the transport's statistics handler rather than a
// dialler. A dialler would have to reimplement the client library's own
// interpretation of an address, which knows about schemes and about unix
// sockets, and a driver that got that subtly wrong would break connections in a
// deployment shape its tests do not have. A statistics handler is additive: the
// library keeps its dialler and this counts what it opened.
type connections struct {
	open atomic.Int64
}

// TagConn is part of the transport's statistics interface and tags nothing.
func (c *connections) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

// HandleConn counts a connection opening and closing.
func (c *connections) HandleConn(_ context.Context, s stats.ConnStats) {
	switch s.(type) {
	case *stats.ConnBegin:
		c.open.Add(1)
	case *stats.ConnEnd:
		c.open.Add(-1)
	}
}

// TagRPC is part of the same interface and tags nothing.
func (c *connections) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

// HandleRPC is part of the same interface and counts nothing: the request count
// section 10 also asks for is taken at the benchmark's own interceptor, where
// it can be attributed to the operation that made it.
func (c *connections) HandleRPC(context.Context, stats.RPCStats) {}

// count returns how many connections are open now.
//
// It can be transiently negative in principle, if the transport reported a
// connection ending that this handler never saw begin, so it is floored: a
// negative count would be read as a number rather than as a defect.
func (c *connections) count() int {
	if n := c.open.Load(); n > 0 {
		return int(n)
	}
	return 0
}
