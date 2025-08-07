package integration

import (
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// The timings the wire faults are built on.
//
// They are long by the standards of a loopback connection on purpose. What has
// to be certain is the order of two events, the request reaching the backend
// and the connection dying, and a margin of milliseconds would make the suite
// report an ambiguity model defect on a loaded machine.
const (
	// holdBack is how long a response is held so that a fault can arrive
	// before it does.
	holdBack = 5 * time.Second
	// cutAfter is when the connection is cut, after the request has gone up
	// and well before the held response would come back.
	cutAfter = 500 * time.Millisecond
	// patience is how long a call is given when the fault, rather than the
	// deadline, has to be the thing that ends it.
	//
	// It is several times the hold rather than a little over it, because a call
	// made while answers are being held can pay the hold twice: once for the
	// handshake of a connection the client library opens for it, and once for
	// the reply to the request itself. A budget that covered only the reply
	// ended such a call on its own deadline, which is a different row.
	patience = 5 * (holdBack + cutAfter)
	// defaultCallDeadline is how long a call gets when the deadline is the
	// fault.
	defaultCallDeadline = 250 * time.Millisecond
	// requestPoll is how often the forwarder's byte count is read while a row
	// waits for the subject's request to go out.
	//
	// It is short because what is being waited for is a loopback write that has
	// usually already happened, and the wait is bounded by [cutAfter]: a poll
	// that slept longer would spend the row's whole budget discovering that the
	// request went out at once.
	requestPoll = 2 * time.Millisecond
	// requestPatience bounds how long a row waits for the subject's request to
	// reach the wire.
	//
	// It is longer than [cutAfter], which is what the wait used to be bounded
	// by, because the wait now covers a client library opening a connection and
	// shaking hands before the request it is waiting for is written, and the
	// row before this one takes the previous connection away. It stays well
	// inside [holdBack], because the cut it precedes has to fall while the
	// answer is still being held.
	// It is three seconds because that is what was measured rather than what
	// seemed enough. One of the two Redis libraries writes a caller's request
	// about a second and a half after the call begins when a reply on the same
	// connection is being held, and a bound of one second failed roughly one
	// run in four while reporting that the subject had sent nothing. The hold
	// it sits inside was lengthened with it, so the cut still falls while the
	// answer is held rather than after it has been let through.
	requestPatience = 3 * time.Second
	// arrangeAttempts is how many times the row that cuts after a request is
	// attempted before it is reported as unarrangeable.
	//
	// It is not a retry of a failed assertion, which would be a way of passing
	// a flaky test: nothing is graded on an attempt that is abandoned, and an
	// attempt is abandoned only when the subject put no request on the wire, so
	// there was no fault to classify and nothing to be right or wrong about.
	// Four attempts was chosen against a measured rate of about one attempt in
	// four being abandoned for one of the two Redis libraries.
	arrangeAttempts = 4
	// connectionsAClientMayHold bounds how many connections to one address a
	// subject can be holding, and so how many calls it takes to be sure it is
	// holding none.
	//
	// It is not a guess at a particular client's pool. One of the client
	// libraries here multiplexes several pipes to a single server and chooses
	// between them per call, so a run that emptied one of them and then graded
	// the next call was graded on whichever pipe came up. This is more
	// connections than any client in this repository opens to one address, and
	// a configuration whose pool is larger says so and is used instead.
	connectionsAClientMayHold = 8
)

// Producer says what has to be in place before a fault shape can be caused.
//
// The design's list of fault shapes is written as though one proxy
// produced all of them. It does not, and the difference decides what a
// checkpoint can prove: a proxy can cut a connection and hold a response, and
// it cannot make a name fail to resolve, refuse a credential the server was
// never given, exhaust a pool that belongs to a client, or restart a process.
type Producer uint8

// The things that produce a fault.
const (
	// ProducerProxy is toxiproxy in front of the service, driven through its
	// control API.
	ProducerProxy Producer = iota
	// ProducerDialer is an address chosen so that dialling it fails. It needs
	// no container and no backend, which is why the two rows that use it can
	// be proved before any driver exists.
	ProducerDialer
	// ProducerBackend is a server configured to refuse, or a process stopped
	// and started. Nothing in this package can do either, so a row that needs
	// one is supplied by whoever has such a backend.
	ProducerBackend
	// ProducerClient is the driver's own connection pool, which only a driver
	// has. The proxy supplies the slowness; the exhaustion is the client's.
	ProducerClient
)

// String names the producer, for a skip message that has to say what is
// missing.
func (p Producer) String() string {
	switch p {
	case ProducerProxy:
		return "the toxiproxy in this compose file"
	case ProducerDialer:
		return "a dial to an address chosen to fail"
	case ProducerBackend:
		return "a backend configured to refuse, or restarted"
	case ProducerClient:
		return "a client with a bounded connection pool"
	default:
		return "producer(" + strconv.Itoa(int(p)) + ")"
	}
}

// WireFault binds one row of the store surface's classification table to what
// causes that shape on a connection.
//
// The classification is not restated here. It comes from
// [kvtest.FaultShapes], so a driver held to a row on the wire is held to the
// same licence a store is held to at its seam, and the two cannot drift into
// two opinions about one fault.
type WireFault struct {
	// Shape is the row from the classification table.
	Shape kvtest.FaultShape
	// Producer is what has to exist for this shape to happen.
	Producer Producer
	// Recipe says how it is caused, for the reader of a failure.
	Recipe string
}

// WireFaults returns the eight shapes with what produces each.
//
// It is a function rather than a variable for the reason [kvtest.FaultShapes]
// is, and it pairs with that table row by row: a shape that gained a licence
// there and no producer here would be a shape nobody can check.
func WireFaults() []WireFault {
	recipes := map[string]struct {
		producer Producer
		recipe   string
	}{
		"reset-before-request": {ProducerDialer, "the address refuses a connection, so the client never has one to write the request to; the proxy cannot produce this shape and TestAPublishedPortAcceptsWhileTheProxyIsDisabled is why"},
		"reset-after-request":  {ProducerProxy, "the response is held by a latency toxic and the connection is reset before the hold ends, so the backend has the request and the client has nothing"},
		"delay-past-deadline":  {ProducerProxy, "the response is held for longer than the call's deadline"},
		"name-resolution":      {ProducerDialer, "the address names a host in the reserved invalid domain, which no resolver may answer"},
		"transport-security":   {ProducerDialer, "the address is a listener that answers a handshake with bytes that are not one"},
		"authentication":       {ProducerBackend, "the backend refuses the credentials it was given, which any Redis with an access control list does for a user it has never heard of"},
		"pool-exhaustion":      {ProducerClient, "every connection in the client's pool is held by a call the proxy is delaying"},
		"backend-restart":      {ProducerProxy, "the proxy is disabled under a call in flight and enabled again, which is what a restart looks like to a client"},
	}

	shapes := kvtest.FaultShapes()
	faults := make([]WireFault, 0, len(shapes))
	for _, shape := range shapes {
		bound := recipes[shape.Name]
		faults = append(faults, WireFault{Shape: shape, Producer: bound.producer, Recipe: bound.recipe})
	}
	return faults
}

// Subject issues one write through an address and returns the error its driver
// gave back.
//
// It is a function and not a store because the address is the variable: the
// rows point at a proxy, at a name that does not resolve and at a listener that
// is not a server, and a subject that opened once against one address could be
// held to only three of the eight rows. A subject that keeps a client between
// calls keys it by address for the same reason, and a subject with a bounded
// pool must share that pool between calls or the pool row proves nothing.
type Subject func(ctx context.Context, addr string) error

// WireConfig is what a driver supplies to have the wire faults done to it.
//
// The rows a driver leaves unconfigured are skipped by name with the reason, so
// that a run's output says which of the eight were proved rather than reporting
// success for a suite that did four of them.
type WireConfig struct {
	// Service is the backend the proxy is put in front of.
	Service Service
	// ProxyName is the proxy's name in the control API. A name per driver
	// keeps two suites from removing each other's proxy.
	ProxyName string
	// Port is which of the published proxy listeners this run uses.
	Port ProxyPort

	// Subject is the driver, configured as a caller would.
	Subject Subject

	// Secure is the same driver with transport security on. A handshake
	// failure means nothing to a subject that never attempts one, so the row
	// that causes one is skipped when this is nil.
	Secure Subject

	// Authenticated is the same driver configured with credentials that the
	// backend at AuthenticatedAddress refuses, and Credentials are the strings
	// that must not appear in the error that comes back.
	Authenticated        Subject
	AuthenticatedAddress string
	Credentials          []string

	// Pooled is the same driver over a client whose connection pool is
	// bounded, and PoolSize is how many calls at once exhaust it. NoPool is
	// what a subject says instead when its client has no such pool.
	//
	// It is a subject of its own rather than a size applied to Subject because
	// a bounded pool is not always something a driver's own Config can ask
	// for. Independent pool-wait and response deadlines keep proxy-held replies
	// from timing out first, so the result can be attributed to pool admission
	// rather than a socket read. A caller-supplied client provides those bounds.
	//
	// Exactly one of Pooled with PoolSize, and NoPool, must be given.
	// [checkWireConfig] refuses a run that gives neither, because a row that
	// skips for want of a field nobody has thought about is a row that reads
	// as seven of eight for ever.
	Pooled   Subject
	PoolSize int

	// NoPool says why this subject's client has no pool a call of this shape
	// can exhaust, for the runs where that is the honest answer rather than an
	// omission. It is printed as the row's skip.
	NoPool string

	// CallDeadline is how long a call gets when the deadline is the fault
	// being injected. Zero takes the default.
	CallDeadline time.Duration

	// RequestBytes is the smallest number of bytes Subject's request occupies
	// on the wire.
	//
	// It exists because the row that cuts a connection after the request has
	// gone up has to know that the request went up, and the only thing this
	// package can observe is a byte count: a forwarder reads no protocol. A
	// count alone is not enough, because a client library opens its connection
	// when it needs one and its handshake is carried up the same wire a moment
	// before the request is. Against rueidis the handshake alone satisfied a
	// check that waited for any byte at all, and the cut then fell before the
	// request was written, so the row graded a write that had never left.
	//
	// A size is what separates the two without reading either, so the subject
	// writes a value large enough that no handshake can be mistaken for it and
	// says how large here. Zero skips the requirement and says so in the row.
	RequestBytes int
}

// secretsIn returns the strings this row's subject could leak.
//
// It is the authentication row and no other: the credentials belong to the
// subject built for it, and every other row is driven by a subject that was
// never given any. Treating the whole configuration as secret instead would
// withhold the one thing a reader of a Redis failure needs, which is the error
// the client library produced.
func (c WireConfig) secretsIn(fault WireFault) []string {
	if fault.Shape.Name != "authentication" {
		return nil
	}
	return c.Credentials
}

// poolReason says why this run has no bounded pool to exhaust.
//
// A subject that wrote one down gets its own sentence, so the reader of a skip
// is told which client this is true of and why. One that wrote nothing down is
// told that, which is a different thing and reads as the omission it is.
func (c WireConfig) poolReason() string {
	if c.NoPool != "" {
		return c.NoPool
	}
	return "a subject whose connection pool is bounded and the size of it, which this run did not supply"
}

// deadline returns how long a call gets when the deadline is the fault.
func (c WireConfig) deadline() time.Duration {
	if c.CallDeadline > 0 {
		return c.CallDeadline
	}
	return defaultCallDeadline
}

// RunWireFaults does each fault it can produce to the subject and holds the
// error that comes back to the licence the classification table gives that
// shape.
//
// A row this configuration cannot produce skips rather than passes. That is the
// difference between a suite that reports what it proved and one that reports
// what it attempted, and with no credentials in the compose file and no client
// pool in this package, two of the eight rows always need somebody else's
// backend.
func RunWireFaults(t *testing.T, cfg WireConfig) {
	t.Helper()
	Require(t)
	checkWireConfig(t, cfg)

	control, addr := Front(t, cfg.ProxyName, cfg.Service, cfg.Port)
	warmUp(t, cfg, addr)

	for _, fault := range WireFaults() {
		t.Run(fault.Shape.Name, func(t *testing.T) {
			runWireFault(t, cfg, control, addr, fault)
		})
	}
}

// warmUp writes once through the proxy with no fault on it, and stops the run
// when that does not work.
//
// It runs once before the rows and again immediately before each row whose
// shape is defined by a request having reached the backend, and the second of
// those is not belt and braces. A client library decides for itself when to
// drop a connection and when to open one, so a row that assumed the subject
// still held the connection its last call used was grading whichever of two
// different failures the library happened to be in a position to produce: a
// request lost on an established connection, which is the row, or a fresh
// connection whose handshake never completed, which is a different row
// entirely. Writing immediately beforehand is what makes the connection exist
// when the fault arrives.
//
// Before the rows it does something else as well. A subject that cannot reach
// the backend at all would otherwise produce eight failures that read as eight
// classification defects, and the reader of that report goes looking for a
// defect in the error model rather than for the address the subject was given.
func warmUp(tb testing.TB, cfg WireConfig, addr string) {
	tb.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()

	if err := cfg.Subject(ctx, addr); err != nil {
		tb.Fatalf("the subject could not write through the proxy with no fault on it, so nothing below would be about fault classification: %v", err)
	}
}

// warmEveryConnection opens every connection the subject might choose, so that
// none of them has still to shake hands when a row begins.
//
// The calls are simultaneous on purpose. A client library opens a second
// connection when the first is busy and not before, so repeating a call
// sequentially warms one connection whatever the count, and the row that
// follows can still land on a cold one.
//
// A failure here is the same failure warmUp reports and for the same reason: if
// the subject cannot write through a proxy carrying no fault, nothing below is
// about fault classification.
func warmEveryConnection(tb testing.TB, cfg WireConfig, addr string) {
	tb.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()

	errs := make([]error, connectionsAClientMayHold)
	var wg sync.WaitGroup
	for i := range errs {
		{
			wg.Add(1)
			go func() { defer wg.Done(); errs[i] = cfg.Subject(ctx, addr) }()
		}
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			tb.Fatalf("the subject could not write through the proxy with no fault on it, so nothing below would be about fault classification: %v", err)
		}
	}
}

// holdTheAnswer puts the latency toxic on the proxy and proves it is in force
// before anything is graded against it.
//
// Registering a toxic and having it take effect on a connection that is already
// open are two different events, and the second happens shortly after the first.
// Three rows are built on an answer being held, and a row that started its call
// in that gap measured a backend answering normally: the call succeeded, and the
// run reported that a fault had been classified as a success. So the hold goes
// on first and then one write is made through it, which must take at least as
// long as the hold. That write proves three things at once, that the subject
// reaches the backend, that the connection it will use exists, and that the
// answer on it is being held, and the row that follows is about the fault rather
// than about a race with the control API.
func holdTheAnswer(tb testing.TB, cfg WireConfig, control *Injector, addr string) (release func()) {
	tb.Helper()

	hold := Toxic{
		Name: "hold-the-answer", Type: "latency", Stream: "downstream", Toxicity: 1,
		Attributes: map[string]int{"latency": int(holdBack / time.Millisecond)},
	}
	release = applyToxics(tb, control, cfg.ProxyName, hold)

	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()

	start := time.Now()
	if err := cfg.Subject(ctx, addr); err != nil {
		tb.Fatalf("the subject could not write through the proxy while its answers were held, so nothing below would be about a fault: %v", err)
	}
	if held := time.Since(start); held < holdBack {
		tb.Fatalf("a write through the proxy came back in %v and the hold on it is %v, so the toxic was not in force and the fault below would not have happened", held, holdBack)
	}
	return release
}

// checkWireConfig refuses a configuration that would run against nothing.
//
// Eight skips look like a pass in every report anybody reads, so a run with no
// subject, no proxy name or no listener stops rather than producing them. It is
// a function of its own so that the refusals can be exercised: the same three
// branches reached through [RunWireFaults] need a container, and a guard that
// has never run is a guard nobody has checked.
func checkWireConfig(tb testing.TB, cfg WireConfig) {
	tb.Helper()

	if cfg.Subject == nil {
		tb.Fatal("a wire fault run needs a subject: there is nothing here that issues an operation")
	}
	if cfg.ProxyName == "" {
		tb.Fatal("a wire fault run needs a name for its proxy, so that two suites do not remove each other's")
	}
	if cfg.Port.Host == 0 || cfg.Port.Container == 0 {
		tb.Fatalf("a wire fault run needs one of the published proxy listeners, which %v names", ProxyPorts())
	}
	// The pool row is the one of the eight that skipped on every subject there
	// has ever been, and it skipped because nobody had to say anything about
	// it. Saying "this client has no such pool" is an answer and leaving the
	// fields at their zero values is not, so the two are separated here rather
	// than in the row, where the difference would be invisible.
	if (cfg.Pooled == nil || cfg.PoolSize <= 0) && cfg.NoPool == "" {
		tb.Fatal("a wire fault run says either how many calls at once exhaust its subject's connection pool, with a subject over that pool, or why its client has no pool a call can exhaust; a run that says neither reports seven of eight and calls it a pass")
	}
}

// runWireFault produces one shape and checks what came back.
func runWireFault(t testing.TB, cfg WireConfig, control *Injector, addr string, fault WireFault) {
	t.Helper()

	switch fault.Shape.Name {
	case "reset-before-request":
		wireResetBeforeRequest(t, cfg, control, addr, fault)
	case "reset-after-request":
		wireResetAfterRequest(t, cfg, control, addr, fault)
	case "delay-past-deadline":
		wireDelayPastDeadline(t, cfg, control, addr, fault)
	case "backend-restart":
		wireBackendRestart(t, cfg, control, addr, fault)
	case "name-resolution":
		wireNameResolution(t, cfg, fault)
	case "transport-security":
		wireTransportSecurity(t, cfg, fault)
	case "authentication":
		wireAuthentication(t, cfg, fault)
	case "pool-exhaustion":
		wirePoolExhaustion(t, cfg, control, addr, fault)
	default:
		t.Skipf("no producer is bound to the %q shape", fault.Shape.Name)
	}
}

// gradeWireFault records what the subject said and then holds it to the row.
//
// The recording is not decoration. An assertion that fails prints the licence
// the shape gives and the two or three fields that broke it, and the reader's
// next question is always the same one: what did the client library actually
// hand the driver. Answering it meant reproducing the run by hand, which is how
// a disagreement between a harness and a driver goes unexamined for three
// checkpoints. It is printed on a passing row too, because a row that passes
// for the wrong reason is the thing this whole run exists to catch, and the
// line is what a reader compares between two drivers.
func gradeWireFault(tb testing.TB, cfg WireConfig, fault WireFault, err error) {
	tb.Helper()

	recordOutcome(tb, cfg, fault, err)
	kvtest.AssertFaultClassification(tb, fault.Shape, err)
}

// recordOutcome prints the classification a subject produced, and the error
// only when it certainly carries no credential.
//
// A wire fault error is the one error in this package that a driver built from
// a configuration with a password in it, and the run that produces it is the
// run whose output a reader pastes into a report. So the text is printed when
// the configuration named no credentials and described rather than quoted when
// it did, and the check that the error does not carry them is a separate
// assertion that fails rather than a reason to print it.
func recordOutcome(tb testing.TB, cfg WireConfig, fault WireFault, err error) {
	tb.Helper()

	if err == nil {
		tb.Logf("%s: the subject reported success", fault.Shape.Name)
		return
	}

	var op *iqkvs.OpError
	if !errors.As(err, &op) {
		tb.Logf("%s: the subject returned something that is not an *iqkvs.OpError", fault.Shape.Name)
		return
	}

	detail := err.Error()
	if len(cfg.secretsIn(fault)) > 0 {
		detail = "its text is not shown, because the subject of this row holds a credential and this line is printed before the assertion that the error does not carry it"
	}
	tb.Logf("%s: operation=%v driver=%s kind=%v retry=%v ambiguous=%v retryable=%v: %s",
		fault.Shape.Name, op.Operation, op.Driver, op.Kind, op.Retry,
		iqkvs.IsAmbiguous(err), iqkvs.IsRetryable(err), detail)
}

// wireResetBeforeRequest puts the subject in front of an address that refuses a
// connection, twice over, and holds what comes back to the row.
//
// It does not use the proxy, and that is a correction rather than a
// convenience. The shape is defined by the request not having left the client,
// and the only thing a client can observe that of is a connect or a write of
// its own that failed. A proxy reached through a port this compose file
// publishes cannot fail either: the runtime's own forwarder binds the port on
// this machine and accepts a connection before it discovers there is nothing
// behind it, so a disabled proxy gives the client an established connection, a
// write that succeeds into a socket buffer and a read that fails, which is the
// next row and not this one. The recipe used to say otherwise and the subject
// was right to disagree with it.
// [TestAPublishedPortAcceptsWhileTheProxyIsDisabled] is the evidence.
//
// Both halves are run because they are two different failures that a caller
// meets in two different situations, and a driver can get one right and the
// other wrong. A process that starts while its backend is down never had a
// connection; a process that has been running holds one that stops working, and
// what it reports then depends on whether it noticed the difference between a
// dial that failed and an exchange that did.
func wireResetBeforeRequest(t testing.TB, cfg WireConfig, _ *Injector, _ string, fault WireFault) {
	t.Helper()

	wireResetBeforeRequestVia(t, cfg, fault, Address(t, cfg.Service))
}

// wireResetBeforeRequestVia is the recipe with the backend named, so that what
// it does can be checked without one.
//
// The address is a parameter rather than being read from the configuration
// because the row's own assertions are about a connection that is refused, and
// a check of those needs an address it can take away rather than a container it
// must first start.
func wireResetBeforeRequestVia(t testing.TB, cfg WireConfig, fault WireFault, backend string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()

	// Nothing was ever connected. This is what a process meets when it starts
	// while its backend is down.
	gradeWireFault(t, cfg, fault, cfg.Subject(ctx, RefusedAddress(t)))

	// Connected, and then the address stops accepting. This is what a running
	// process meets when its backend goes away, and it is the half that reaches
	// a driver's pool rather than its constructor.
	forward := NewForwarder(t, backend)
	if err := cfg.Subject(ctx, forward.Address()); err != nil {
		t.Fatalf("the subject could not write through a plain forwarder, so nothing below would be about a fault: %v", err)
	}

	// The connections the subject holds are reset rather than closed, and then
	// the address stops accepting. A reset is what makes the client's own
	// reader fail at once rather than when it next tries to read, so the client
	// has discarded the connection before anything is graded, and the settle is
	// how long it is given to do so.
	forward.Reset()
	forward.Stop()
	time.Sleep(cutAfter)

	gradeWireFault(t, cfg, fault, theCallThatFoundNoConnection(t, ctx, cfg, forward.Address()))
}

// theCallThatFoundNoConnection returns the error from the first call the
// subject makes with nothing left to write into.
//
// A client that was still holding a connection writes its request into a socket
// whose other end has gone, and that failure is genuinely ambiguous: the bytes
// left the process and nobody can say what became of them. This row is about
// the other one, the request that never left, so the calls that meet a dead
// connection are part of producing the shape rather than the shape itself.
//
// They used to be drained by a fixed count, on the reasoning that a client
// holds no more connections than the configuration declares. That count does
// not say when a multiplexed client has stopped holding one: it discards a
// reset pipe from its own background reader rather than on the call that failed,
// so whether the graded call dialled or wrote was decided by how the machine was
// loaded, and the row failed about once in three under a full run while passing
// six times out of six on its own. Waiting for the refused connect grades the
// same fact every time.
//
// The bound is still a bound, and it is what catches a client that never
// notices: one that has not reached a refused connect after this many calls, or
// that is still writing successfully, has failed the row rather than escaped it.
func theCallThatFoundNoConnection(t testing.TB, ctx context.Context, cfg WireConfig, addr string) error {
	t.Helper()

	attempts := max(connectionsAClientMayHold, cfg.PoolSize) + 1
	var err error
	for range attempts {
		err = cfg.Subject(ctx, addr)
		switch {
		case err == nil:
			t.Fatalf("the subject wrote successfully through an address that stopped accepting, "+
				"so it is holding a connection nothing here can take away, after %d calls", attempts)
		case !theRequestMayHaveReachedTheSocket(err):
			return err
		}
	}
	t.Fatalf("every one of %d calls failed with the request possibly already written, so the "+
		"subject is still holding connections it has not noticed are gone; the last failure was: %v",
		attempts, err)
	return nil
}

// theRequestMayHaveReachedTheSocket reports whether a failure is one where the
// bytes may have left this process, which is the other half of the reset shape
// and not what the row before it grades.
//
// It reads the transport rather than the subject's own classification, because
// deciding which call to grade by what the driver said about it would grade
// whichever call agreed with the row. A subject that reports something with no
// transport underneath it at all, as the recipe pin in this package's own tests
// does, is graded on its first answer: there is nothing here to wait for.
//
// The refusal and the reset are read in the platform's own numbers, which on
// Windows are Winsock's; see [connectionReset].
func theRequestMayHaveReachedTheSocket(err error) bool {
	if connectionRefused(err) {
		return false
	}
	if connectionReset(err) || errors.Is(err, syscall.EPIPE) || errors.Is(err, io.EOF) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return opErr.Op == "write" || opErr.Op == "read"
	}
	return false
}

// wireResetAfterRequest holds the response and cuts the connection before the
// hold ends, which is the shape the whole ambiguity model exists for.
//
// The order of the two events is what makes it that shape rather than the one
// before it, so it is arranged rather than hoped for, and arranging it takes
// more than putting both faults on the proxy before the call. A client library
// keeps its own connection and decides for itself when to give up on one: with
// the cut already scheduled, whichever of the caller's request and the library's
// own background traffic reached the connection first decided whether the call
// was a request lost in flight or a request that never left, and the run graded
// whichever it got. Against one of the two Redis libraries, repeating the run
// gave both answers.
//
// So every connection is warmed, the hold goes on, the call is started, and the
// cut is added while the call is waiting. A request's worth of bytes has then
// gone up the wire, which this requires rather than assumes and requires by
// size rather than by presence, because a client library's handshake goes up
// the same wire a moment earlier and is not the request. The answer is
// certainly still being held, so the reset arrives after the one and before the
// other. Whether the backend
// applied what it was sent is the thing the row leaves open, because that is
// the ambiguity itself. The cut takes effect at once rather than after a delay,
// because the delay was the part that was being raced.
func wireResetAfterRequest(t testing.TB, cfg WireConfig, control *Injector, addr string, fault WireFault) {
	t.Helper()

	for attempt := 1; attempt <= arrangeAttempts; attempt++ {
		if arrangeResetAfterRequest(t, cfg, control, addr, fault) {
			return
		}
	}
	t.Fatalf("this row could not be arranged in %d attempts: the subject never put a request's worth of bytes on a connection whose answer was being held, so there was never anything in flight for the cut to interrupt", arrangeAttempts)
}

// arrangeResetAfterRequest makes one attempt at the row and reports whether it
// could be arranged.
//
// It returns false rather than failing because a client library chooses its own
// connection and one it has still to open cannot produce this row at all: the
// handshake reply on a new connection is held for exactly as long as any other
// answer, so the request behind it is written after the hold has been let go
// and there is nothing in flight when the cut is due. Warming every connection
// under the hold makes that uncommon and does not make it impossible, because
// the library opens a connection when it wants one.
//
// So the attempt is abandoned rather than graded. Grading it would report a
// driver's classification of a fault that never happened, and failing on it
// would fail a driver for the library's scheduling.
func arrangeResetAfterRequest(t testing.TB, cfg WireConfig, control *Injector, addr string, fault WireFault) bool {
	t.Helper()

	// The path is the subject, then a forwarder of this package's own, then the
	// proxy, then the backend. The proxy holds the answer and the forwarder
	// does the cutting, and the division is the whole reliability of the row.
	// Toxiproxy rebuilds a proxy's chain of faults when the faults change, and
	// a rebuild while an answer is being held lets that answer through, so a
	// run that added the cut during the call sometimes measured a write that
	// succeeded and reported it as a fault the subject had failed to classify.
	// Adding both faults before the call has the opposite trouble: the rebuild
	// takes the connection with it, so the request the row is about is written
	// to a connection the subject opened afterwards, whose handshake the hold
	// then delays past the client library's own bound, and the failure graded
	// is a connection that never came up rather than a request that was lost.
	// A cut this package performs itself is neither: it happens when this code
	// says so, on a connection that certainly carried the request.
	forward := NewForwarder(t, addr)
	through := forward.Address()
	defer forward.Stop()

	// Released at the end of this attempt rather than at the end of the test,
	// so that a second attempt can put its own hold on the proxy.
	defer holdTheAnswer(t, cfg, control, through)()

	// Every connection the subject may choose is made to shake hands while the
	// hold is already in force, and both halves of that are load-bearing.
	//
	// A client library shakes hands on a connection before it writes a caller's
	// request on it, and one of the two Redis libraries here keeps several pipes
	// to one server and picks among them. Warming before the hold does not help,
	// because the library opens a pipe when it wants one and may want a new one
	// afterwards; warming under the hold does, because a pipe that completed a
	// call while the hold was on has shaken hands and its next write is the
	// request.
	//
	// The warming is concurrent because sequential warming warms one
	// connection: one call at a time is served by one connection however many
	// times it is repeated, and simultaneous calls are what make a pool or a
	// multiplexer open a second. Each of these calls waits out the hold, so
	// they cost one hold between them rather than one each.
	warmEveryConnection(t, cfg, through)

	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()

	var (
		wg  sync.WaitGroup
		err error
	)
	before := forward.sentUpstream()
	{
		wg.Add(1)
		go func() { defer wg.Done(); err = cfg.Subject(ctx, through) }()
	}

	if !requestWentUpstream(forward, before, int64(cfg.RequestBytes)) {
		// The call is still waiting on an answer that is still being held, so
		// it is ended rather than waited out: the connection goes away with the
		// forwarder, the context is cancelled, and the error is discarded
		// because this attempt graded nothing.
		forward.Stop()
		cancel()
		wg.Wait()
		return false
	}

	forward.Reset()
	wg.Wait()

	gradeWireFault(t, cfg, fault, err)
	return true
}

// requestWentUpstream waits for the subject's request to go up the wire, and
// reports whether one did.
//
// The row it serves grades the error that comes back as one the subject is
// allowed not to resolve, and that licence is owed only to a request that was
// really sent. The forwarder used to be given an interval and trusted: it
// copied every byte of the request and threw the count away, so a subject that
// buffered its request and sent nothing was graded as though it had sent it,
// and the row licensed ambiguity for a driver that could have known better.
//
// Waiting for any byte at all was not enough either, and the reason is the
// interesting part. A client library opens a connection when it needs one and
// shakes hands on it first, so the bytes that arrive first can be the library's
// own handshake rather than the caller's request. Against rueidis that
// handshake satisfied the wait, the cut fell before the request was written,
// and the row graded a write that had never left while reporting that it had.
// The count is therefore held to a size: the subject writes a value no
// handshake is as large as and declares how large.
//
// What the count proves is still narrower than the row's name, and the
// narrowness is worth stating. A forwarder reads no protocol, so it cannot say
// that the bytes it carried were the request rather than a large piece of
// something else on the same connection, and what became of them at the backend
// is what nobody can say. What it does separate, which is the whole of what was
// missing, is a subject that wrote its request from one that connected, shook
// hands and wrote nothing.
//
// A subject that declares no size is held to one byte, because a stand-in whose
// request is a few bytes has no size to be held to.
//
// The settle afterwards is what the interval was for and is still needed: the
// cut has to fall after the request has had time to arrive and well inside the
// hold, and a cut made in the same instant as the write would be racing the
// forwarder that had just carried it.
func requestWentUpstream(forward *Forwarder, before, want int64) bool {
	deadline := time.Now().Add(requestPatience)
	for forward.sentUpstream()-before < max(want, 1) {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(requestPoll)
	}
	time.Sleep(cutAfter)
	return true
}

// wireDelayPastDeadline holds the response for longer than the caller waits.
func wireDelayPastDeadline(t testing.TB, cfg WireConfig, control *Injector, addr string, fault WireFault) {
	t.Helper()

	holdTheAnswer(t, cfg, control, addr)

	ctx, cancel := context.WithTimeout(context.Background(), cfg.deadline())
	defer cancel()

	gradeWireFault(t, cfg, fault, cfg.Subject(ctx, addr))
}

// wireBackendRestart takes the backend away under a call that is in flight.
//
// Disabling the proxy is a stand-in and is named as one: it drops the
// connections and refuses new ones, which is what a client sees, and it leaves
// the server's process and its data alone, which a real restart does not.
// Proving the half a restart adds, a backend that comes back having forgotten
// what it was told, needs the container runtime and belongs to whoever drives
// it.
func wireBackendRestart(t testing.TB, cfg WireConfig, control *Injector, addr string, fault WireFault) {
	t.Helper()

	holdTheAnswer(t, cfg, control, addr)

	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()

	var (
		wg  sync.WaitGroup
		err error
	)
	{
		wg.Add(1)
		go func() { defer wg.Done(); err = cfg.Subject(ctx, addr) }()
	}

	// Long enough for the request to have been written and to be waiting on an
	// answer that is being held, and short enough to be well inside the hold.
	time.Sleep(cutAfter)

	away, cancelAway := context.WithTimeout(context.Background(), controlTimeout)
	defer cancelAway()
	if disableErr := control.SetEnabled(away, cfg.ProxyName, false); disableErr != nil {
		t.Fatalf("%v", disableErr)
	}
	wg.Wait()

	back, cancelBack := context.WithTimeout(context.Background(), controlTimeout)
	defer cancelBack()
	if enableErr := control.SetEnabled(back, cfg.ProxyName, true); enableErr != nil {
		t.Errorf("the proxy was left disabled: %v", enableErr)
	}

	gradeWireFault(t, cfg, fault, err)
}

// wireNameResolution points the subject at a name no resolver may answer.
func wireNameResolution(t testing.TB, cfg WireConfig, fault WireFault) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()

	gradeWireFault(t, cfg, fault, cfg.Subject(ctx, UnresolvableAddress()))
}

// wireTransportSecurity points a subject that expects a handshake at something
// that cannot give it one.
func wireTransportSecurity(t testing.TB, cfg WireConfig, fault WireFault) {
	t.Helper()

	if cfg.Secure == nil {
		t.Skipf("this shape needs %s: a subject with transport security configured on, which this run did not supply",
			fault.Producer)
	}

	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()

	gradeWireFault(t, cfg, fault, cfg.Secure(ctx, TLSHostileListener(t)))
}

// wireAuthentication points a subject with credentials at a backend that
// refuses them, and checks that the refusal does not carry them.
func wireAuthentication(t testing.TB, cfg WireConfig, fault WireFault) {
	t.Helper()

	if cfg.Authenticated == nil || cfg.AuthenticatedAddress == "" {
		t.Skipf("this shape needs %s: a subject carrying credentials a backend in %s will refuse, which this run did not supply; a driver that refuses to open with credentials rather than sending them has no such subject to give",
			fault.Producer, composeFile)
	}

	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()

	err := cfg.Authenticated(ctx, cfg.AuthenticatedAddress)
	gradeWireFault(t, cfg, fault, err)
	kvtest.AssertNoSecret(t, err, cfg.Credentials...)
}

// wirePoolExhaustion holds every connection the bounded subject has and asks it
// for one more.
//
// The call that is graded is the one that could not have a connection, and
// making that the graded call is the correction this row needed. It used to
// start one more call than the pool could serve, all of them on one short
// deadline, and grade whichever error came back first. The calls holding the
// connections have written their requests and are waiting for answers that are
// being held, so their failure is the deadline row's: sent, ambiguous, unsafe
// to retry. Grading one of those against this row's licence graded the wrong
// fault, and the row failed saying the driver was wrong about an ambiguity it
// had judged correctly.
//
// So the holders and the extra call are separated. The holders are given the
// long patience every other row gives a call it does not want ended by a
// deadline, and their errors are discarded because they are not this shape. The
// extra call is given the same patience, which is what makes the client's own
// limit rather than the caller's deadline the thing that ends it: a deadline
// short enough to fire while the pool is full produces a timeout the client
// cannot tell from any other, and the shape is about the client saying it had
// no connection to give.
func wirePoolExhaustion(t testing.TB, cfg WireConfig, control *Injector, addr string, fault WireFault) {
	t.Helper()

	if cfg.Pooled == nil || cfg.PoolSize <= 0 {
		t.Skipf("this shape needs %s: %s", fault.Producer, cfg.poolReason())
	}

	warmThePool(t, cfg, addr)
	holdTheAnswer(t, cfg, control, addr)

	// Every connection the pool has, taken by a call whose answer is held.
	holding, releaseHolders := context.WithTimeout(context.Background(), patience)
	defer releaseHolders()
	var wg sync.WaitGroup
	for range cfg.PoolSize {
		{
			wg.Add(1)
			go func() { defer wg.Done(); _ = cfg.Pooled(holding, addr) }()
		}
	}
	defer wg.Wait()

	// A settle, because a goroutine that has been started has not yet taken a
	// connection, and an extra call that overtook one of them would find a
	// connection free and prove nothing. It is the shortest wait in this file
	// and is spent inside a hold of ten times its length, so it costs the row
	// nothing to be generous about it.
	time.Sleep(cutAfter)

	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()

	err := cfg.Pooled(ctx, addr)
	if err == nil {
		t.Error("the call made while every connection was held succeeded, so the pool this row names is not the constraint on this subject and the row decided nothing")
		return
	}
	gradeWireFault(t, cfg, fault, err)
}

// warmThePool opens the bounded subject and fills its pool while no fault is in
// force.
//
// It is here because a client opens a connection when it needs one. A row that
// held the answers first would have its holders paying for a handshake through
// the hold, and the extra call would then be waiting for a pool that was still
// filling rather than for one that is full; worse, the constructor's own health
// check would meet the hold and the row would grade a failure to open. That is
// what the first run of this did: it reported a pass whose operation was the
// open rather than the write.
func warmThePool(tb testing.TB, cfg WireConfig, addr string) {
	tb.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()

	// Simultaneous, for the reason [warmEveryConnection] gives: a client opens
	// a second connection when the first is busy and not before, so repeating
	// a call in sequence warms one connection whatever the count.
	errs := make([]error, cfg.PoolSize)
	var wg sync.WaitGroup
	for i := range errs {
		{
			wg.Add(1)
			go func() { defer wg.Done(); errs[i] = cfg.Pooled(ctx, addr) }()
		}
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			tb.Fatalf("the bounded subject could not write through the proxy with no fault on it, so nothing below would be about its pool: %v", err)
		}
	}
}

// applyToxics puts toxics on a proxy and registers their removal.
//
// Applying them in order matters for the pair that produces the ambiguous
// reset: the hold is on the connection before the cut is scheduled, so no
// answer can slip past between the two calls.
// It returns the function that takes them off again, for a caller that arranges
// a row more than once: toxiproxy refuses a second toxic of the same name on
// one proxy, so an attempt that left its own in place made every later attempt
// fail with "toxic already exists" rather than arrange anything. That is why
// the row that retries could never retry, and it failed on the very case the
// retries exist for, an attempt the client's scheduling made unarrangeable.
//
// The removal is registered as a cleanup as well, because a caller that fails
// part way through an attempt still owes the next test a proxy with nothing on
// it, and removing a toxic that is already gone succeeds.
func applyToxics(t testing.TB, control *Injector, proxy string, toxics ...Toxic) (remove func()) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), controlTimeout)
	defer cancel()

	applied := make([]string, 0, len(toxics))
	for _, toxic := range toxics {
		if err := control.AddToxic(ctx, proxy, toxic); err != nil {
			t.Fatalf("%v", err)
		}
		applied = append(applied, toxic.Name)
	}

	var once sync.Once
	remove = func() {
		once.Do(func() {
			done, stop := context.WithTimeout(context.Background(), controlTimeout)
			defer stop()
			for _, name := range applied {
				if err := control.RemoveToxic(done, proxy, name); err != nil {
					t.Errorf("the toxic %q was left on the proxy: %v", name, err)
				}
			}
		})
	}
	t.Cleanup(remove)
	return remove
}

// UnresolvableAddress returns an address whose host cannot resolve.
//
// The invalid top-level domain is reserved for exactly this, so no resolver may
// answer for it and no resolver's wildcard answers for it either, which is what
// separates this from a name somebody has not registered yet.
func UnresolvableAddress() string {
	return "iqkvs-no-such-host.invalid:65535"
}

// TLSHostileListener starts a listener that answers a handshake with bytes that
// are not one, and returns its address.
//
// It is here rather than behind the proxy because a transport security failure
// is not something a proxy can cause: toxiproxy forwards bytes and has no
// opinion about what they are. A listener that speaks nonsense fails the
// handshake in the client, which is where the failure would come from with a
// misconfigured server as well.
//
// Each connection is answered on its own goroutine, because an answer now waits
// for its client to hang up, and the cleanup waits for every one of them so
// that nothing this starts outlives the test that started it.
func TLSHostileListener(tb testing.TB) string {
	tb.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("integration: listening for the handshake test: %v", err)
	}

	// The accept loop is counted as well as the answers, so that the count
	// cannot reach zero while the loop may still start an answer.
	var answering sync.WaitGroup
	tb.Cleanup(func() {
		_ = listener.Close()
		answering.Wait()
	})
	{
		answering.Add(1)
		go func() {
			defer answering.Done()
			for {
				conn, acceptErr := listener.Accept()
				if acceptErr != nil {
					return
				}
				{
					answering.Add(1)
					go func() { defer answering.Done(); refuseTheHandshake(conn) }()
				}
			}
		}()
	}

	return listener.Addr().String()
}

// notAHandshake is the listener's answer to a handshake: a first record whose
// type and version no TLS client accepts.
const notAHandshake = "this is not a handshake\r\n"

// refuseTheHandshake answers a client with bytes that are not a TLS record, and
// hangs up only once the client has.
//
// The order is the point, and Windows is the reason. A socket closed while
// bytes it has received are still unread is reset rather than closed, on every
// platform, and a client's ClientHello is such bytes unless it has been read.
// Linux hands a client whatever arrived before a reset and reports the reset
// only after it, so a client there reads this answer and fails its handshake
// on it. Windows discards what it has received and not yet delivered when a
// reset arrives, so a client there never reads the answer: its read fails with
// WSAECONNABORTED or WSAECONNRESET, which is a lost connection and is
// classified as one, and the transport-security row failed on windows-latest
// grading a fault it is not about. Reading everything the client sends until
// it hangs up leaves nothing unread, so the close is an orderly one wherever
// this runs.
//
// The half close after the answer is the silence that follows it: a client that
// reads on, as one that is not TLS would, sees an end of stream rather than
// waiting. The deadline bounds a client that never hangs up.
func refuseTheHandshake(conn net.Conn) {
	defer func() { _ = conn.Close() }()

	if err := conn.SetDeadline(time.Now().Add(dialTimeout)); err != nil {
		return
	}
	if _, err := conn.Write([]byte(notAHandshake)); err != nil {
		return
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.CloseWrite()
	}
	_, _ = io.Copy(io.Discard, conn)
}

// RefusedAddress returns an address on this machine that refuses a connection.
//
// It is here rather than behind the proxy for the reason
// [wireResetBeforeRequest] gives: a port this compose file publishes is bound
// on this machine by the container runtime's own forwarder, which accepts
// before it knows whether anything is behind it, so no proxy reached that way
// can refuse a connection. A port that was bound and released can, because
// nothing is listening on it and the kernel answers for it immediately.
//
// The refusal is checked here rather than assumed. The window between releasing
// the port and using it is small and something else on this machine may take
// it, and a test that dialled a stranger's listener would report whatever that
// listener did as a driver's classification.
func RefusedAddress(tb testing.TB) string {
	tb.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("integration: binding a port to release it: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		tb.Fatalf("integration: releasing the port again: %v", err)
	}

	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.Dial("tcp", addr)
	if err == nil {
		_ = conn.Close()
		tb.Fatalf("integration: %s accepted a connection after its listener was closed, so it cannot stand for a refused one", addr)
	}
	return addr
}

// Forwarder is a listener on this machine that passes bytes to a backend and
// can be taken away.
//
// It exists because the fault this package could not produce is the plainest
// one: a client that has a connection, loses it, and is refused when it tries
// to make another. The proxy cannot produce it, for the reason
// [wireResetBeforeRequest] gives, and neither can a port that never accepted,
// because a client that never connected never had a pool to lose. This does
// both halves: while it is up it is an ordinary path to the backend, and
// [Forwarder.Stop] closes the listener and every connection through it at once,
// so the next connect is refused by the kernel rather than accepted by
// something that will reset it later.
type Forwarder struct {
	listener net.Listener

	// upstream counts the bytes carried towards the backend, so that a row can
	// require the subject's request instead of assuming an interval covered it.
	upstream atomic.Int64

	mu     sync.Mutex
	closed bool
	conns  []net.Conn
}

// upstreamCounter carries bytes to the backend and counts what it carried.
//
// It sits on the connection to the backend rather than on the one from the
// subject, because the two are not the same claim: bytes read from the subject
// have been taken out of its socket, and bytes written here have been handed to
// the socket that reaches the backend, which is what a row about a request in
// flight is about. It costs the copy its kernel fast path, and a forwarder that
// carries a request and a reply is not where that matters.
type upstreamCounter struct {
	to net.Conn
	n  *atomic.Int64
}

// Write passes the bytes on and counts what the backend's connection took.
func (u upstreamCounter) Write(p []byte) (int, error) {
	written, err := u.to.Write(p)
	u.n.Add(int64(written))
	return written, err
}

// NewForwarder starts a forwarder to upstream and stops it when the test ends.
func NewForwarder(tb testing.TB, upstream string) *Forwarder {
	tb.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("integration: listening for a forwarder: %v", err)
	}
	f := &Forwarder{listener: listener}
	go f.serve(upstream)
	tb.Cleanup(f.Stop)
	return f
}

// Address returns the address on this machine that reaches the backend through
// this forwarder.
func (f *Forwarder) Address() string { return f.listener.Addr().String() }

// sentUpstream returns how many bytes have been carried towards the backend
// since this forwarder started.
//
// It is cumulative rather than per connection or per call, because a row that
// warms the path before it begins has already sent bytes through here: what a
// caller wants is the count taken before its own call compared with the count
// after, and a counter that reset itself would make that comparison a guess.
func (f *Forwarder) sentUpstream() int64 { return f.upstream.Load() }

// serve accepts connections and joins each to a connection of its own upstream.
//
// A connection that cannot reach the backend is closed rather than held, so a
// forwarder whose backend has gone looks to a client like a backend that
// answers and then stops, which is what it is.
func (f *Forwarder) serve(upstream string) {
	for {
		accepted, err := f.listener.Accept()
		if err != nil {
			return
		}
		out, err := net.DialTimeout("tcp", upstream, dialTimeout)
		if err != nil {
			_ = accepted.Close()
			continue
		}
		if !f.keep(accepted, out) {
			return
		}
		go func() {
			_, _ = io.Copy(upstreamCounter{to: out, n: &f.upstream}, accepted)
			_ = out.Close()
		}()
		go func() { _, _ = io.Copy(accepted, out); _ = accepted.Close() }()
	}
}

// keep remembers a pair so that Stop can close it, and reports whether the
// forwarder is still running.
//
// A pair accepted while Stop was closing would otherwise outlive it, and a
// connection that outlived the forwarder is the one thing that would make the
// address it hands out stop meaning what it says.
func (f *Forwarder) keep(accepted, out net.Conn) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed {
		_ = accepted.Close()
		_ = out.Close()
		return false
	}
	f.conns = append(f.conns, accepted, out)
	return true
}

// Reset sends a TCP reset on every connection through the forwarder and leaves
// the listener open.
//
// A reset rather than a close, and the difference is the row it produces: a
// close arrives as an orderly end of stream and a reset arrives as the peer
// having gone, and a client library may well classify the two differently. The
// zero linger is what turns the close into a reset, because a socket closed with
// no linger discards what it was holding and answers with a reset rather than
// with a polite goodbye.
//
// The listener stays open because the client is meant to be able to connect
// again afterwards, which is what separates this from a backend going away.
func (f *Forwarder) Reset() {
	f.mu.Lock()
	defer f.mu.Unlock()

	for _, conn := range f.conns {
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.SetLinger(0)
		}
		_ = conn.Close()
	}
	f.conns = nil
}

// Stop closes the listener and every connection through it.
//
// It is idempotent, because it is both a test's own step and the cleanup
// registered for it, and a second call must not be an error in either place.
func (f *Forwarder) Stop() {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed {
		return
	}
	f.closed = true
	_ = f.listener.Close()
	for _, conn := range f.conns {
		_ = conn.Close()
	}
	f.conns = nil
}
