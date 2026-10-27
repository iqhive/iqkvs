package integration

import (
	"bufio"
	"context"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// redisInlineSubject is a stand-in driver: it writes one command in the
// protocol's inline form, waits for the reply, and classifies what happened
// with the classifier the drivers use.
//
// It is deliberately the smallest thing that can send a request and wait for an
// answer, because that is what the two resets differ about, and it is not a
// driver: there is no pipelining in it, no pool and no parsing beyond the first
// byte of the reply.
//
// The real drivers are subjects of their own runs now, and this one stays
// beside them rather than being replaced by them, because the two answer
// different questions. A driver's run says what that driver concludes; this one
// says what the harness produced, against a subject whose every judgement is
// four lines away and visibly right. When a driver disagrees with a row, the
// first question is whether the fault or the classification is at fault, and a
// subject that cannot be wrong is how that question gets an answer.
//
// The keys it writes expire by themselves. A stand-in has no store to hand to
// [NewNamespace] and therefore no cleanup that could be asserted, so it writes
// under a prefix of its own that the server removes on its own schedule, which
// is the closest thing to leaving nothing behind that a raw socket can manage.
func redisInlineSubject(tb testing.TB) Subject {
	prefix := kvtest.UniquePrefix(tb)
	var counter atomic.Int64

	return func(ctx context.Context, addr string) error {
		key := prefix + "wire-" + strconv.FormatInt(counter.Add(1), 10)

		var dialer net.Dialer
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		if err != nil {
			// Nothing was written, so the write certainly did not happen.
			return driverutil.Wrap(iqkvs.OpSet, "integration/redis-inline", err,
				driverutil.Classify(err, true, false))
		}
		defer func() { _ = conn.Close() }()

		if deadline, ok := ctx.Deadline(); ok {
			_ = conn.SetDeadline(deadline)
		}

		// Written and then acknowledged, with an expiry so that a run which
		// ends badly leaves nothing for the next one.
		if _, err = conn.Write([]byte("SET " + key + " wire-fault PX 60000\r\n")); err != nil {
			return driverutil.Wrap(iqkvs.OpSet, "integration/redis-inline", err,
				driverutil.Classify(err, true, false))
		}

		reply, err := bufio.NewReader(conn).ReadString('\n')
		if err != nil {
			// The request is on the wire and the answer is not: whether the
			// server applied it cannot be known from here.
			return driverutil.Wrap(iqkvs.OpSet, "integration/redis-inline", err,
				driverutil.Classify(err, true, true))
		}
		if !strings.HasPrefix(reply, "+OK") {
			return driverutil.Invalid(iqkvs.OpSet, "integration/redis-inline",
				iqkvs.ErrInvalidArgument)
		}
		return nil
	}
}

// The wire layer against a proxy in front of a real server, with the stand-in
// above as its subject.
//
// What it decides is the harness rather than a driver: every shape it produces
// is met by a subject that dials once, writes once and reads once, so a row
// that fails here is a row this package produced wrongly. The runs in
// wire_drivers_test.go are the same rows against the drivers, and reading the
// two together is what separates a fault that was not caused from a fault that
// was classified wrongly.
func TestWireFaultsAgainstRedisThroughTheProxy(t *testing.T) {
	RunWireFaults(t, WireConfig{
		Service:   Redis7,
		ProxyName: "iqkvs-wire-faults-redis7",
		Port:      ProxyPorts()[0],
		Subject:   redisInlineSubject(t),
		Secure:    nil,
		NoPool: "the stand-in dials a connection of its own for every call and closes it when the call ends, so it holds nothing between calls and has " +
			"no pool for a later call to be refused a connection from. That is deliberate rather than a gap: what this run decides is the harness, " +
			"and a subject with a pool would be a subject whose own bookkeeping could be the thing that failed. The client's own limit is decided " +
			"against driver/goredis in wire_drivers_test.go.",
	})
}
