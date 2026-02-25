package memcached

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// The environment this driver's integration run reads.
//
// They are read here rather than through dev/integration's resolver, and that
// is a gap rather than a preference: the resolver is in the development module,
// which is never released and which a driver module must not require, so the
// two halves of the rule are split. What this file has is the half a driver
// module can hold, which is the skip and the namespace; what it does not have
// is the refusal of an address that came from neither the compose file nor an
// explicit variable, and that refusal is owed.
const (
	integrationEnabled = "IQKVS_IT"
	memcachedAddresses = "IQKVS_MEMCACHED_ADDR"
)

// realExpiriesVar turns on the conformance run that waits for real expiries.
//
// It is a variable of its own rather than part of the integration one, because
// the cost is not the same kind of cost: the table below runs in under a second
// against a live server and this one runs for minutes per protocol. A run that
// turned both on together would make anybody enabling integration tests at all
// wait for this.
const realExpiriesVar = "IQKVS_MEMCACHED_REAL_EXPIRIES"

// integrationAddresses returns the servers to run against, or skips.
//
// The skip is here rather than in each test, so that a test cannot reach a
// backend without passing through it and so that an ordinary run of this
// package waits on nothing.
func integrationAddresses(tb testing.TB) []string {
	tb.Helper()
	if os.Getenv(integrationEnabled) == "" {
		tb.Skipf("%s is unset, so nothing here talks to a server", integrationEnabled)
	}
	raw := os.Getenv(memcachedAddresses)
	if raw == "" {
		tb.Fatalf("%s is set and %s is not, so there is no server to run against", integrationEnabled, memcachedAddresses)
	}
	addrs := strings.Split(raw, ",")
	for i, addr := range addrs {
		addrs[i] = strings.TrimSpace(addr)
		if addrs[i] == "" {
			tb.Fatalf("%s carries an empty address", memcachedAddresses)
		}
	}
	return addrs
}

// integrationFactory builds a store per case against the servers named in the
// environment.
//
// The namespace is taken from the case being run rather than from the protocol,
// because the conformance suite reuses key names between its cases and a real
// server keeps what an earlier case wrote. One namespace for the whole protocol
// made a case that requires a key to be absent meet the key the case before it
// had created.
//
// A prefix per store, so that two runs against one server do not read each
// other's keys and so that a failure leaves only its own behind. That prefix is
// the whole of the cleanup this driver can offer, and the clause the other
// drivers in this phase discharge cannot be discharged here. It asks for the
// prefix to be asserted empty when the test ends, and an assertion that a
// prefix is empty is an enumeration of it: the Redis drivers scan, the etcd
// driver counts under its prefix, and memcached does neither. Its protocols
// offer no listing a client may rely on, this store therefore implements no
// Scan and no prefix removal, and Len is the server's own item count, which
// covers every key on the server rather than this run's prefix and would
// answer the same number whether or not this run left anything behind.
//
// What is not left behind is a growing keyspace, which is the reason the
// absence is tolerable here and would not be on a durable backend. A memcached
// entry is cache: the server reclaims it under memory pressure and the
// integration deployment is a container started for the run, so an abandoned
// key of this run's has a bounded life whoever else is using the server. The
// rule is met by the prefix being unique rather than by the prefix being swept,
// and that difference is stated rather than being left to look like an
// oversight.
func integrationFactory(addrs []string, protocol Protocol) kvtest.Factory {
	return func(tb testing.TB) iqkvs.Store {
		store, err := Open(tb.Context(), Config{
			Addrs:    addrs,
			Protocol: protocol,
			Timeout:  testTimeout,
		})
		if err != nil {
			tb.Fatalf("opening against %v: %v", addrs, err)
		}
		tb.Cleanup(func() { _ = store.Close() })
		return namespacePrefixed(store, kvtest.UniquePrefix(tb))
	}
}

// TestIntegrationConformance runs the portable contract against a real
// memcached, for every protocol.
//
// It decides what an in-process server cannot: that the three protocols this
// package implements are the protocols a memcached speaks rather than the ones
// this package's own server speaks, and that the adapter's library agrees with
// all three about what it stored. Everything else this package decides is
// decided against that in-process server, and what this settles beyond it is in
// MAPPING.md's last table.
//
// The expiry cases are the ones that change shape here. A real server's clock
// cannot be moved, so the suite waits for real time and the contract bounds
// that wait at five seconds; a case that needs longer skips, and nine per
// protocol do. They are not left at that:
// [TestIntegrationConformanceWithRealExpiries] runs eight of the nine with the
// bound raised, and the ninth needs half an hour and is named there.
func TestIntegrationConformance(t *testing.T) {
	addrs := integrationAddresses(t)
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			kvtest.Conformance(t, integrationFactory(addrs, protocol))
		})
	}
}

// TestIntegrationNestedConformance runs the same contract against the container
// through the wrappers, for every value of Config.Protocol.
//
// The table above is one run per protocol and unnested, and a wrapper is where
// a driver's own assumptions about what it is wrapped in show up: a prefix
// changes every key on the wire, the emulating wrapper answers from the store
// what the store cannot do itself, the typed wrapper puts a codec between the
// caller and the bytes, and the fault wrapper injects nothing here and is
// present because a store that keeps the contract through it keeps it through
// anything of that shape.
//
// The four the item names come from the one call the toolkit provides rather
// than being written out, and that is the change this table needed. Written out
// is how the typed one came to be missing: three were listed by hand, the
// fourth was not, and nothing in a list of three says which one is absent. The
// item is one item, so a table that passes three of them has not done it.
//
// The option is the typed nesting's price and is the same one this driver's
// the driver report pays. The toolkit's typed wrapper is a concrete type, so it
// carries Clear and CompareAndSwap whatever the store beneath it carries, and
// this driver publishes neither capability. Its method set therefore advertises
// capabilities its descriptor does not, which is the disagreement the suite
// refuses unless it is told that a declared-unsupported operation is allowed.
// The call takes one set of options for the four, so the other three lose their
// descriptor-consistency check here; the unnested table above keeps that check
// against this server, and TestNestedConformance decides the same wrappers
// against the in-process server without the option.
//
// The prefix over the emulating wrapper is not one of the item's four and stays
// beside them. It is this driver's own composition question rather than the
// item's: it asks whether the substitutes the emulating wrapper supplies still
// hold when every key reaching them has been rewritten first, which is the
// shape a caller of this driver most often builds. Dropping the case to make
// the list match the item would have removed a check rather than tidied one.
func TestIntegrationNestedConformance(t *testing.T) {
	addrs := integrationAddresses(t)

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			factory := integrationFactory(addrs, protocol)

			kvtest.Nestings(t, kvtest.Subject{
				Factory: factory,
			})

			t.Run("PrefixOverEmulate", func(t *testing.T) {
				kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
					return namespace.Prefix(emulate.Wrap(factory(tb)), "nested/")
				})
			})
		})
	}
}

// TestIntegrationConformanceWithRealExpiries runs the suite against a real
// memcached with the contract's bound on waiting raised, so that the expiry
// cases run rather than skip.
//
// It is the answer to what the table above cannot decide, and it is the one
// this driver needed most: this backend's whole expiry mapping is arithmetic on
// a number of seconds the server interprets, including the rule that anything
// above thirty days is read as a Unix timestamp rather than as a duration, and
// an in-process server written in this repository agrees with that arithmetic
// by construction. Only a memcached can disagree with it.
//
// It is opt-in because of what it costs. Eight cases wait out an expiry of up
// to a minute, four protocols run, and the whole of it is minutes rather than
// seconds. The run logs its own wall time per protocol, so the next person to
// add a case knows what they are adding to. It is behind a variable rather than
// behind a skip somebody might not notice.
//
// The bound is derived from the running store rather than written down. The
// suite asks its longest affordable question at an expiry of a minute and then
// waits the contract's own margin past it, so that sum plus a second is the
// smallest bound that lets those cases run, and a store whose published
// resolution grew would raise its own bound rather than start skipping again.
//
// One case still skips and it is the one whose name a reader would most want:
// ExpiryNeverArrivesEarly asks for an hour-long expiry and waits half of it, so
// admitting it would cost half an hour per protocol. What decides that property
// here instead is TestExpiryIsNeverShortened against the in-process server, and
// the descriptor's own expiry rules, which the mapping document states.
func TestIntegrationConformanceWithRealExpiries(t *testing.T) {
	addrs := integrationAddresses(t)
	if os.Getenv(realExpiriesVar) == "" {
		t.Skipf("set %s=1 to run the conformance suite's expiry cases against the server, which wait for real minute-long expiries", realExpiriesVar)
	}

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			factory := integrationFactory(addrs, protocol)
			// The contract is the one the suite would have derived, with the
			// single field changed that decides whether a case waits or skips.
			// Deriving it rather than writing one out is what keeps this run
			// held to the same descriptor as every other.
			contract := kvtest.ContractOf(iqkvs.Inspect(factory(t)))
			contract.MaxTTLWait = contract.TTLFor(time.Minute) + contract.ExpiryWait() + time.Second

			started := time.Now()
			kvtest.Conformance(t, factory, kvtest.WithContract(contract))
			t.Logf("the suite with real expiries took %v", time.Since(started).Round(time.Second))
		})
	}
}

// secondMemcachedAddress names the other server of the pair.
//
// It is a variable of its own rather than a second address in
// IQKVS_MEMCACHED_ADDR, because the two lists mean different things: the run
// above is the portable contract against one deployment, and what that
// deployment is made of is not this driver's business, while the comparison
// below is about a deployment of exactly two servers and has to know which two.
// A run that names one address in the first and nothing here gets the
// conformance table and a comparison that says it was not run.
const secondMemcachedAddress = "IQKVS_MEMCACHED_ADDR_SECOND"

// integrationPair returns the two servers the placement comparison needs.
//
// Two is the smallest deployment in which a placement rule is observable at
// all: with one server every client agrees because there is nothing to choose.
// The skip is loud and names the variable, because a comparison that quietly
// did not run is exactly the kind of green this checkpoint is about.
func integrationPair(tb testing.TB) []string {
	tb.Helper()
	addrs := integrationAddresses(tb)
	if second := strings.TrimSpace(os.Getenv(secondMemcachedAddress)); second != "" {
		addrs = append(addrs, second)
	}
	if len(addrs) < 2 {
		tb.Skipf("set %s to the second memcached of the stack: with one server every client places every key on it and the comparison decides nothing", secondMemcachedAddress)
	}
	return addrs[:2]
}

// TestIntegrationTheAdapterAndTheMetaClientDisagreeAboutWhereAKeyLives decides
// section 32's open question against two real servers.
//
// The same question is decided in process by
// [TestTheAdapterAndTheInHouseClientsDisagreeAboutWhereAKeyLives], and what
// that run cannot decide is the half that is not this repository's code. The
// meta client's ring is written here and the modulus is the maintained client's
// rule copied out of its source, so an in-process comparison of the two is this
// repository comparing itself with its own reading of somebody else's library.
// Here the adapter's own placement puts a thousand keys on two servers that are
// not ours, each key is then looked for on each server by name, and what is
// checked is that every key is where this driver predicted the library would
// put it and that the meta client finds exactly the keys the two rules agree
// about.
//
// The answer is pinned as a prediction rather than as a number, because the
// number is a property of the addresses: both rules hash the address text, so a
// stack published on other ports gives another count for the same disagreement.
// What does not move is that the two rules are different functions, that the
// live placement is the predicted one key for key, and that the proportion is
// neither none nor all.
func TestIntegrationTheAdapterAndTheMetaClientDisagreeAboutWhereAKeyLives(t *testing.T) {
	addrs := integrationPair(t)
	ctx := t.Context()

	// A keyspace of this run's own, because the servers are shared with
	// everything else using the stack and a key another run wrote would be
	// counted here as a key this one placed.
	prefix := fmt.Sprintf("ketama/%d/", time.Now().UnixNano())
	const keys = 1000
	names := make([]string, 0, keys)
	for i := range keys {
		names = append(names, prefix+strconv.Itoa(i))
	}

	adapter, err := Open(ctx, Config{Addrs: addrs, Protocol: ProtocolAdapter, Timeout: testTimeout})
	if err != nil {
		t.Fatalf("opening the adapter against %v: %v", addrs, err)
	}
	t.Cleanup(func() { _ = adapter.Close() })
	for _, key := range names {
		if err := adapter.Set(ctx, key, []byte(key)); err != nil {
			t.Fatalf("writing %q through the adapter: %v", key, err)
		}
	}
	t.Cleanup(func() {
		for _, key := range names {
			_ = adapter.Delete(ctx, key)
		}
	})

	// One store per server, so that "which server holds this key" is answered
	// by asking that server rather than by asking a client with a rule of its
	// own.
	perServer := make([]Store, 0, len(addrs))
	for _, addr := range addrs {
		store, err := Open(ctx, Config{Addrs: []string{addr}, Protocol: ProtocolText, Timeout: testTimeout})
		if err != nil {
			t.Fatalf("opening a store against %s alone: %v", addr, err)
		}
		t.Cleanup(func() { _ = store.Close() })
		perServer = append(perServer, store)
	}

	ring, library := newKetamaRing(addrs), newModulus(addrs)
	predictedAgreement, placed, misplaced := 0, 0, 0
	for _, key := range names {
		if ring.pick(key) == library.pick(key) {
			predictedAgreement++
		}
		holders := make([]int, 0, len(perServer))
		for i, store := range perServer {
			switch _, found, err := store.Get(ctx, key); {
			case err != nil:
				t.Fatalf("asking %s for %q: %v", addrs[i], key, err)
			default:
				if found {
					holders = append(holders, i)
				}
			}
		}
		switch {
		case len(holders) != 1:
			t.Fatalf("%q is on %d of the two servers, so the write went nowhere or went twice", key, len(holders))
		case holders[0] != library.pick(key):
			misplaced++
		default:
			placed++
		}
	}
	if misplaced != 0 {
		t.Errorf("%d of %d keys are on the server the maintained client's rule does not name, so the rule this driver mirrors is no longer the rule that client uses and the helper connection is asking the wrong server",
			misplaced, keys)
	}

	meta, err := Open(ctx, Config{Addrs: addrs, Protocol: ProtocolMeta, Timeout: testTimeout})
	if err != nil {
		t.Fatalf("opening the meta client: %v", err)
	}
	t.Cleanup(func() { _ = meta.Close() })

	found := 0
	for _, key := range names {
		switch _, ok, err := meta.Get(ctx, key); {
		case err != nil:
			t.Fatalf("reading %q through the meta client: %v", key, err)
		default:
			if ok {
				found++
			}
		}
	}

	if found != predictedAgreement {
		t.Errorf("the meta client found %d of the %d keys the adapter wrote and the two placement rules agree about %d of them; the outward answer and the two functions no longer say the same thing",
			found, keys, predictedAgreement)
	}
	if found == keys {
		t.Fatal("the two clients agreed about every key against the real servers, and MAPPING.md says they do not; if this is now true the document has to change with it")
	}
	if found == 0 {
		t.Fatal("the meta client found no key at all, which is not a placement disagreement but a run that wrote and read nothing")
	}
	t.Logf("%d of %d keys written by the adapter over two servers were found by the meta client, which is the number the two placement rules predict, and %d keys were where the maintained client's rule says they are",
		found, keys, placed)
}

// serverClockDrift is how far a server's report of an absolute expiry may stray
// over what was sent because of the server's own clocks rather than this
// driver's arithmetic; see TestIntegrationAnExpiryPastTheThirtyDayBoundaryIsReadBack.
const serverClockDrift = 10 * time.Second

// TestIntegrationAnExpiryPastTheThirtyDayBoundaryIsReadBack is the read the
// conversion in driverutil.MemcachedExpiry exists to prevent.
//
// memcached reads an exptime above 2592000 as an absolute Unix time, so an
// expiry of a month and a second sent as a number of seconds is an expiry in
// January 1970 and the item is gone the moment it is written. Nothing in the
// protocol says so: the write is accepted and the next read is a miss, which is
// indistinguishable from an eviction.
//
// The in-process server cannot decide this. It was written in this repository
// from the same protocol document the conversion was written from, so it agrees
// with the conversion by construction and would go on agreeing with a
// conversion that had the boundary in the wrong place. What decides it is a
// memcached.
//
// Both halves are checked, because the read-back alone would pass against a
// server that had quietly dropped the expiry: the value is there, and the
// expiry the server reports is the one that was asked for rather than one in
// the past or none at all.
func TestIntegrationAnExpiryPastTheThirtyDayBoundaryIsReadBack(t *testing.T) {
	addrs := integrationAddresses(t)
	const day = 24 * time.Hour

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			store, err := Open(t.Context(), Config{Addrs: addrs, Protocol: protocol, Timeout: testTimeout})
			if err != nil {
				t.Fatalf("opening against %v: %v", addrs, err)
			}
			t.Cleanup(func() { _ = store.Close() })
			ctx := t.Context()

			for _, ttl := range []time.Duration{
				30*day - time.Second,
				30 * day,
				30*day + time.Second,
				365 * day,
			} {
				t.Run(ttl.String(), func(t *testing.T) {
					key := fmt.Sprintf("boundary/%d/%s/%d", time.Now().UnixNano(), protocol, ttl/time.Second)
					if err := store.SetTTL(ctx, key, []byte("v"), ttl); err != nil {
						t.Fatalf("writing with an expiry of %v: %v", ttl, err)
					}
					t.Cleanup(func() { _ = store.Delete(ctx, key) })

					value, found, err := store.Get(ctx, key)
					if err != nil {
						t.Fatalf("reading back a value written with an expiry of %v: %v", ttl, err)
					}
					if !found {
						t.Fatalf("a value written with an expiry of %v is already gone, which is what an unconverted duration above the boundary does: the server read it as a time in 1970", ttl)
					}
					if string(value) != "v" {
						t.Errorf("the value read back is %q", value)
					}

					info, err := store.Expiration(ctx, key)
					if err != nil {
						t.Fatalf("reading the remaining expiry: %v", err)
					}
					if info.State != iqkvs.ExpirationScheduled {
						t.Fatalf("the server reports the expiry state as %v, and an expiry was set", info.State)
					}
					// The rounding is up and the protocol carries whole
					// seconds, so the remaining time is the expiry asked for
					// or a little less, and never the other side of the
					// boundary.
					//
					// Above it there is the server's clock as well. memcached
					// turns an absolute time into one of its own against the
					// wall clock it read when it started, and counts down on a
					// clock of its own that ticks once a second, so a wall
					// clock adjusted after the server started moves what it
					// reports for an absolute expiry, and only for one. On a
					// hosted runner every absolute expiry read two seconds
					// over while the relative one beside it did not. What
					// this check is for, an expiry read as a time in 1970 or
					// on the wrong side of the boundary, is off by days or
					// decades, so seconds of the server's drift are let pass.
					over := time.Second
					if ttl >= time.Duration(driverutil.MemcachedRelativeLimit)*time.Second {
						over += serverClockDrift
					}
					if info.Remaining > ttl+over || info.Remaining < ttl-2*time.Second {
						t.Errorf("an expiry of %v is reported as %v remaining, so the number the server kept is not the one this driver meant", ttl, info.Remaining)
					}
				})
			}
		})
	}
}
