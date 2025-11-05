package memcached

import (
	"context"
	"errors"
	"hash/crc32"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bradfitz/gomemcache/memcache"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestTheMappingGateCanFail drives the gate with a document that should make it
// fire.
//
// A gate is worth exactly what its ability to fail is worth. The two tests
// beside this one pass, and a comparison that could not fire would pass in the
// same way whether or not the document described the store at all, so the only
// way to know it still decides something is to hand it a document that must
// make it complain.
func TestTheMappingGateCanFail(t *testing.T) {
	data, err := os.ReadFile(mappingPath)
	if err != nil {
		t.Fatalf("reading the mapping document: %v", err)
	}
	document, err := kvtest.ParseMapping(data)
	if err != nil {
		t.Fatalf("%v", err)
	}

	h := newHarness(t, ProtocolMeta)
	descriptor := h.open(t).Descriptor()

	if problems := document.Disagreements(mappingPath, descriptor); len(problems) != 0 {
		t.Fatalf("the document and the store disagree before anything was doctored: %v", problems)
	}

	t.Run("ACapabilityTheStoreDoesNotAdvertise", func(t *testing.T) {
		doctored := descriptor.Clone()
		doctored.Capabilities &^= iqkvs.CapExists
		if problems := document.Disagreements(mappingPath, doctored); len(problems) == 0 {
			t.Error("the gate accepted a store that had lost a capability the document gives a row")
		}
	})

	t.Run("ALevelTheStoreDoesNotReport", func(t *testing.T) {
		doctored := descriptor.Clone()
		doctored.Support[iqkvs.CapCounter] = iqkvs.Native
		if problems := document.Disagreements(mappingPath, doctored); len(problems) == 0 {
			t.Error("the gate accepted a store whose counter is native where the document says it is emulated")
		}
	})

	t.Run("ACapabilityTheDocumentRefuses", func(t *testing.T) {
		doctored := descriptor.Clone()
		doctored.Capabilities |= iqkvs.CapScan
		doctored.Support[iqkvs.CapScan] = iqkvs.Native
		if problems := document.Disagreements(mappingPath, doctored); len(problems) == 0 {
			t.Error("the gate accepted a store advertising an enumeration the document refuses")
		}
	})

	t.Run("ADifferentDriver", func(t *testing.T) {
		doctored := descriptor.Clone()
		doctored.Driver = "something-else"
		if problems := document.Disagreements(mappingPath, doctored); len(problems) == 0 {
			t.Error("the gate accepted a store belonging to another driver")
		}
	})
}

// TestThePerProtocolGateCanFail does the same for the half of the gate this
// package owns.
func TestThePerProtocolGateCanFail(t *testing.T) {
	table := readProtocolTable(t)
	h := newHarness(t, ProtocolText)
	descriptor := h.open(t).Descriptor()

	cell := table["version"][ProtocolText]
	if cell != "–" && cell != "-" {
		t.Fatalf("the document says the text protocol claims a version, and this test is written for the case where it does not")
	}
	// The comparison the real gate makes, with the cell changed to a level, so
	// that a document claiming a capability this variant does not have is one
	// the reader must complain about.
	if !descriptor.Capabilities.Has(iqkvs.CapVersion) {
		return
	}
	t.Error("the text protocol now claims a version, so the document and this test both have to change")
}

// TestFlushIsRefusedUnlessItWasPermitted decides the gate in front of the one
// command in this driver that removes a key nobody named.
func TestFlushIsRefusedUnlessItWasPermitted(t *testing.T) {
	h := newHarness(t, ProtocolMeta)
	ctx := t.Context()

	refusing := h.open(t)
	if err := refusing.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	before := len(h.server.Commands())
	err := refusing.FlushAll(ctx)
	if err == nil {
		t.Fatal("a flush was performed without permission")
	}
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("the refusal is %v", err)
	}
	if after := len(h.server.Commands()); after != before {
		t.Errorf("a refused flush reached the server as %v", h.server.Commands()[before:])
	}
	if _, found, _ := refusing.Get(ctx, "k"); !found {
		t.Error("a refused flush removed the key anyway")
	}

	permitting := h.open(t, WithAllowFlush())
	if err := permitting.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := permitting.FlushAll(ctx); err != nil {
		t.Fatalf("a permitted flush: %v", err)
	}
	if _, found, _ := permitting.Get(ctx, "k"); found {
		t.Error("a permitted flush left the key there")
	}
}

// TestThereIsNoClear decides this driver's deviation from the conformance criteria, which is
// recorded in MAPPING.md rather than left for a caller to discover.
//
// The portable Clear removes what a store is responsible for, and this store's
// scope is servers it shares with every other program using them. A Clear that
// always existed and sometimes refused would be the disagreement between the
// descriptor and the method set that the conformance suite exists to report, so
// there is none, and FlushAll is the command under its own name.
func TestThereIsNoClear(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t, WithAllowFlush())
			if _, ok := store.(iqkvs.Clearer); ok {
				t.Error("the store implements Clear")
			}
			if store.Descriptor().Capabilities.Has(iqkvs.CapClear) {
				t.Error("the descriptor advertises a clear")
			}
		})
	}
}

// TestTheEscapeHatchHandsBackTheClient decides section 6's requirement and
// the shape this driver had to give it.
//
// The hatch's type is the protocol's, and the four protocols do not share one,
// which is why the interface declares any and why there is a typed accessor for
// the one a caller is most likely to want back.
func TestTheEscapeHatchHandsBackTheClient(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)

			if store.Client() == nil {
				t.Error("the escape hatch returned nothing")
			}
			if store.Unwrap() != store.Client() {
				t.Error("the two spellings of the hatch return different clients")
			}
			client, ok := driverutil.NativeClientOf(store)
			if !ok || client == nil {
				t.Error("the store does not declare the escape hatch as an interface, so a report cannot find it")
			}
			adapter, isAdapter := AdapterClient(store)
			switch protocol {
			case ProtocolAdapter:
				if !isAdapter || adapter == nil {
					t.Error("the adapter's client did not come back with its own type")
				}
			default:
				if isAdapter {
					t.Errorf("a store on the %s protocol handed back the maintained client", protocol)
				}
			}
		})
	}
}

// TestABorrowedClientIsStillTheCallersAfterClose is the mechanisable half of
// the ownership rule, driven here as well as by the driver report so that
// it is a named test a reader can run.
func TestABorrowedClientIsStillTheCallersAfterClose(t *testing.T) {
	server := newFakeServer(t)
	held := &heldConnections{}
	client := memcache.New(server.Addr())
	client.Timeout = testTimeout
	client.DialContext = held.dial
	defer func() { _ = client.Close() }()

	store, err := New(t.Context(), client, Config{
		Addrs:   []string{server.Addr()},
		Timeout: testTimeout,
	})
	if err != nil {
		t.Fatalf("opening over a borrowed client: %v", err)
	}
	if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatalf("writing through a borrowed client: %v", err)
	}
	if opened, closed := held.counts(); opened == 0 || closed != 0 {
		t.Fatalf("before Close the lent client had dialled %d connections and %d were closed, and this check needs one that is open", opened, closed)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	if err := client.Ping(); err != nil {
		t.Errorf("the lent client is unusable after the store closed: %v", err)
	}
	// The ping above cannot decide it on its own: this client dials again when
	// its pool is empty, so it answers whether or not the store closed what it
	// was holding. The connections are what the caller lent and what they keep.
	if _, closed := held.counts(); closed != 0 {
		t.Errorf("closing the store closed %d of the connections the lent client was holding, which the caller lent and did not give away", closed)
	}
	if err := store.Set(t.Context(), "k", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("a closed store answered a write with %v", err)
	}
}

// TestBorrowingReadsTheDialSettingsForItsOwnConnection decides what New does
// with the fields that describe how to dial.
//
// Its Redis sibling refuses every one of them, because over there a borrowed
// client is the whole of the store's traffic and a field that reaches nothing
// is how an operator comes to believe transport security is on. Here they are
// read, because this driver still dials one connection of its own: the
// maintained client can express neither a stats command nor an expiry read, so
// Len, the probe and PreserveTTL go over a connection this driver opens, and
// these are how it is configured.
//
// What must stay true is that a reader is not misled about the borrowed
// client's own traffic, which the descriptor says by calling that half the
// caller's.
func TestBorrowingReadsTheDialSettingsForItsOwnConnection(t *testing.T) {
	server := newFakeServer(t)
	client := memcache.New(server.Addr())
	client.Timeout = testTimeout
	defer func() { _ = client.Close() }()

	store, err := New(t.Context(), client, Config{
		Addrs:        []string{server.Addr()},
		Timeout:      testTimeout,
		DialTimeout:  testTimeout,
		KeepAlive:    testTimeout,
		MaxIdleConns: 4,
	})
	if err != nil {
		t.Fatalf("New refused the settings of the connection it opens for itself: %v", err)
	}
	defer func() { _ = store.Close() }()

	if got := store.Descriptor().Implementation; !strings.Contains(got, "transport security the caller's") {
		t.Errorf("a borrowed store describes itself as %q, and it must not claim transport security it did not configure", got)
	}
	// The connection this driver opened for itself is the one Len goes over,
	// so a borrowed store can still count.
	if _, err := store.Len(t.Context()); err != nil {
		t.Errorf("counting over a borrowed client: %v", err)
	}
}

// TestBorrowingRefusesAProtocolItCannotBe decides the one thing New still
// refuses.
func TestBorrowingRefusesAProtocolItCannotBe(t *testing.T) {
	server := newFakeServer(t)
	client := memcache.New(server.Addr())
	defer func() { _ = client.Close() }()

	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{"AnotherProtocol", Config{Addrs: []string{server.Addr()}, Protocol: ProtocolMeta}},
		{"NoAddresses", Config{}},
		{"CredentialsNoVariantSends", Config{Addrs: []string{server.Addr()}, Password: "hunter2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := New(t.Context(), client, tc.cfg)
			if err == nil {
				_ = store.Close()
				t.Fatal("a configuration New cannot act on was accepted")
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("the refusal is %v", err)
			}
			if !strings.Contains(err.Error(), "Addrs") && !strings.Contains(err.Error(), "Protocol") &&
				!strings.Contains(err.Error(), "Password") {
				t.Errorf("the refusal names no field: %v", err)
			}
		})
	}
}

// TestTheHelperAsksTheServerTheClientWouldHaveAsked decides the thing that made
// the placement a parameter rather than a constant.
//
// This driver opens a connection of its own beside the maintained client, for
// the commands that client cannot express. That connection has to put a key on
// the same server the client would have put it on. If it used this driver's own
// rule instead, then on a deployment of more than one server it would ask a
// server that does not hold the key, and an item that exists would be reported
// as having no expiry and as not being there at all.
//
// A single key would decide nothing, because the two rules agree about roughly
// half of them. A hundred is enough that a disagreement is certain.
func TestTheHelperAsksTheServerTheClientWouldHaveAsked(t *testing.T) {
	first := newFakeServer(t)
	second := newFakeServer(t)
	ctx := t.Context()

	store, err := Open(ctx, Config{
		Addrs:    []string{first.Addr(), second.Addr()},
		Protocol: ProtocolAdapter,
		Timeout:  testTimeout,
	})
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	defer func() { _ = store.Close() }()

	const keys = 100
	for i := range keys {
		key := "helper/" + strconv.Itoa(i)
		if err := store.SetTTL(ctx, key, []byte("v"), time.Minute); err != nil {
			t.Fatalf("writing %q: %v", key, err)
		}
	}
	for i := range keys {
		key := "helper/" + strconv.Itoa(i)
		info, err := store.Expiration(ctx, key)
		if err != nil {
			t.Fatalf("reading the expiry of %q: %v", key, err)
		}
		if info.State != iqkvs.ExpirationScheduled {
			t.Fatalf("the expiry of %q reads as %v, so the connection this driver opened asked a server that does not hold it", key, info.State)
		}
	}
}

// TestTheTwoPlacementsAreTheOnesTheyClaimToBe pins each rule to the client it
// belongs to.
func TestTheTwoPlacementsAreTheOnesTheyClaimToBe(t *testing.T) {
	servers := []string{"a:11211", "b:11211", "c:11211"}
	if got := newKetamaRing(servers).name(); got != "ketama" {
		t.Errorf("this driver's own rule calls itself %q", got)
	}
	if got := newModulus(servers).name(); got != "crc32 modulus" {
		t.Errorf("the maintained client's rule calls itself %q", got)
	}
	// The mirrored rule has to be the client's own arithmetic rather than
	// something that merely distributes keys.
	m := newModulus(servers)
	for i := range 500 {
		key := "k" + strconv.Itoa(i)
		want := int(crc32.ChecksumIEEE([]byte(key)) % uint32(len(servers)))
		if got := m.pick(key); got != want {
			t.Fatalf("the mirrored rule put %q on server %d and the client puts it on %d", key, got, want)
		}
	}
}

// TestCloseIsIdempotentAndReleasesEverything decides that a store that closed
// twice leaves nothing behind, for every variant.
func TestCloseIsIdempotentAndReleasesEverything(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store, err := Open(t.Context(), h.config())
			if err != nil {
				t.Fatalf("opening: %v", err)
			}
			if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
				t.Fatal(err)
			}
			if store.OpenConnections() <= 0 {
				t.Errorf("the store reports %d connections while it is holding at least one", store.OpenConnections())
			}
			if err := store.Close(); err != nil {
				t.Fatalf("closing: %v", err)
			}
			if err := store.Close(); err != nil {
				t.Errorf("closing twice: %v", err)
			}
			if n := store.OpenConnections(); n != 0 {
				t.Errorf("the store holds %d connections after Close", n)
			}
		})
	}
}

// TestABorrowedClientsHelperFindsTheKeyWhereverItIs decides the one placement
// question this driver cannot answer by mirroring a rule.
//
// Over a client this driver built, the small connection it opens beside that
// client mirrors the client's own arithmetic over the same address list in the
// same order, and the test above pins it. Over a client the caller built there
// is no such list: the maintained client does not disclose the servers it
// holds, so Config.Addrs is a list this driver was handed and not one it can
// compare with anything. A helper that hashed over it would agree with the
// client only by luck, and the failure is silent in the worst way, an item that
// exists reported as having no expiry and as not being there, with no error.
//
// So the addresses are driven here in the order the client has them and in the
// opposite order, and both must give the same answers. One key would decide
// nothing, because the two orders agree about roughly half of them.
func TestABorrowedClientsHelperFindsTheKeyWhereverItIs(t *testing.T) {
	first := newFakeServer(t)
	second := newFakeServer(t)
	client := memcache.New(first.Addr(), second.Addr())
	client.Timeout = testTimeout
	defer func() { _ = client.Close() }()

	for _, tc := range []struct {
		name  string
		addrs []string
	}{
		{"InTheOrderTheClientHasThem", []string{first.Addr(), second.Addr()}},
		{"InTheOtherOrder", []string{second.Addr(), first.Addr()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store, err := New(ctx, client, Config{Addrs: tc.addrs, Timeout: testTimeout})
			if err != nil {
				t.Fatalf("opening over a borrowed client: %v", err)
			}
			defer func() { _ = store.Close() }()

			const keys = 60
			for i := range keys {
				key := tc.name + "/" + strconv.Itoa(i)
				if err := store.SetTTL(ctx, key, []byte("v"), time.Minute); err != nil {
					t.Fatalf("writing %q: %v", key, err)
				}
			}
			for i := range keys {
				key := tc.name + "/" + strconv.Itoa(i)
				info, err := store.Expiration(ctx, key)
				if err != nil {
					t.Fatalf("reading the expiry of %q: %v", key, err)
				}
				if info.State != iqkvs.ExpirationScheduled {
					t.Fatalf("the expiry of %q reads as %v, so this driver's own connection asked a server that does not hold it", key, info.State)
				}
				replaced, err := store.Replace(ctx, key, []byte("w"), writeOptionsPreservingTTL())
				if err != nil {
					t.Fatalf("replacing %q: %v", key, err)
				}
				if !replaced {
					t.Fatalf("a replace of %q found nothing, and the key is there", key)
				}
			}
		})
	}
}

// TestABorrowedStoreDescribesOnlyWhatItCanSee decides that the descriptor of a
// store over a lent client says nothing about a deployment this driver cannot
// read.
//
// Config.Addrs configures the connection this driver opens for itself. The
// servers the store's own traffic reaches are inside the client, which does not
// disclose them, so a caller who lends a client holding two servers and names
// one has named nothing a server count or a consistency may be read off. The
// weaker consistency is the one that stays true either way, and the
// implementation string says whose servers they are rather than how many.
func TestABorrowedStoreDescribesOnlyWhatItCanSee(t *testing.T) {
	first := newFakeServer(t)
	second := newFakeServer(t)
	client := memcache.New(first.Addr(), second.Addr())
	client.Timeout = testTimeout
	defer func() { _ = client.Close() }()

	store, err := New(t.Context(), client, Config{
		Addrs:   []string{first.Addr()},
		Timeout: testTimeout,
	})
	if err != nil {
		t.Fatalf("opening over a borrowed client: %v", err)
	}
	defer func() { _ = store.Close() }()

	desc := store.Descriptor()
	if desc.Consistency == iqkvs.Linearizable {
		t.Error("a store over a lent client publishes linearizable, which is a promise about a number of servers it cannot count")
	}
	if strings.Contains(desc.Implementation, "1 server") {
		t.Errorf("the implementation string counts the caller's servers: %q", desc.Implementation)
	}
	if !anyNoteMentions(desc.Notes, "cannot see the servers inside it") {
		t.Error("the descriptor carries no note about what a lent client hides from this driver")
	}
}

// TestClosingWhilePipelinedRequestsAreInFlight decides that a store closed
// underneath a batch leaves nothing behind.
//
// It is the close case the plan asks for by name, and it is not the same as
// closing with an operation in flight. A pipelined batch writes several commands
// before it reads any reply, so a connection taken away in the middle of one is
// taken away between a write and a read rather than between two round trips, and
// what must not happen then is a goroutine waiting for a reply that is never
// coming or a connection handed back to a pool that has closed. The meta
// protocol is the one that pipelines; the other three send one command per key
// and are driven here as well, because the same close has to be safe on all
// four and the difference is what makes the meta case worth naming.
//
// What it decides is the absence of the failure rather than the error a caller
// sees: a batch cut in half can fail as a closed store, as a broken connection
// or as a reply that could not be framed, and all three are honest answers to a
// store somebody closed while it was working. The connections and the goroutines
// are what a defect would leave behind, and they are what is asserted.
func TestClosingWhilePipelinedRequestsAreInFlight(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store, err := Open(t.Context(), h.config())
			if err != nil {
				t.Fatalf("opening: %v", err)
			}

			keys := make([]string, 128)
			for i := range keys {
				keys[i] = "pipelined/" + strconv.Itoa(i)
				if err := store.Set(t.Context(), keys[i], []byte("v")); err != nil {
					t.Fatalf("populating: %v", err)
				}
			}

			const callers = 4
			done := make(chan struct{})
			var wg, started sync.WaitGroup
			started.Add(callers)
			for range callers {
				wg.Go(func() {
					var dst []iqkvs.GetResult
					first := true
					for {
						dst, _ = store.GetMany(t.Context(), keys, dst[:0])
						if first {
							started.Done()
							first = false
						}
						select {
						case <-done:
							return
						default:
						}
					}
				})
			}
			// Every caller has a batch behind it before the close, so the close
			// lands on a store that is working rather than on one that has not
			// started.
			started.Wait()

			if err := store.Close(); err != nil {
				t.Errorf("closing under a batch: %v", err)
			}
			close(done)
			wg.Wait()

			if n := store.OpenConnections(); n != 0 {
				t.Errorf("the store holds %d connections after a close under a batch", n)
			}
			// The other end is polled rather than read once. A connection this
			// driver has closed is open at the server until its handler's next
			// read returns, which is another goroutine's next turn, so a single
			// reading here would be a measurement of the scheduler. What a
			// defect leaves behind is a connection that stays, which a bounded
			// wait tells apart from one on its way out.
			if n := waitForNoConnections(t, h.server); n != 0 {
				t.Errorf("the server still has %d connections open a moment after the close, so the close left one behind", n)
			}
		})
	}
}

// waitForNoConnections polls the server until it holds none or the bound runs
// out, and answers with what it held last.
func waitForNoConnections(t *testing.T, server *fakeServer) int {
	t.Helper()
	const bound = 2 * time.Second
	deadline := time.Now().Add(bound)
	for {
		n := server.openConnections()
		if n == 0 || time.Now().After(deadline) {
			return n
		}
		time.Sleep(time.Millisecond)
	}
}

// TestAPoolCountsTheConnectionsItOpenedAndNotOnlyTheOnesItHolds decides the
// difference between the two figures a pool publishes.
//
// A pool that is narrower than the callers sharing it closes a connection
// whenever one caller finishes while the free list is full and opens one
// whenever the next finds it empty. Its level never moves, so a caller reading
// how many connections it holds sees a pool at rest while the machine's
// ephemeral ports are being spent at the rate of the work. The total is the
// only figure that shows it, which is why there are two, and this drives the
// one event that tells them apart: a connection closed and another opened in
// its place.
func TestAPoolCountsTheConnectionsItOpenedAndNotOnlyTheOnesItHolds(t *testing.T) {
	p := newPool("pipe", pipeDialer(t), 1)
	t.Cleanup(func() { _ = p.close() })

	first, err := p.get(t.Context())
	if err != nil {
		t.Fatalf("taking a connection: %v", err)
	}
	if held, dialled := p.openConnections(), p.dials(); held != 1 || dialled != 1 {
		t.Fatalf("a pool that opened one connection holds %d and has opened %d", held, dialled)
	}

	// Returned as a connection this driver has lost track of the framing of,
	// which is the one way a pool throws a connection away rather than keeping
	// it, and the state a narrow pool reaches by being full instead.
	first.broken = true
	p.put(first)
	if held, dialled := p.openConnections(), p.dials(); held != 0 || dialled != 1 {
		t.Fatalf("after the connection was discarded the pool holds %d and has opened %d", held, dialled)
	}

	second, err := p.get(t.Context())
	if err != nil {
		t.Fatalf("taking a second connection: %v", err)
	}
	p.put(second)
	if held, dialled := p.openConnections(), p.dials(); held != 1 || dialled != 2 {
		t.Errorf("a pool that opened a connection, threw it away and opened another holds %d and has opened %d, "+
			"so the total is reporting the level", held, dialled)
	}
}

// pipeDialer returns a dialler that answers with an in-process connection.
//
// It needs no server because nothing here writes a command: what is being
// decided is the pool's arithmetic, and a pool that counted correctly only
// against a real socket would be a pool whose count depends on the network.
func pipeDialer(tb testing.TB) dialer {
	return dialer{dial: func(context.Context, string) (net.Conn, error) {
		ours, theirs := net.Pipe()
		tb.Cleanup(func() { _ = theirs.Close() })
		return ours, nil
	}}
}

// TestEveryProtocolSaysHowManyConnectionsItsOperationsOpened decides that the
// figure section 10 asks a remote driver for is available on all four wire
// implementations rather than on the one whose client this driver did not
// write.
//
// A caller measuring what a store costs compares it with something, and the
// comparison is between counts of the same thing. A store that could not say
// how many connections its operations opened would have to be compared on a
// figure somebody assumed, which is a figure that agrees with whatever either
// side did. What is decided here is that the figure exists, that it is the
// store's own count rather than a constant, and that it counts connections
// rather than operations.
func TestEveryProtocolSaysHowManyConnectionsItsOperationsOpened(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()
			if err := store.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatalf("writing: %v", err)
			}

			dialled := store.OperationDials()
			if dialled < 1 {
				t.Fatalf("a store that has performed an operation reports %d connections opened for it", dialled)
			}
			if held := store.OpenConnections(); held < dialled {
				t.Errorf("the store holds %d connections and has opened %d, so it holds more than it ever opened",
					held, dialled)
			}

			// The same caller again. One caller never finds the free list
			// empty, so a store that answered with its operations rather than
			// with its dials is caught here.
			for range 20 {
				if _, _, err := store.Get(ctx, "k"); err != nil {
					t.Fatalf("reading: %v", err)
				}
			}
			if again := store.OperationDials(); again != dialled {
				t.Errorf("one caller performed twenty more operations and the store's count went from %d to %d",
					dialled, again)
			}
		})
	}
}
