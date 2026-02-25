package memcachedbench

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/driver/memcached"
)

// suiteName is the registration these cells belong to.
const suiteName = "memcached"

// TestTheSuiteStatesTheCellsItRuns holds the registration to the cells this
// package would actually run.
//
// The registry cannot count a cell: the cells are built in this test package,
// which it cannot import, so the number in the registration is what the suite
// is projected from and this is the only thing that can hold it true. A
// registration that counted fewer cells than the family runs would admit a
// suite the campaign cannot afford, and one that counted more would reserve
// time nobody spends.
func TestTheSuiteStatesTheCellsItRuns(t *testing.T) {
	s := lookupSuite(t)
	names := leafNames()
	if s.Cells != len(names) {
		t.Errorf("the %s suite states %d cells and this package runs %d", s.Name, s.Cells, len(names))
	}
	for _, name := range names {
		if !s.Selects(name) {
			t.Errorf("the %s suite does not select %s", s.Name, name)
		}
	}
	if s.Selects("BenchmarkReadMostly/engine=readmostly/ratio=10:1") {
		t.Errorf("the %s suite selects a cell of another family", s.Name)
	}
}

// TestTheCellNamesAreUnique is what makes a row attributable: two cells with
// one name are two measurements nobody can tell apart, and these names have to
// stay unique once the arm is appended to them.
func TestTheCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, name := range leafNames() {
		if seen[name] {
			t.Errorf("two benchmarks are named %s", name)
		}
		seen[name] = true
	}
}

// TestTheShapesCoverEveryCellThatPreparesExpensively holds the registration's
// division of the cells to the division the families actually make.
//
// The two families prepare differently and the overhead family's own cells
// divide again: a cell of one goroutine prepares once and a parallel cell has
// its preparation repeated by the iteration ramp, so the projection charges the
// two differently and the registration has to say how many of each it has. A
// shape naming the wrong number is a projection of a suite nobody runs.
func TestTheShapesCoverEveryCellThatPreparesExpensively(t *testing.T) {
	s := lookupSuite(t)

	serial, parallel := 0, 0
	for _, p := range benchCells() {
		if p.Parallel == 1 {
			serial++
			continue
		}
		parallel++
	}
	// Both arms of every cell, because each arm prepares for itself.
	serial *= 2
	parallel *= 2

	shaped := map[int]int{}
	for _, sh := range s.Shapes {
		shaped[max(sh.Setups, 1)] += sh.Cells
	}
	if shaped[1] != serial {
		t.Errorf("the %s suite shapes %d cells as preparing once and the overhead family has %d", s.Name, shaped[1], serial)
	}
	if shaped[harness.RampRuns] != parallel {
		t.Errorf("the %s suite shapes %d cells as having their preparation repeated by the ramp and the overhead family has %d",
			s.Name, shaped[harness.RampRuns], parallel)
	}
	// The tail cells are left unshaped on purpose: they prepare once over a
	// population a hundredth of the shape's, so the ordinary allowance is what
	// they cost, and a shape stating otherwise would charge the campaign for a
	// preparation these cells do not make.
	if want := len(leafNames()) - serial - parallel; shaped[1]+shaped[harness.RampRuns]+want != s.Cells {
		t.Errorf("the %s suite states %d cells, shapes %d and leaves %d unshaped, which do not add up",
			s.Name, s.Cells, shaped[1]+shaped[harness.RampRuns], want)
	}
}

// TestTheProtocolsSweptAreTheOnesTheDriverHas decides that the comparison
// covers every variant criterion 35 ships.
//
// The decision is which value of Config.Protocol a caller who names none should
// get, and a sweep that missed one would answer it from a subset without saying
// so. The driver publishes its own enumeration, which is what this reads: a
// fifth variant added there appears here as a failure rather than as a column
// nobody measured.
func TestTheProtocolsSweptAreTheOnesTheDriverHas(t *testing.T) {
	swept := benchProtocols()
	for _, protocol := range memcached.Protocols() {
		if !slices.Contains(swept, protocol) {
			t.Errorf("the driver has the %s protocol and B-MC-01 does not sweep it; the decision would be taken from the variants that happened to be measured", protocol)
		}
	}
	for _, protocol := range swept {
		if !slices.Contains(memcached.Protocols(), protocol) {
			t.Errorf("B-MC-01 sweeps %q, which is not a value of Config.Protocol", protocol)
		}
	}
}

// TestEveryProtocolIsSweptByTheSameCells decides that the four columns of the
// overhead family are one sweep run four times.
//
// It is the half of criterion 35's axis a machine with no container can decide, and
// it is about the names alone: that every cell names a protocol this driver
// has, that each of the four is named by as many cells as the others, and that
// between them the cells name all four. A family that named one protocol in
// every row, or swept one of them at fewer depths than the rest, would be a
// table whose columns are not comparable, and nothing in the table would say
// so. Which protocol a row's fixture actually opened is the other half and
// needs a server, which is
// [TestEveryArmOpensTheProtocolItsRowIsNamedFor].
func TestEveryProtocolIsSweptByTheSameCells(t *testing.T) {
	counted := map[memcached.Protocol]int{}
	for _, p := range benchCells() {
		protocol := protocolOf(p)
		if protocol == memcached.ProtocolDefault {
			t.Errorf("the cell %s names no protocol this driver has", p.Name())
			continue
		}
		counted[protocol]++
	}
	first := benchProtocols()[0]
	for _, protocol := range benchProtocols() {
		switch {
		case counted[protocol] == 0:
			t.Errorf("no cell of the overhead family names the %s protocol, so criterion 35 would be decided from the variants that happened to be swept", protocol)
		case counted[protocol] != counted[first]:
			t.Errorf("the overhead family runs %d cells on the %s protocol and %d on the %s protocol, so the two columns are not the same sweep",
				counted[protocol], protocol, counted[first], first)
		}
	}
}

// TestEveryArmOpensTheProtocolItsRowIsNamedFor decides that a row named for one
// of the four wire implementations was produced by that implementation.
//
// The name is the only place a row carries its protocol, so an arm that opened
// another one would publish one variant's numbers under another's name, which
// is the one error in this comparison that no reader of the published table can
// detect. Deciding it means opening what the cells open and looking at what
// came back, which a name cannot tell anybody: the store says which protocol it
// is speaking, and the escape hatch hands back the client it issues its
// commands through, whose type is the protocol's own. Both are read, because
// the first is what the store was asked for and the second is what was built,
// and four arms sharing one implementation are caught by the second even where
// each of them answers the first correctly.
//
// Both families are decided here. They build their arms in different places and
// the tail family builds four of them in a loop, which is the shape a single
// captured protocol hides in.
func TestEveryArmOpensTheProtocolItsRowIsNamedFor(t *testing.T) {
	addr := benchAddress(t)
	ctx := context.Background()

	arms := newArmCache(addr)
	t.Cleanup(func() {
		if err := arms.close(); err != nil {
			t.Errorf("releasing the family's clients: %v", err)
		}
	})
	overhead := map[memcached.Protocol]string{}
	for _, protocol := range benchProtocols() {
		cell, ok := firstCellOn(protocol)
		if !ok {
			t.Errorf("no cell of the overhead family is named for the %s protocol", protocol)
			continue
		}
		client, err := benchFixture(arms, protocolOf(cell), 1).Adapter(ctx)
		if err != nil {
			t.Fatalf("opening the adapter arm of %s: %v", cell.Name(), err)
		}
		// The type is read before the sweep moves on, because the cache
		// releases a protocol's stores when the next protocol is asked for.
		overhead[protocol] = openedProtocol(t, "the adapter arm of "+cell.Name(), client, protocol)
	}
	distinctImplementations(t, "overhead", overhead)

	tail := map[memcached.Protocol]string{}
	for _, arm := range tailArms() {
		client, err := arm.open(ctx, addr, 1, newTailSet())
		if err != nil {
			t.Fatalf("opening the %s tail arm: %v", arm.driver, err)
		}
		protocol, ok := protocolNamed(arm.driver)
		switch {
		case ok:
			tail[protocol] = openedProtocol(t, "the "+arm.driver+" tail arm", client, protocol)
		default:
			// The one arm that is not a store on this driver. It is the
			// maintained client, and a tail family whose raw row was another
			// store would be comparing the driver with itself.
			if _, isRaw := client.(*rawArm); !isRaw {
				t.Errorf("the %s tail arm opened %T rather than the maintained client", arm.driver, client)
			}
		}
		closeArm(t, client)
	}
	distinctImplementations(t, "tail", tail)
}

// The width and the depth the pool check below runs at.
const (
	// checkOps is how many operations each goroutine of that check performs.
	//
	// It is enough that an arm whose pool is narrower than the cell dials many
	// times over while it runs, because that is the state the check is written
	// to refuse: a narrow pool closes a connection whenever a goroutine
	// finishes while the free list is full, so its dialling is a share of the
	// operations rather than a fixed cost.
	checkOps = 50
)

// checkWidth is how many goroutines the pool check runs.
//
// It is the narrowest width the sweep runs above one goroutine. What is being
// decided is what an arm does when several goroutines share its pool, which one
// goroutine cannot show, and the widest cell of the sweep would open a pool this
// check has no reason to open.
func checkWidth() int {
	for _, n := range harness.RemoteParallelism() {
		if n > 1 {
			return n
		}
	}
	return 1
}

// armPool is what an arm can say about the connections it holds.
//
// It is not what the arm reports to the shape, and the two are different
// questions. What the shape is told has to be the same figure on both arms of a
// cell or it is told nothing, which is the state three of the four protocols
// are in; what this asks is whether a pool was opened, which is a count and
// needs no second arm to be meaningful.
type armPool interface {
	held() int
}

// TestEveryArmOpensItsPoolBeforeTheCellIsTimed decides the property that keeps
// this suite from establishing connections instead of measuring a store, and
// from walking the machine out of ephemeral ports while it does it.
//
// A client of either arm dials when a caller finds its free list empty and
// closes what a caller returns once that list is full, so an arm whose pool is
// narrower than the goroutines sharing it dials and closes throughout the cell:
// the sockets are a share of the operations rather than a fixed cost, every one
// of them is established inside the timed region because this driver's handles
// open nothing, and each one the arm closes holds an ephemeral port for as long
// as the kernel keeps a closed one. The three consequences are one defect, so
// this decides one property: the arm holds a connection for every goroutine of
// its cell before the cell runs, and holds the same ones afterwards.
//
// It reads the counts the clients keep rather than the server's, because a
// server this suite shares with anything else counts that too, and what is
// being decided is what this arm did.
func TestEveryArmOpensItsPoolBeforeTheCellIsTimed(t *testing.T) {
	addr := benchAddress(t)
	ctx := context.Background()
	width := checkWidth()
	for _, arm := range tailArms() {
		t.Run(arm.driver, func(t *testing.T) {
			client, err := arm.open(ctx, addr, width, nil)
			if err != nil {
				t.Fatalf("opening the %s arm for %d goroutines: %v", arm.driver, width, err)
			}
			defer closeArm(t, client)
			pool, ok := client.(armPool)
			if !ok {
				t.Fatalf("the %s arm cannot say how many connections it holds, so nothing here can decide that it opened them", arm.driver)
			}
			opened := pool.held()
			if opened != width {
				t.Errorf("the %s arm opened %d connections for a cell that runs %d goroutines, and a cell of this shape runs on one each: "+
					"fewer would be dialled inside the timed region and more are connections nobody asked for",
					arm.driver, opened, width)
			}
			exercise(ctx, t, client, width)
			if after := pool.held(); after != opened {
				t.Errorf("the %s arm held %d connections before its operations and %d after, so it was opening or closing them while a cell would have been timing it",
					arm.driver, opened, after)
			}
		})
	}
}

// TestAnArmWithNoServerIsRefusedInThePreparation decides that opening the pool
// still refuses an arm whose backend is not there.
//
// It used to be a ping, and the ping went when the pool arrived: a client that
// dials when it is first asked for work would answer the ping from a connection
// the barrier then has to account for, and the warm-up reaches the server over
// the path the cell uses anyway. The property the ping was there for is the one
// that matters, which is that a server that is not there fails an arm inside its
// preparation rather than in the middle of a measured operation, so it is held
// here rather than left to the comment that claims it.
//
// It needs no container, because what it wants is an address nothing answers.
func TestAnArmWithNoServerIsRefusedInThePreparation(t *testing.T) {
	addr := closedAddress(t)
	ctx := context.Background()
	for _, arm := range tailArms() {
		t.Run(arm.driver, func(t *testing.T) {
			client, err := arm.open(ctx, addr, 1, nil)
			if err == nil {
				closeArm(t, client)
				t.Fatalf("the %s arm opened against %s, where nothing is listening, so a cell would have failed inside its timed region",
					arm.driver, addr)
			}
		})
	}
}

// closedAddress returns an address on this machine that nothing answers, by
// taking a port the operating system hands out and giving it straight back.
func closedAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("taking a port to close again: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("closing the port taken: %v", err)
	}
	return addr
}

// exercise runs one goroutine per connection of the pool, through the arm's own
// handles, which is the shape of what a cell does to it.
func exercise(ctx context.Context, t *testing.T, client harness.RemoteClient, width int) {
	t.Helper()
	conns := make([]harness.RemoteConn, width)
	for i := range conns {
		conns[i] = client.Conn()
	}
	var wg sync.WaitGroup
	for i, conn := range conns {
		wg.Go(func() {
			for k := range checkOps {
				if _, _, err := conn.Get(ctx, harness.MakeKey(i*checkOps+k, harness.RemoteKeyLen)); err != nil {
					t.Errorf("reading through an arm: %v", err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// firstCellOn returns a cell of the overhead family named for one protocol.
//
// The first is as good as any: every cell of a column is opened by the same
// fixture, so what an arm of one of them opens is what an arm of all of them
// opens, and opening the whole sweep would be opening a store for every depth
// to decide one thing about the column.
func firstCellOn(protocol memcached.Protocol) (harness.RemoteParams, bool) {
	for _, p := range benchCells() {
		if p.Driver == benchDriver+"-"+string(protocol) {
			return p, true
		}
	}
	return harness.RemoteParams{}, false
}

// protocolNamed reads a protocol out of a row's driver name, and says so when
// the name carries none.
func protocolNamed(driver string) (memcached.Protocol, bool) {
	for _, protocol := range benchProtocols() {
		if driver == benchDriver+"-"+string(protocol) {
			return protocol, true
		}
	}
	return memcached.ProtocolDefault, false
}

// openedProtocol decides that one opened arm is the protocol it was named for,
// and returns the implementation it opened so that the caller can decide that
// no two of them are the same one.
func openedProtocol(t *testing.T, where string, client harness.RemoteClient, want memcached.Protocol) string {
	t.Helper()
	arm, ok := client.(*adapterArm)
	if !ok {
		t.Errorf("%s opened %T, which is not a store on this driver", where, client)
		return ""
	}
	if got := arm.store.Protocol(); got != want {
		t.Errorf("%s is named for the %s protocol and opened a store speaking %s", where, want, got)
	}
	// The type alone, because the value is a client holding an address and
	// whatever a caller configured it with, and a test log is read by more
	// people than a production log.
	return fmt.Sprintf("%T", arm.store.Client())
}

// distinctImplementations decides that no two columns of a family were produced
// by one wire implementation.
func distinctImplementations(t *testing.T, family string, opened map[memcached.Protocol]string) {
	t.Helper()
	by := map[string]memcached.Protocol{}
	for _, protocol := range benchProtocols() {
		implementation, ok := opened[protocol]
		if !ok || implementation == "" {
			continue
		}
		if other, taken := by[implementation]; taken {
			t.Errorf("the %s and %s rows of the %s family were both produced by %s, so two of the four columns are one measurement under two names",
				other, protocol, family, implementation)
			continue
		}
		by[implementation] = protocol
	}
}

// closeArm releases an arm one of these tests opened.
func closeArm(t *testing.T, client harness.RemoteClient) {
	t.Helper()
	if err := client.Close(); err != nil {
		t.Errorf("closing an arm: %v", err)
	}
}

// TestTheSuiteIsOutOfTheCampaignBecauseItNeedsAServer decides the reason this
// suite does not spend the campaign's ceiling.
//
// It is not on demand: its cells inform criterion 35 and it implements
// the identifier the memcached protocol choice cites, so a campaign with the stack up runs it. What
// keeps it out of a campaign without one is that it names a backend, and the
// registry is where that is said.
func TestTheSuiteIsOutOfTheCampaignBecauseItNeedsAServer(t *testing.T) {
	s := lookupSuite(t)
	if s.Backend == "" {
		t.Error("the suite names no backend, so a campaign on a machine with no container would reserve time for cells that all skip")
	}
	if s.OnDemand {
		t.Error("the suite is on demand, which would leave criterion 35 resting on a measurement nobody takes unless they ask")
	}
	if !slices.Contains(s.Provides, "B-MC-01") {
		t.Error("the suite does not implement B-MC-01, and the memcached protocol choice cites it")
	}
	for _, s := range suites.CampaignSuites() {
		if s.Name == suiteName {
			t.Error("the suite is in the campaign a machine with no container runs, where every one of its cells skips")
		}
	}
}

// leafNames returns the name of every benchmark this package runs, as go test
// prints it.
func leafNames() []string {
	cells := benchCells()
	out := make([]string, 0, 2*len(cells)+len(tailOps())*len(tailArms()))
	for _, p := range cells {
		for _, arm := range []string{harness.RemoteRawArm, harness.RemoteAdapterArm} {
			out = append(out, "BenchmarkMemcachedOverhead/"+p.Name()+"/arm="+arm)
		}
	}
	for _, op := range tailOps() {
		for _, arm := range tailArms() {
			p := harness.RemoteParams{
				Driver:   arm.driver,
				Topology: harness.RemoteStandalone,
				Op:       op,
				Keys:     tailKeys(op),
				ValueLen: tailValueLen,
				Parallel: 1,
			}
			out = append(out, "BenchmarkMemcachedTail/"+p.Name())
		}
	}
	return out
}

// lookupSuite returns the registration, failing when it has gone.
func lookupSuite(t *testing.T) suites.Suite {
	t.Helper()
	s, ok := suites.Lookup(suiteName)
	if !ok {
		t.Fatalf("no suite named %s is registered, so these cells are cells no campaign runs", suiteName)
	}
	return s
}

// TestEveryArmReportsTheConnectionsItsCellRanOn decides the figure of section
// 10 that three of the four columns of this suite used to leave unreported.
//
// An overhead cell holds its two arms to the connections they used, and an arm
// that reported none was refused by the shape and failed its row, which is what
// the three wire implementations this driver writes did: nothing in this
// package counts their dials, and what their stores published was a level over
// a pool and a diagnostics connection together, which is not the figure the
// maintained client's dialler counts. The driver now publishes what it opened
// for the operations its callers issue, which is a total taken at the dial like
// the other arm's, so every column reports one and every column reports the
// same kind of thing.
//
// What the report is compared with is the width the arm was opened for, which
// is what the other arm of the cell reports at the same width: the whole
// content of this figure is that the two arms are counting the same thing, so
// an arm reporting a number of its own shape would pass a cell whatever either
// client did.
func TestEveryArmReportsTheConnectionsItsCellRanOn(t *testing.T) {
	addr := benchAddress(t)
	ctx := context.Background()
	width := checkWidth()
	for _, arm := range tailArms() {
		t.Run(arm.driver, func(t *testing.T) {
			client, err := arm.open(ctx, addr, width, nil)
			if err != nil {
				t.Fatalf("opening the %s arm for %d goroutines: %v", arm.driver, width, err)
			}
			defer closeArm(t, client)

			reported := client.Transport().Connections
			if reported != uint64(width) {
				t.Errorf("the %s arm was opened for a cell of %d goroutines and reports %d connections to the shape, "+
					"and a cell of this shape runs on one each, so the two arms of a cell would be held to counts of different things",
					arm.driver, width, reported)
			}
			// What the shape does with a figure left at zero, driven from the
			// arm's own report rather than from a constant, so that an arm that
			// stopped counting is caught here rather than in a campaign.
			counted := harness.RemoteCounts{Requests: 1, RoundTrips: 1, WireBytes: 1, Connections: reported}
			if missing := counted.Uncounted(); len(missing) > 0 {
				t.Errorf("the shape reads the %s arm as having counted no %v at the client seam, so its cells fail",
					arm.driver, missing)
			}
		})
	}
}

// TestTheFamilyOpensOnePoolPerColumnRatherThanOnePerCell decides the property
// that keeps this suite inside the machine's ephemeral ports.
//
// An arm keeps a connection for every goroutine of its cell, the framework
// calls a parallel cell's body again for every step of its iteration ramp and
// again for every repeat, and the overhead family has a cell for every
// operation, value size and width on each of four columns. A family that opened
// a pool for each of those calls asks the machine for its widest cell's width
// of sockets over and over, and the kernel holds every closed one for its
// recycling delay, which is the state the first campaign run of this suite
// ended in. So the cells of one column at one width are measured on one pool,
// and this decides it by asking the fixture for the cells the sweep actually
// has and comparing what comes back.
//
// It also decides the other half, which is that the family does not hold every
// column's pool at once: a server accepts a bounded number of connections, and
// the stores of a protocol are released when the sweep reaches the next one.
func TestTheFamilyOpensOnePoolPerColumnRatherThanOnePerCell(t *testing.T) {
	addr := benchAddress(t)
	ctx := context.Background()
	arms := newArmCache(addr)
	t.Cleanup(func() {
		if err := arms.close(); err != nil {
			t.Errorf("releasing the family's clients: %v", err)
		}
	})

	protocols := benchProtocols()
	first := protocols[0]
	var raw, store harness.RemoteClient
	cells := 0
	for _, p := range benchCells() {
		if protocolOf(p) != first || p.Parallel != 1 {
			continue
		}
		cells++
		fixture := benchFixture(arms, first, p.Parallel)
		gotRaw, err := fixture.Raw(ctx)
		if err != nil {
			t.Fatalf("opening the raw arm of %s: %v", p.Name(), err)
		}
		gotStore, err := fixture.Adapter(ctx)
		if err != nil {
			t.Fatalf("opening the adapter arm of %s: %v", p.Name(), err)
		}
		if raw == nil {
			raw, store = gotRaw, gotStore
			continue
		}
		if gotRaw != raw {
			t.Fatalf("%s was handed a second maintained client, so the family opens one per cell", p.Name())
		}
		if gotStore != store {
			t.Fatalf("%s was handed a second store on the %s protocol, so the family opens one per cell", p.Name(), first)
		}
		// What the shape does at the end of every call it makes, which must
		// leave the pool the next cell is about to be measured on open.
		if err := gotRaw.Close(); err != nil {
			t.Fatalf("the shape closing the raw arm of %s: %v", p.Name(), err)
		}
		if err := gotStore.Close(); err != nil {
			t.Fatalf("the shape closing the adapter arm of %s: %v", p.Name(), err)
		}
	}
	if cells < 2 {
		t.Fatalf("the sweep has %d cell(s) on one column at one width, which is too few to decide that two of them share a pool", cells)
	}
	if _, _, err := store.(*adapterArm).store.Get(ctx, armWarmKey); err != nil {
		t.Errorf("the store the family keeps could not be read after the cells closed their arms: %v", err)
	}

	if _, err := arms.store(ctx, protocols[1], 1); err != nil {
		t.Fatalf("opening the store of the next column: %v", err)
	}
	if _, _, err := store.(*adapterArm).store.Get(ctx, armWarmKey); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("the store of the column the sweep has left answered with %v rather than saying it is closed, "+
			"so the family holds every column's pool at once", err)
	}
}

// TestTheSeamThisFixtureDeclaresIsRefusedOnTheConnectionCount drives the
// assertion of section 8 from the failing side, which is the half the
// closing audit found missing for this driver.
//
// The Redis and etcd packages each show their cell refusing a pair by opening
// one arm with a configuration the other does not have. This one cannot: the
// two figures such a change would move are the bytes and the round trips, and
// this fixture declares both unobserved, so a pair whose arms sent different
// traffic is accepted. What a memcached pair can be refused on is the
// connection count, and until now nothing drove even that.
//
// Both halves are decided, because the second is the narrowing and a narrowing
// nobody can check is a sentence. The count that does refuse is shown
// refusing, with the message naming it; the two that do not are shown not
// refusing, so that a fixture which later observed one of them fails this test
// rather than passing quietly, and whoever widens the seam finds the line that
// says so. The head of [benchFixture] says what widening either would take.
func TestTheSeamThisFixtureDeclaresIsRefusedOnTheConnectionCount(t *testing.T) {
	for _, protocol := range benchProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			seam := benchFixture(nil, protocol, 1).Seam
			if seam.WireBytesObserved || seam.RoundTripsObserved {
				t.Fatalf("the %s fixture declares its bytes observed as %t and its round trips as %t, and this test "+
					"is written against the pair that declares neither; the clause it narrows has moved",
					protocol, seam.WireBytesObserved, seam.RoundTripsObserved)
			}
			agreed := pairWithTheSameConversation(seam)
			if err := agreed.SameConversation(); err != nil {
				t.Fatalf("two arms that held one conversation were refused: %v", err)
			}

			// The one of section 10's four counts this fixture is held to.
			differing := agreed
			differing.Adapter.Counts.Connections++
			err := differing.SameConversation()
			if err == nil {
				t.Fatal("a pair whose arms ran on different numbers of connections was published as a comparison")
			}
			if !strings.Contains(err.Error(), "connections") {
				t.Errorf("the pair was refused as %q, which does not name the figure that diverged", err)
			}

			// The two it is not held to, each named in the failure so that a
			// reader of it knows which half of the clause moved.
			for _, c := range []struct {
				figure string
				edit   func(o *harness.RemoteOverhead)
			}{
				{"round trips", func(o *harness.RemoteOverhead) { o.Adapter.Counts.RoundTrips *= 2 }},
				{"bytes on the wire", func(o *harness.RemoteOverhead) { o.Adapter.Counts.WireBytes *= 2 }},
			} {
				sent := agreed
				c.edit(&sent)
				if err := sent.SameConversation(); err != nil {
					t.Errorf("a pair whose arms disagreed about %s was refused as %q; this fixture declares that figure "+
						"charged rather than observed, so widen the declaration and this test with it", c.figure, err)
				}
			}
		})
	}
}

// pairWithTheSameConversation is two arms of one cell that agree about
// everything the shape compares.
//
// The figures are a cell's rather than a round number so that the comparison
// the shape makes by rate is exercised rather than short-circuited: the two
// arms run different iteration counts, as the framework gives them, and every
// count is in proportion.
func pairWithTheSameConversation(seam harness.RemoteSeam) harness.RemoteOverhead {
	arm := func(ops int64) harness.RemoteArmResult {
		return harness.RemoteArmResult{
			Ops:   ops,
			Found: ops,
			Bytes: ops * 64,
			Counts: harness.RemoteCounts{
				Requests:    uint64(ops),
				RoundTrips:  uint64(ops),
				WireBytes:   uint64(ops) * 96,
				Connections: 1,
			},
		}
	}
	return harness.RemoteOverhead{
		Params:  harness.RemoteParams{Driver: benchDriver, Topology: harness.RemoteStandalone},
		Raw:     arm(1200),
		Adapter: arm(900),
		Seam:    seam,
	}
}

// TestACellRefusesArmsConfiguredDifferently is the same assertion driven
// through the whole shape rather than through the comparison alone, which is
// what the Redis and etcd packages each carry and this one did not.
//
// The configuration changed is the one this fixture can be refused on: the raw
// arm is opened with a pool wider than the cell, so the two arms run the same
// operations and hold their conversations over different numbers of
// connections. A cell that published the pair anyway would report an overhead
// that is partly the cost of a pool only one arm had.
//
// It needs the server, because this driver has no in-process backend the way
// the Redis package's cells do, so the test above is the one that runs in an
// ordinary verify and this is the one that runs beside a campaign.
func TestACellRefusesArmsConfiguredDifferently(t *testing.T) {
	addr := benchAddress(t)
	arms := newArmCache(addr)
	t.Cleanup(func() {
		if err := arms.close(); err != nil {
			t.Errorf("releasing the family's clients: %v", err)
		}
	})

	protocol := benchProtocols()[0]
	p := serialCellOf(t, protocol)
	fixture := benchFixture(arms, protocol, p.Parallel)
	fixture.Raw = func(ctx context.Context) (harness.RemoteClient, error) {
		return arms.rawClient(ctx, p.Parallel+1)
	}
	var ov harness.RemoteOverhead
	testing.Benchmark(func(b *testing.B) { ov = harness.RunRemoteCell(b, p, fixture) })
	if ov.Refused == nil {
		t.Fatal("a cell whose arms ran on different numbers of connections was published as a comparison")
	}
	if !strings.Contains(ov.Refused.Error(), "connections") {
		t.Errorf("the cell was refused as %q, which does not name the figure that diverged", ov.Refused)
	}
	if ov.Complete() {
		t.Error("a refused cell reported itself complete")
	}
}

// serialCellOf returns the cheapest cell of one column, which is the one this
// package drives a refusal through.
func serialCellOf(t *testing.T, protocol memcached.Protocol) harness.RemoteParams {
	t.Helper()
	for _, p := range benchCells() {
		if protocolOf(p) == protocol && p.Parallel == 1 && p.Op == harness.RemoteHit {
			return p
		}
	}
	t.Fatalf("the sweep has no single-goroutine read cell on the %s column", protocol)
	return harness.RemoteParams{}
}
