package etcd

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
)

// The two benchmark workloads for criteria 41 and 42, etcd lease allocation and
// etcd batched reads, and what had to be traded to fit them in a campaign.
//
// They are in this package rather than in the development module's cells
// package, which is where every other suite of this repository lives, and the
// reason is the dependency rule: a cell measuring this driver has to import it,
// the development module would then require a driver module, and the driver
// module is where the client library is. The runner takes a package path and
// passes it to go test, so a suite of this repository can name this directory
// and dev/bench/suites/register_etcd.go does.
//
// What they measure is what the benchmark criteria asks of them. etcd lease allocation is the lease
// strategies of criterion 41, per strategy: how many leases a keyspace costs, the
// traffic those leases make, the tail of the write that attaches one, and how
// far past the expiry asked for a key is given. etcd batched reads is the two batch-read
// forms of criterion 42 by batch size, at hit and at miss.
//
// Five trades, stated here because a projection cannot state them.
//
// The first is the keyspace. The design sizes etcd lease allocation at ten thousand
// and a hundred thousand keys carrying an expiry; a cell of this repository has
// three seconds including its setup, and populating a hundred thousand expiring
// keys across a socket is minutes. The registered sweep therefore populates the
// keyspace below, which is what a cell can prepare, and the two sizes the
// design names are a sweep run by hand with IQKVS_BENCH_FULL set, which
// adds them as cells of the same benchmark. A campaign never selects them,
// because the registered match names the small keyspace, and the setup guard
// that holds a campaign's cells is applied to the size a campaign can select
// rather than to a size only a hand run reaches: the guard is the cell budget
// written out, a cell no campaign runs is not spending a campaign's time, and a
// guard that refused every one of those cells after preparing them was a route
// the file comment described and nobody could take. What each preparation cost
// is reported under the setup metric either way, so the price of the larger
// sizes is in the row.
//
// The second is the keepalive traffic. This driver never renews a lease: a
// lease is granted for the life an expiry needs and is then left to run out,
// because renewing one is how a key outlives the expiry its caller asked for.
// So the keepalive traffic the design names is zero here by
// construction, for every strategy. What does scale with the strategy, and what
// the cells count instead, is the lease traffic each write makes: the grant a
// strategy takes for itself, and the read of a pooled candidate's remaining
// life that a strategy which attaches to somebody else's lease pays for before
// it may attach. Both are counted, because a column that carried only the grant
// reported the pooled strategies as making no lease traffic at all while each of
// their writes was making a request about a lease.
//
// The third is the backend. A cell runs against the deployment the integration
// stack publishes when the stack is meant to be up, which is the three-member
// service when the run names one and a pinned single server otherwise, and
// against the in-process member this package's test harness starts when it is
// not. Which of them answered is in every cell's name together with the version
// that server reported, because two runs against different servers are not
// comparable and a name is where that has to be visible. The label is read from
// what the cell dialled rather than written down: the constant that used to
// stand here could not become false, and the campaign it was written for ran
// entirely against the in-process member while the sentence beside it said the
// stack would be used when it was up.
//
// The fourth is what the memory columns hold, which depends on the third. When
// the server is the in-process member, its raft, its write-ahead log and its
// lease checker are goroutines of the process -benchmem is measuring, so the
// bytes and the allocations a row reports are the adapter's, the client
// library's and the server's together. Against a server outside this process
// they are the adapter's and the client's. The two are not comparable and
// nothing about section 3's allocation budget may be read off a row whose
// name says the server was embedded.
//
// The fifth is the expiry the cells write, and it is the trade that decides
// whether the strategy axis is an axis. A workload of one expiry length takes a
// lease per write under exact reuse and under the dedicated strategy alike, for
// the reason the driver's documentation derives, so cells that wrote one expiry
// published the dedicated row twice and no run of them could tell the two
// apart. These cells write two lengths a step apart instead, alternating by
// key, which is the case the reuse strategy exists for; the arms all write the
// same sequence, so what separates their rows is the strategy rather than the
// workload. What it costs is that no row here is a row for a keyspace of one
// expiry, and a deployment whose expiries are all one length should read the
// dedicated row and the sentence in the strategy's own documentation instead.

// benchSetupBudget is the longest a cell's preparation may take.
//
// It is the development module's harness.SetupsBudget(1), which is what the
// runner holds a cell to, written out because this package is in another module
// and cannot import it. The number is stated in both places and named in both,
// so a reader who changes one finds the other.
const benchSetupBudget = 2400 * time.Millisecond

// benchSetupUnit is the metric the runner reads a cell's preparation from,
// which is the development module's harness.SetupUnit. A cell of this module
// reports it itself, because the guard that reports it for every other suite is
// in a package this module cannot import, and a cell that reported nothing has
// its setup compared with the registration's charge by nobody.
const benchSetupUnit = "setup-ms"

// benchSetupMillis renders a preparation in the unit above.
func benchSetupMillis(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1e6 }

// benchFullVar turns on the key counts the design names and a campaign
// cannot afford.
const benchFullVar = "IQKVS_BENCH_FULL"

// benchTTL is the longer of the two expiries every cell of etcd lease allocation writes with.
//
// It is longer than a cell can run, so that nothing expires while it is being
// measured, and shorter than the hybrid strategy's threshold, so that the
// hybrid takes its pooled branch rather than behaving as the dedicated one and
// reporting the dedicated one's numbers under another name.
const benchTTL = 30 * time.Second

// benchTTLStep is how much shorter the other of the two expiries is.
//
// Two seconds, which is the step [LeaseReuseExact] reuses across and is not a
// number this file chose: the cluster reports a lease's remaining life
// truncated to a whole second, so a lease is reusable only while it reports one
// second more than the write reading it needs, and a lease granted one second
// above that requirement has already reported the second away. The driver's own
// documentation derives it and lease_test.go decides it against a server.
const benchTTLStep = 2 * time.Second

// benchWriteTTL is the expiry a cell writes a key with, which alternates
// between the two lengths by key.
//
// One expiry would make the strategy axis a name rather than a measurement. A
// lease granted for exactly what one request needed has less than that left
// when the next request of the same length reads it, so a workload of one
// expiry takes a lease per write under exact reuse just as it does under the
// dedicated strategy, and the row published under the reuse name was the
// dedicated row: a scratch copy with that strategy cut out of the choice
// function produced the published figures unchanged, because the only column
// separating the two rows was the lease read, and the read is made by the seam
// whatever the choice function then does with it. Two lengths a step apart
// make the reuse happen, so the grants and the leases the cells count are the
// strategy's own and a run with the strategy removed fails
// benchLeaseFiguresAreTheStrategys rather than publishing a row.
//
// By key rather than by iteration, so that a key's expiry does not depend on
// how many times the timed loop has been round: the overrun is read back from
// two named keys after the loop, and a key whose length changed with the
// iteration count would be read against the wrong one.
func benchWriteTTL(key int) time.Duration {
	if key%2 == 1 {
		return benchTTL - benchTTLStep
	}
	return benchTTL
}

// benchBucket is the bucket width the pooled strategies are measured at.
//
// It is wider than one request's own requirement, because at the default width
// a bucket holds exactly what a request needs and the pooled strategies are
// exact reuse under another name, which is a comparison of one thing with
// itself.
const benchBucket = time.Minute

// benchCampaignKeys is the population a lease benchmark cell prepares,
// and the size the setup guard holds, for the reason the first trade gives.
const benchCampaignKeys = 500

// benchKeyCounts is the population each cell of etcd lease allocation prepares.
//
// A smoke pass prepares a hundredth of it and the cell's name carries the
// smaller number, which is the convention the cells of this repository follow:
// a match that names the registered keyspace then selects nothing under -short,
// so a smoke pass cannot be mistaken for a measurement.
func benchKeyCounts() []int {
	if testing.Short() {
		return []int{scaleBenchKeys(benchCampaignKeys)}
	}
	if os.Getenv(benchFullVar) != "" {
		return []int{benchCampaignKeys, 10_000, 100_000}
	}
	return []int{benchCampaignKeys}
}

// scaleBenchKeys shrinks a population for a smoke pass.
func scaleBenchKeys(n int) int { return max(n/100, 1) }

// benchBatchSizes is the batch sizes each cell of etcd batched reads reads at.
//
// The largest is over [DefaultMaxTxnOps] and the others are under it, which is
// the whole reason it is in the list. Under the limit a batch is one
// transaction whatever the form, so the branch that pins the later chunks to
// the revision the first returned never runs and the two forms of criterion 42 are
// being compared where they are closest; over it the transaction form takes
// several transactions and makes them one answer, which is the difference the
// criterion is about. The driver's own correctness test lowers the limit
// to reach that case; this sweep reaches it by asking for more keys than the
// shipped limit carries, so that the cell measures the configuration a
// deployment runs.
//
// It is not behind an environment variable, because the registered match is
// open at the size position and a variable left set in a shell would then
// change what a campaign measured. The number of sizes here is stated again in
// dev/bench/suites/register_etcd.go, which is where the projection counts them,
// and a reader who changes one has to change the other.
func benchBatchSizes() []int { return []int{1, 10, 100, 1000} }

// benchKeyLabel renders a key count the way the cells of this repository name
// one, so that a match can select a size.
func benchKeyLabel(n int) string {
	switch n {
	case 5:
		return "5e0"
	case 500:
		return "5e2"
	case 10_000:
		return "1e4"
	case 100_000:
		return "1e5"
	default:
		return strconv.Itoa(n)
	}
}

// The transport names of the requests these cells count, spelt out here rather
// than shared with the mapping test's local constants of the same values,
// because a benchmark that imported a test's local name would break the test by
// moving it.
//
// The first two are the lease traffic of criterion 41, which is a grant on the
// strategies that take a lease of their own and a read of a candidate's
// remaining life on the strategies that attach to one they did not just grant.
// The last two are criterion 42's two forms seen from the transport: a transaction per
// chunk against a range request per key.
const (
	leaseGrantMethod      = "/etcdserverpb.Lease/LeaseGrant"
	leaseTimeToLiveMethod = "/etcdserverpb.Lease/LeaseTimeToLive"
	batchTxnMethod        = "/etcdserverpb.KV/Txn"
	batchRangeMethod      = "/etcdserverpb.KV/Range"
)

// benchServer is the deployment a run of these cells reached, and everything a
// row has to say about it.
type benchServer struct {
	// endpoints is what every cell of the run dials.
	endpoints []string
	// label names the deployment in a cell's name.
	label string
	// version is what that server answered when it was asked, rather than what
	// this module was compiled against.
	version string
}

// benchDeployment resolves the server the cells of a run talk to and asks it
// what it is.
//
// It is called once per benchmark function rather than once per cell, because
// the answer cannot differ between two cells of one run and a dial per cell
// would be a request charged to a preparation for nothing. A run that cannot
// reach the server it resolved fails here, before a cell has measured
// anything, which is the difference between a suite that says which server
// answered and one that guesses.
func benchDeployment(b *testing.B) benchServer {
	b.Helper()

	endpoints, label := benchEndpoints(b)
	client := rawClient(b, endpoints)
	status, err := client.Status(context.WithoutCancel(b.Context()), endpoints[0])
	if err != nil {
		b.Fatalf("asking the server these cells will measure for its version: %v", err)
	}
	return benchServer{endpoints: endpoints, label: label, version: benchVersionLabel(status.Version)}
}

// benchEndpoints decides which deployment a run measures, and is the whole of
// what decides it.
//
// The order is the stack's cluster, then a single pinned server, then the
// in-process member, and each step is a different question. A cluster is where
// criterion 41's grant and criterion 42's linearizable read cost what a deployment pays for
// them, so a run that has one measures it. A single pinned server is the image
// a record's figures are supposed to come from. The in-process member is what a
// machine with no container has, and it is also what a smoke pass gets whatever
// else is running, because a pass that compiles the cells and runs each of them
// for a few iterations must not need a backend to pass.
func benchEndpoints(b *testing.B) ([]string, string) {
	b.Helper()

	if testing.Short() || os.Getenv(integrationEnabled) == "" {
		return []string{shared.Endpoint()}, "embedded"
	}
	if cluster := endpointsFrom(b, etcdClusterVar, false); len(cluster) > 0 {
		if len(cluster) < 3 {
			b.Fatalf("%s names %d endpoint(s), and a row named for a cluster cannot be taken against fewer than three", etcdClusterVar, len(cluster))
		}
		return cluster, benchRemoteLabel(cluster)
	}
	for _, named := range []string{etcdAltEndpointsVar, etcdEndpointsVar} {
		if single := endpointsFrom(b, named, false); len(single) > 0 {
			return single, benchRemoteLabel(single)
		}
	}
	return []string{shared.Endpoint()}, "embedded"
}

// benchRemoteLabel names a deployment outside this process by how many members
// answer for it, which is the property of a deployment that changes what a
// lease grant and a linearizable read cost.
func benchRemoteLabel(endpoints []string) string {
	return "remote" + strconv.Itoa(len(endpoints))
}

// benchVersionLabel renders a server's own version so that it is safe in a
// cell's name, which is what a regression comparison keys on and what a
// benchmark runner splits on.
func benchVersionLabel(version string) string {
	if version == "" {
		return "unknown"
	}
	return strings.Map(func(r rune) rune {
		switch {
		case r >= '0' && r <= '9', r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r == '.':
			return r
		default:
			return '.'
		}
	}, version)
}

// BenchmarkEtcdLeases is etcd lease allocation: what each lease strategy costs, per strategy.
//
// The timed operation is one write carrying an expiry, which is the operation
// the strategy decides. Everything else the design asks for is reported
// beside it: the leases the keyspace ended up holding, the lease traffic those
// writes made, the tail of the write latency, and the overrun, which is how
// much longer than the expiry asked for the cluster granted.
func BenchmarkEtcdLeases(b *testing.B) {
	server := benchDeployment(b)
	for _, strategy := range []LeaseStrategy{LeaseDedicated, LeaseReuseExact, LeaseBucketed, LeaseHybrid} {
		for _, keys := range benchKeyCounts() {
			name := fmt.Sprintf("strategy=%s/keys=%s/backend=%s/version=%s",
				strategy, benchKeyLabel(keys), server.label, server.version)
			b.Run(name, func(b *testing.B) {
				benchLeaseCell(b, server, strategy, keys)
			})
		}
	}
}

// benchLeaseCell runs one cell of etcd lease allocation.
func benchLeaseCell(b *testing.B, server benchServer, strategy LeaseStrategy, keys int) {
	b.Helper()

	client, _, count := countingClientByMethod(b, server.endpoints)
	prefix := uniquePrefix()
	benchTidyKeyspace(b, client, prefix)
	store := benchStore(b, client, Config{
		Prefix:               prefix,
		Leases:               strategy,
		LeaseBucket:          benchBucket,
		LeaseHybridThreshold: time.Hour,
	})
	ctx := b.Context()
	value := []byte("v")

	started := time.Now()
	for i := range keys {
		if err := store.SetTTL(ctx, benchKey(i), value, benchWriteTTL(i)); err != nil {
			b.Fatalf("populating: %v", err)
		}
	}
	prepared := time.Since(started)
	if prepared > benchSetupBudget && keys <= benchCampaignKeys {
		b.Fatalf("preparing %d expiring keys took %v, over the %v one setup is allowed", keys, prepared.Round(time.Millisecond), benchSetupBudget)
	}

	grantsBefore := count(leaseGrantMethod)
	lifeReadsBefore := count(leaseTimeToLiveMethod)
	latencies := make([]time.Duration, 0, 8192)
	written, longer := 0, 0

	b.ResetTimer()
	for b.Loop() {
		key := written % keys
		ttl := benchWriteTTL(key)
		at := time.Now()
		if err := store.SetTTL(ctx, benchKey(key), value, ttl); err != nil {
			b.Fatalf("writing: %v", err)
		}
		latencies = append(latencies, time.Since(at))
		written++
		if ttl == benchTTL {
			longer++
		}
	}
	b.StopTimer()

	if written == 0 {
		b.Fatal("the cell measured no writes at all")
	}
	figures := benchLeaseFigures{
		keys:      keys,
		held:      benchLeasesHeld(b, client, prefix),
		grants:    float64(count(leaseGrantMethod)-grantsBefore) / float64(written),
		lifeReads: float64(count(leaseTimeToLiveMethod)-lifeReadsBefore) / float64(written),
		longShare: float64(longer) / float64(written),
	}
	benchLeaseFiguresAreTheStrategys(b, strategy, figures)

	b.ReportMetric(benchSetupMillis(prepared), benchSetupUnit)
	b.ReportMetric(figures.grants, "grants/op")
	b.ReportMetric(figures.lifeReads, "ttlreads/op")
	b.ReportMetric(benchTail(latencies).Seconds()*1000, "p99-ms")
	b.ReportMetric(float64(figures.held), "leases")
	b.ReportMetric(benchOverrun(b, store, keys).Seconds(), "overrun-s")
}

// benchOverrun is how much longer than its own expiry the cell's keyspace may
// live, taken over both of the expiries it writes.
//
// Both, because the two are not the same number under a strategy that shares a
// lease: a key attached to a lease another write granted carries that write's
// life rather than its own, so the shorter expiry is the one that overruns
// furthest, and a figure read from the longer one alone would report the
// dedicated strategy's overrun for every arm.
//
// What each key contributes is the life the cluster agreed to for the lease it
// carries less the expiry that key asked for, which is an upper bound on the
// overrun rather than the overrun: a key that attached to a lease already part
// way through its life has less left than the lease was granted for. The bound
// is the right side to be wrong on for a column that says how far past an
// expiry a key may be given.
func benchOverrun(b *testing.B, store *Store, keys int) time.Duration {
	b.Helper()

	worst := time.Duration(0)
	// Both lengths where the keyspace has both, which every population a
	// registered cell or a smoke pass prepares does. A keyspace of one key has
	// only the longer one and is read for that alone rather than for a key
	// nobody wrote.
	for key := range min(2, keys) {
		granted, _ := leaseLifeOf(b, store, benchKey(key))
		worst = max(worst, granted-benchWriteTTL(key))
	}
	return worst
}

// benchLeaseFigures is everything one cell of etcd lease allocation measured about the
// strategy in its name, beside the time.
//
// It is a value rather than five arguments because the check below reads them
// against one another: what a strategy granted and what it attached to are two
// halves of one write, and a check that took them apart would be as easy to
// call with them in the wrong order as in the right one.
type benchLeaseFigures struct {
	// keys is the population the cell prepared.
	keys int
	// held is how many distinct leases that population ended up on.
	held int
	// grants is the leases granted per write in the timed region.
	grants float64
	// lifeReads is the reads of a candidate's remaining life per write in the
	// same region.
	lifeReads float64
	// longShare is the share of those writes that asked for the longer of the
	// two expiries, which is the share a strategy reusing across the step has
	// to grant for and no more.
	longShare float64
}

// benchGrantPerWrite is the floor a strategy that takes a lease of its own is
// held to, a little under one grant per write because the figure is a ratio of
// two counters read around a timed region rather than an integer.
const benchGrantPerWrite = 0.99

// benchPooledGrantCeiling is the ceiling a strategy that attaches to a pooled
// lease is held to.
//
// It is well under one per write rather than at zero, because a pooled lease
// runs down and a loop long enough to see that happen grants another, which is
// the strategy working rather than failing. What it refuses is an arm that
// granted on every write while calling itself pooled.
const benchPooledGrantCeiling = 0.5

// benchStepSlack is what the reuse arm's grants may exceed its longer writes by
// before the cell calls the strategy broken.
//
// A write attaches across the step only while the lease it is reusing has been
// alive for under a second, so a write delayed past that second by the machine
// rather than by the strategy grants instead, and a cell that demanded the
// exact share would fail on a busy host rather than on a defect. It is far
// below the distance between a strategy that reuses across the step and one
// that does not, which is every write rather than a few of them.
const benchStepSlack = 0.1

// benchLeaseFiguresAreTheStrategys fails a cell whose figures are not the ones
// the strategy in its name has to produce.
//
// Every column this cell publishes went to zero or to the wrong row at some
// point without anything objecting: the lease count read zero against a server
// whose keys-only range clears the lease field, the lease traffic read zero for
// the two strategies that make it, and a strategy axis cut in a scratch copy
// produced four rows of one behaviour under four names. A published table is
// the one place a reader cannot check any of that from, so the cell checks it
// where it is measured. The figures are the strategy's definition rather than a
// threshold somebody chose: a strategy that takes a lease of its own grants one
// per write and leaves one per key, a pooled strategy attaches to a lease it
// did not just grant and therefore leaves fewer leases than keys, and a
// strategy that attaches to a lease reads that lease's life from the cluster
// before it may attach.
//
// Exact reuse is held to the writes it can reuse across rather than to a
// ceiling of its own. The cell writes two expiries a step apart, the shorter of
// each pair attaches to the lease the longer one granted, so the arm grants for
// its longer writes and no more. That is the check the strategy fails when it
// is taken out from under the row: with the reuse cut out of the choice
// function the arm grants on every write, and one grant per write is a row this
// suite may not publish under the name of a strategy that pools.
func benchLeaseFiguresAreTheStrategys(b *testing.B, strategy LeaseStrategy, f benchLeaseFigures) {
	b.Helper()

	if f.held == 0 {
		b.Fatalf("the %s cell counted no leases under its own keyspace, and every write it made carried an expiry, "+
			"so what is broken is the count rather than the strategy", strategy)
	}
	switch strategy {
	case LeaseDedicated:
		if f.grants < benchGrantPerWrite {
			b.Fatalf("the %s strategy granted %.3f leases per write, and a strategy that takes a lease of its own grants one", strategy, f.grants)
		}
		if f.held != f.keys {
			b.Fatalf("the %s strategy left %d leases over %d keys, and a strategy that takes a lease of its own leaves one for each", strategy, f.held, f.keys)
		}
	case LeaseReuseExact:
		if f.grants > f.longShare+benchStepSlack {
			b.Fatalf("the %s strategy granted %.3f leases per write while %.3f of its writes asked for the longer of the "+
				"two expiries, so the writes asking the shorter one granted rather than attaching to the lease beside them",
				strategy, f.grants, f.longShare)
		}
		if f.held >= f.keys {
			b.Fatalf("the %s strategy left %d leases over %d keys, and a strategy that attaches across the step leaves "+
				"one for each pair of them", strategy, f.held, f.keys)
		}
	case LeaseProvided:
		// Not one of this suite's arms and not reachable from one: the strategy
		// is refused at Open, so a cell that reached this has been given a
		// store that cannot exist.
		b.Fatalf("a cell measured the %s strategy, which no store opens", strategy)
	case LeaseBucketed, LeaseHybrid:
		if f.grants > benchPooledGrantCeiling {
			b.Fatalf("the %s strategy granted %.3f leases per write, which is a strategy granting rather than pooling", strategy, f.grants)
		}
		if f.held >= f.keys {
			b.Fatalf("the %s strategy left %d leases over %d keys, which is what pooling nothing leaves", strategy, f.held, f.keys)
		}
	}
	if strategy == LeaseDedicated {
		if f.lifeReads != 0 {
			b.Fatalf("the dedicated strategy read a lease's remaining life %.3f times per write, and it attaches to no lease it could read", f.lifeReads)
		}
		return
	}
	if attached := 1 - f.grants; f.lifeReads < attached-benchStepSlack {
		b.Fatalf("the %s strategy attached to a lease on %.3f of its writes and read a lease's remaining life %.3f times "+
			"per write, and a strategy may attach to a lease only after reading what that lease has left",
			strategy, attached, f.lifeReads)
	}
}

// BenchmarkEtcdBatchReads is etcd batched reads: the latency of a multi-key read by batch
// size, for each of criterion 42's two forms, at hit and at miss.
//
// The two forms are not answering the same question, which is why this suite
// cannot settle the default on its own: the transaction form returns every key
// at one revision and the concurrent form returns each key at whatever revision
// its own request reached. The record says so and so does the driver's
// documentation; what this measures is the price of the difference.
func BenchmarkEtcdBatchReads(b *testing.B) {
	server := benchDeployment(b)
	for _, form := range []BatchReadMode{BatchReadTransaction, BatchReadConcurrent} {
		for _, size := range benchBatchSizes() {
			for _, outcome := range []string{"hit", "miss"} {
				name := fmt.Sprintf("form=%s/size=%d/outcome=%s/backend=%s/version=%s",
					form, size, outcome, server.label, server.version)
				b.Run(name, func(b *testing.B) {
					benchBatchCell(b, server, form, size, outcome == "hit")
				})
			}
		}
	}
}

// benchBatchCell runs one cell of etcd batched reads.
func benchBatchCell(b *testing.B, server benchServer, form BatchReadMode, size int, hit bool) {
	b.Helper()

	client, _, count := countingClientByMethod(b, server.endpoints)
	prefix := uniquePrefix()
	benchTidyKeyspace(b, client, prefix)
	store := benchStore(b, client, Config{Prefix: prefix, BatchReads: form})
	ctx := b.Context()

	keys := make([]string, size)
	for i := range keys {
		keys[i] = benchKey(i)
	}
	started := time.Now()
	if hit {
		items := make([]iqkvs.SetItem, size)
		for i := range items {
			items[i] = iqkvs.SetItem{Key: keys[i], Value: []byte("v")}
		}
		if err := store.SetMany(ctx, items); err != nil {
			b.Fatalf("populating: %v", err)
		}
	}
	prepared := time.Since(started)
	if prepared > benchSetupBudget {
		b.Fatalf("preparing %d keys took %v, over the %v one setup is allowed", size, prepared.Round(time.Millisecond), benchSetupBudget)
	}

	txnBefore := count(batchTxnMethod)
	rangeBefore := count(batchRangeMethod)
	results := make([]iqkvs.GetResult, size)
	read := 0

	b.ResetTimer()
	for b.Loop() {
		out, err := store.GetMany(ctx, keys, results[:0])
		if err != nil {
			b.Fatalf("reading: %v", err)
		}
		if len(out) != size {
			b.Fatalf("a batch of %d came back with %d results", size, len(out))
		}
		read++
	}
	b.StopTimer()

	if read == 0 {
		b.Fatal("the cell measured no reads at all")
	}
	txns := float64(count(batchTxnMethod)-txnBefore) / float64(read)
	ranges := float64(count(batchRangeMethod)-rangeBefore) / float64(read)
	benchBatchFiguresAreTheForms(b, form, size, txns, ranges)

	b.ReportMetric(benchSetupMillis(prepared), benchSetupUnit)
	b.ReportMetric(float64(size), "keys/op")
	b.ReportMetric(txns+ranges, "rt/op")
}

// benchBatchFiguresAreTheForms fails a cell whose requests are not the ones the
// form in its name issues.
//
// Section 10 asks every remote cell for its round trips, and this is the same
// number: the transaction form puts one transaction on the wire per chunk of
// the batch and the concurrent form puts one range request on the wire per key,
// so the count that answers the design is also the count that tells the
// two forms apart. Nothing else does. A scratch copy that sent both arms down
// the transaction path produced twelve rows the benchmark accepted and the
// driver's own tests passed as well, because the case that separates the forms
// is a torn read the test may legitimately fail to produce. A count is
// deterministic where a torn read is not.
func benchBatchFiguresAreTheForms(b *testing.B, form BatchReadMode, size int, txns, ranges float64) {
	b.Helper()

	chunks := float64((size + DefaultMaxTxnOps - 1) / DefaultMaxTxnOps)
	switch form {
	case BatchReadConcurrent:
		if ranges < float64(size) || txns != 0 {
			b.Fatalf("the concurrent form made %.3f range requests and %.3f transactions per batch of %d, and it reads every key with a request of its own",
				ranges, txns, size)
		}
	default:
		if txns < chunks || ranges != 0 {
			b.Fatalf("the transaction form made %.3f transactions and %.3f range requests per batch of %d, and it reads the batch as one transaction per chunk of the transaction limit",
				txns, ranges, size)
		}
	}
}

// benchStore builds the store a cell measures, over a client the cell owns.
//
// Neither the probe nor the health check is run: both are requests a cell would
// pay for on every store it builds, and neither decides anything a cell
// measures. The client is the cell's own so that what the interceptor counts is
// this cell's traffic and nothing else's.
func benchStore(b *testing.B, client *clientv3.Client, cfg Config) *Store {
	b.Helper()

	noProbe := false
	cfg.ProbeServer = &noProbe
	cfg.DisableHealthCheck = true
	store, err := New(b.Context(), client, cfg)
	if err != nil {
		b.Fatalf("building the store under measurement: %v", err)
	}
	b.Cleanup(func() { _ = store.Close() })
	return store
}

// benchTidyKeyspace has a cell remove its own keys when it is finished with
// them.
//
// A cell against the in-process member could leave them, because the member
// goes when the process does. A cell against the stack's server cannot: the
// container outlives every run, a campaign prepares a keyspace for every cell
// of every repetition, and a store nobody empties grows towards the quota it
// stops accepting writes at. One range deletion after the measurement is what
// that costs, and it is charged to no figure because it runs in a cleanup.
func benchTidyKeyspace(b *testing.B, client *clientv3.Client, prefix string) {
	b.Helper()

	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(b.Context()), benchSetupBudget)
		defer cancel()
		if _, err := client.Delete(ctx, prefix, clientv3.WithPrefix()); err != nil {
			b.Logf("removing this cell's keyspace afterwards: %v", err)
		}
	})
}

// benchKey is the key at a position, in the fixed-width form that keeps the
// bytewise order and the numeric order the same.
func benchKey(i int) string { return fmt.Sprintf("k%06d", i) }

// benchTail returns the ninety-ninth percentile of what was measured, which is
// the figure the benchmark criteria asks of the write.
//
// A mean says what a write costs and a tail says what a caller waits for on the
// write that went slowly, and a lease strategy that grants under contention is
// slow in the tail before it is slow in the mean.
func benchTail(samples []time.Duration) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	at := (len(sorted)*99 + 99) / 100
	return sorted[min(at, len(sorted))-1]
}

// benchLeasesHeld counts the distinct leases the keys under a prefix are
// attached to.
//
// Counting this store's own keys rather than the cluster's leases is what makes
// the number the cell's: a cluster answers several cells of one run, and leases
// granted by an earlier cell outlive it.
//
// The values come back with the keys, and they are the price of an answer that
// is true on every server in the driver's version window. A keys-only range
// saves them and is answered with the lease field cleared on etcd 3.7, so the
// count read zero, every row published zero leases, and the first of the etcd lease strategy's
// four criteria looked like a measurement rather than a broken instrument. The
// caller fails the cell when this returns nothing, which is the other half of
// the same repair.
func benchLeasesHeld(b *testing.B, client *clientv3.Client, prefix string) int {
	b.Helper()

	resp, err := client.Get(context.WithoutCancel(b.Context()), prefix,
		clientv3.WithPrefix(), clientv3.WithLimit(0))
	if err != nil {
		b.Fatalf("reading the keyspace back to count its leases: %v", err)
	}
	held := map[int64]struct{}{}
	for _, kv := range resp.Kvs {
		if kv.Lease != 0 {
			held[kv.Lease] = struct{}{}
		}
	}
	return len(held)
}
