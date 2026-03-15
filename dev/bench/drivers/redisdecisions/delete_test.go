package redisdecisions

import (
	"bytes"
	"context"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs/driver/redis"
)

// Redis deletion, the suite criterion 37 is decided from.
//
// The two commands remove the same key and differ in which thread frees the
// value. A server picks that thread by the object's free effort rather than by
// the bytes it holds, and a string's free effort is one however long the string
// is, so for the values this driver writes both free in the thread that
// answered. The size is still the axis, because it is the one the benchmark criteria names
// and the one along which a difference would appear if a keyspace ever held a
// value whose effort passed the server's threshold. That is why the sweep is by
// value size and why it is two sizes rather than a curve: the design
// names 64 B and 1 MiB, they are the two ends of what a caller stores here, and
// a curve between them would cost the server every point of it to report a
// shape nobody would act on.
//
// The other axis is the call site, and it is here because the driver has one
// place that chooses the command and several that reach it. DeleteMany is the
// batch a caller asks for by name, and it is one request. DeletePrefix is the
// unlink half of what a portable caller calls Clear: this driver has no Clear,
// for the reason its documentation gives about a database it shares, and the
// scoped removal it has instead enumerates the prefix and removes what it found
// in batches. So a row for DeletePrefix carries the enumeration as well as the
// removal, which is what a caller of it pays, and a row for DeleteMany carries
// the removal alone.

// The two value sizes criterion 37 is measured at, which are the design's.
const (
	deleteSmallValue = 64
	deleteLargeValue = 1 << 20
)

// The names the two call sites appear under, written as the methods are
// spelled, so that a row names something a reader can go and read.
const (
	deleteSiteMany   = "DeleteMany"
	deleteSitePrefix = "DeletePrefix"
)

// deletePoolSize is how many keys one timed iteration removes, and therefore
// how many values one untimed seeding has to put back.
//
// It is small, and at the large size that is the whole of the reason. The pool
// is the memory this cell asks the server to hold at once, so eight of them is
// eight mebibytes; and every key removed in a timed iteration is a value copied
// in an untimed one, so a larger pool buys nothing on the ratio between the two
// and costs the server more to hold. It is more than one so that a batch
// removal is a batch.
const deletePoolSize = 8

// deleteSeedBudget is the wall clock one execution of a cell may spend seeding
// the values it then removes, by value size.
//
// It is the term that decides this suite's cost, and it is stated here and in
// the registration because neither can see the other: the registration declares
// it as the cell's wait, so the projection charges it, and the cell measures
// what it actually spent and fails when it passes this, so the declaration is
// falsifiable by the run rather than a number nobody reads back.
// TestTheRegistrationDeclaresTheSeedingTheCellsGuard holds the two together.
//
// These are the registration's declarations rather than a bound of their own,
// which is the whole of that arrangement. A guard above the declaration lets a
// cell legitimately spend what nothing reserved for it, and a declaration far
// above the guard reserves a campaign's time for a suite that never spends it;
// the runner now refuses a suite that comes in far under what its projection
// reserved, which is how the gap between the two was found rather than argued
// about. What these are chosen from is what the campaigns recorded these cells
// spending, which every row of the suite carries in its own seed-ms column, and
// they leave room above that rather than sitting on it.
//
// Why the seeding costs more than the measurement, at the large size especially.
// Either command takes a key out of the keyspace and frees one string, which
// the server counts as a free effort of one however long the string is, so a
// removal returns in about the time of a round trip at either size; putting the
// value back is a copy of every byte of it. The ratio between the two therefore
// grows with the size, and it is why the loop of these cells is registered
// short: the seeding is the loop's length multiplied by that ratio, and a loop
// of the campaign's ordinary length would put the large cells past the cell
// budget however generously they were declared.
func deleteSeedBudget(valueLen int) time.Duration {
	if valueLen >= deleteLargeValue {
		return 250 * time.Millisecond
	}
	return 100 * time.Millisecond
}

// deleteBenchTime is the target for the timed loop of this suite's cells.
//
// It is shorter than the budget's own bench time, which [suites.Suite.BenchTime]
// permits for a suite whose cells are bound by the wall clock rather than by the
// loop, and this is such a suite: what one execution costs is mostly the seeding
// above, and the seeding is proportional to the number of timed iterations. A
// loop at the campaign's ordinary length would multiply the large cells' seeding
// by ten, which no declaration could make fit the three seconds one execution
// may take. The loop is still hundreds of removals at either size, because a
// removal over a loopback socket is tens of microseconds, so what is lost is
// spread and not the measurement.
const deleteBenchTime = 20 * time.Millisecond

// deleteClientSideNote is what every cell of this suite logs about its own
// figure.
//
// It is logged by the cell rather than written in this comment alone, because
// the place a number can mislead somebody is the file the number is in.
//
// It used to say that the comparison was client-side and that the freeing
// happened afterwards in a thread this process cannot see, which invited a
// reader of two rows that agree to conclude that the difference was hidden
// server-side. On the servers this repository pins there is nothing hidden. A
// server decides which thread frees a value by the object's free effort, a
// string's effort is one whatever the string weighs, and every value either
// Redis driver stores is a string. Read off the three pinned servers rather
// than off the documentation: the lifetime count of objects the background
// thread freed does not move when a mebibyte of string is unlinked on redis8,
// redis7 or valkey9, and moves by one when a hash of two thousand fields is.
// So what the row says now is what it can support.
//
// One setting collapses the axis altogether, and it is not hypothetical:
// lazyfree-lazy-user-del makes DEL behave as UNLINK does, redis8 and redis7
// have it off and valkey9 in the same compose file has it on. A run of this
// suite against that server would publish two rows for one behaviour, so each
// cell reads the setting and prints it beside its own figures.
const deleteClientSideNote = "the comparison is client-side and there is nothing behind it on these servers: a Redis frees a string in " +
	"the thread that answered whichever command removed it, because the free effort of a string does not grow with the string, so " +
	"what is timed is the reply and no deferred free is hidden behind it"

// deleteLazyFreeSetting is the server setting that would make the two commands
// one, as a line the cell logs.
//
// A server with lazyfree-lazy-user-del set frees a value off the answering
// thread for DEL as well, so the two rows of a pair would be one behaviour
// measured twice and nothing in the table would say so. The setting is asked
// for rather than assumed, and a server that will not answer is recorded as one
// that did not rather than as one that has it off: this suite opens a server
// whose configuration it may read, and another might deny the command.
func deleteLazyFreeSetting(ctx context.Context, client rueidis.Client) string {
	const name = "lazyfree-lazy-user-del"
	settings, err := client.Do(ctx, client.B().ConfigGet().Parameter(name).Build()).AsStrMap()
	if err != nil {
		return "this run could not read " + name + " from the server, so whether DEL was freeing off the answering thread " +
			"is not recorded: " + err.Error()
	}
	value, ok := settings[name]
	if !ok {
		return "this server does not report " + name + ", so whether DEL was freeing off the answering thread is not recorded"
	}
	return name + " is " + value + " on this server, and a server with it on answers a DEL the way it answers an UNLINK, " +
		"which would make the two rows of a pair one behaviour measured twice"
}

// deleteDatabase is the logical database this family measures in.
//
// It is not the default one, and that is the whole of the point. Half of these
// cells remove through the call that enumerates before it removes, and an
// enumeration walks every key of the database whatever pattern it was given, so
// a cell measuring it in the database the rest of this repository uses reports
// the keys the conformance suites left behind as well as the eight it wrote.
// Those rows were then a figure about the state of one machine: they fell when
// somebody tidied up and rose when a suite left more behind, and nothing in the
// row said so. A database of its own makes the enumeration an enumeration of
// this cell's own keys, and [deleteKeysInTheDatabase] puts the count in the row
// so that a later run can say whether it is comparing like with like.
//
// One database for all eight cells rather than one each, because a cell sweeps
// what it wrote and every cell's keys are under a prefix carrying the process
// and the cell, so two cells of one run and two runs at once stay out of each
// other's way.
const deleteDatabase = 1

// deleteMasterKey is the key holding the one value a cell's pool is copied
// from, under the prefix that cell owns.
//
// It is a function rather than a literal in the cell because the check that
// holds a row to the value size in its name reads the value this key was
// written with, and a check that spelled the key itself would be reading a key
// the cell had stopped writing.
func deleteMasterKey(prefix string) string { return prefix + "master" }

// deletePoolKeys are the keys one timed iteration removes and one untimed
// seeding puts back, under the prefix that cell owns.
//
// They are built here for the same reason the master key is: the row's transfer
// rate is the value size multiplied by this many keys, so a check that the row
// is the truth has to name the same keys the cell does.
func deletePoolKeys(prefix string) []string {
	out := make([]string, deletePoolSize)
	for i := range out {
		out[i] = prefix + "k" + strconv.Itoa(i)
	}
	return out
}

// deletePoolPrefix is the prefix the pool lives under, which is what a cell
// named for the prefix removal asks the server to enumerate.
//
// It is narrower than the cell's own prefix so that the removal a cell is
// measuring and the sweep of everything the cell wrote are told apart by the
// prefix each asked for.
func deletePoolPrefix(prefix string) string { return prefix + "k" }

// deleteParams is one cell of Redis deletion.
type deleteParams struct {
	// Blocking selects DEL rather than UNLINK, which is what
	// redis.WithBlockingDelete asks the driver for.
	Blocking bool
	// ValueLen is the size of the values the cell removes.
	ValueLen int
	// Site is the call the cell removes them through.
	Site string
}

// Command names the command the driver sends for this cell, which is the
// subject of the comparison and so is what the row is named by.
func (p deleteParams) Command() string {
	if p.Blocking {
		return "DEL"
	}
	return "UNLINK"
}

// ValueLabel renders the value size the way the design writes it.
func (p deleteParams) ValueLabel() string {
	if p.ValueLen >= 1<<20 {
		return strconv.Itoa(p.ValueLen>>20) + "MiB"
	}
	return strconv.Itoa(p.ValueLen) + "B"
}

// Name is the cell's name as go test prints it below the benchmark function.
func (p deleteParams) Name() string {
	return "command=" + p.Command() + "/value=" + p.ValueLabel() + "/site=" + p.Site
}

// Options are what the driver is opened with for this cell.
func (p deleteParams) Options() []redis.Option {
	if p.Blocking {
		return []redis.Option{redis.WithBlockingDelete()}
	}
	return nil
}

// redisDeleteSweepWidth is how many cells the sweep below builds: the two
// commands, at the two value sizes, through the two call sites.
const redisDeleteSweepWidth = 2 * 2 * 2

// deleteCells returns every cell of Redis deletion, in the order the benchmark runs
// them.
//
// The command is the outer loop, so that the two rows a reader compares are
// separated by the axes that do not vary between them rather than adjacent by
// accident: what the table is read down is the size, and what it is read across
// is the command.
func deleteCells() []deleteParams {
	out := make([]deleteParams, 0, redisDeleteSweepWidth)
	for _, blocking := range []bool{false, true} {
		for _, size := range []int{deleteSmallValue, deleteLargeValue} {
			for _, site := range []string{deleteSiteMany, deleteSitePrefix} {
				out = append(out, deleteParams{Blocking: blocking, ValueLen: size, Site: site})
			}
		}
	}
	return out
}

// BenchmarkRedisDeleteCommand is Redis deletion.
//
// It is named for the command rather than for the operation, and differently
// from the benchmark of the same criterion inside the driver module, so
// that a row from a registered suite run against a pinned server is never
// mistaken for a row from the driver's own run against an emulator.
func BenchmarkRedisDeleteCommand(b *testing.B) {
	for _, p := range deleteCells() {
		b.Run(p.Name(), func(b *testing.B) { benchmarkDelete(b, benchAddress(b), p, campaignBudgets) })
	}
}

// benchmarkDelete runs one cell, holding it to the wall clock the budgets given
// say; see [budgets].
//
// The budgets are a parameter because they describe a deployment rather than
// the cell. What the registration declares is what seeding costs against the
// pinned server, and a campaign holds every cell to it so that the declaration
// can be shown wrong. A run against the in-process server is a check of the
// cell's axes. That server copies a value by handing on the string it already
// holds, so its seeding prices nothing the declaration is about, and on a
// shared runner the wall clock mostly measures who else is using the
// processors. The refill is charged and reported in either run.
func benchmarkDelete(b *testing.B, addr string, p deleteParams, h budgets) {
	var (
		store  *redis.Store
		prefix string
		master string
		pool   []string
	)
	h.setupOnce(b, p.Name(), func() {
		store = benchOpenIn(b, benchConfigInDatabase(addr, deleteDatabase), p.Options()...)
		prefix = benchPrefix("delete", p.Name())
		master = deleteMasterKey(prefix)
		pool = deletePoolKeys(prefix)
		ctx, cancel := context.WithTimeout(context.WithoutCancel(b.Context()), benchIOTimeout)
		defer cancel()
		if err := store.Set(ctx, master, bytes.Repeat([]byte("v"), p.ValueLen)); err != nil {
			b.Fatalf("writing the value the pool is copied from: %v", err)
		}
	})
	b.Cleanup(func() { benchSweep(b, store, prefix) })
	b.Log(deleteClientSideNote)
	b.Log(deleteLazyFreeSetting(b.Context(), store.Client()))

	ctx := b.Context()
	seeding := seedClock{budget: h.seed(p.ValueLen)}
	// The pool is put there and read back before the loop starts, because the
	// commands a cell sends are the same whether or not the values it names are
	// on the server and every figure this row publishes is computed from the
	// value size in its name. Nothing here is timed: the framework's loop
	// resets the clock and the allocation counters when it is first called.
	seeding.charge(b, func() { deleteSeed(ctx, b, store.Client(), master, pool) })
	deleteCheckPoolHeld(ctx, b, store.Client(), p, pool)
	// Read here and reported after the loop, because the framework's loop
	// clears the metrics a cell has reported when it resets the clock, and the
	// figure a reader of the enumeration wants is the one the enumeration
	// walked rather than what is left when the cell has finished.
	inTheDatabase := deleteKeysInTheDatabase(ctx, b, store.Client())

	b.SetBytes(int64(p.ValueLen) * deletePoolSize)
	b.ReportAllocs()
	for b.Loop() {
		// One iteration removes a pool, so one iteration has to put the pool
		// back, and putting it back is not what this cell reports. The clock
		// stops for it and the guard holds what it cost to what the
		// registration declared.
		seeding.charge(b, func() { deleteSeed(ctx, b, store.Client(), master, pool) })
		if err := deleteRemove(ctx, store, p.Site, prefix, pool); err != nil {
			b.Fatalf("removing the pool through %s: %v", p.Site, err)
		}
	}
	b.StopTimer()
	deleteCheckPoolGone(ctx, b, store.Client(), p, pool)
	b.ReportMetric(float64(seeding.spent.Nanoseconds())/1e6, "seed-ms")
	b.ReportMetric(float64(inTheDatabase), "db-keys")
}

// deletePoolHeld asks the server how long each of the pool's values is.
//
// It is a reply rather than a command, and that is why it exists. Everything
// else this suite checks about itself is read from what the server was sent:
// which command arrived, whether an enumeration preceded it, how long the value
// under the key the pool is copied from was written. All of those pass in a cell
// whose pool was never created, because COPY answers nought without an error
// when there is nothing to copy and a batch removal discards the count of what
// it removed. Such a cell sends every command a working cell sends and publishes
// a rate for bytes that were never on the server.
//
// STRLEN rather than a read of the values, because the figure wanted is the
// length and a cell of this suite holds a mebibyte in each of its keys: reading
// them back would move eight of them over the socket twice per execution for a
// number the server can answer in a few bytes. They are asked together, so the
// check costs one round trip rather than one for each key.
func deletePoolHeld(ctx context.Context, b *testing.B, client rueidis.Client, pool []string) []int64 {
	b.Helper()
	cmds := make(rueidis.Commands, 0, len(pool))
	for _, key := range pool {
		cmds = append(cmds, client.B().Strlen().Key(key).Build())
	}
	out := make([]int64, 0, len(pool))
	for i, res := range client.DoMulti(ctx, cmds...) {
		held, err := res.AsInt64()
		if err != nil {
			b.Fatalf("asking the server how long the value under %s is: %v", pool[i], err)
		}
		out = append(out, held)
	}
	return out
}

// deleteCheckPoolHeld fails a cell whose pool the server does not hold, at the
// size the row is named for.
//
// The rate a row publishes is the value size in its name multiplied by the keys
// in the pool, and the one thing that can make that true is the server saying
// it holds them. A key that is missing is a key whose removal removed nothing;
// a key of the other size is the other size's row under this one's name.
func deleteCheckPoolHeld(ctx context.Context, b *testing.B, client rueidis.Client, p deleteParams, pool []string) {
	b.Helper()
	for i, held := range deletePoolHeld(ctx, b, client, pool) {
		if held == 0 {
			b.Fatalf("the server holds nothing under %s, which is one of the %d keys this row's rate counts; the commands this cell "+
				"sends are the same whether or not its pool is there, so a row of a cell that removed nothing looks like this one",
				pool[i], deletePoolSize)
		}
		if held != int64(p.ValueLen) {
			b.Fatalf("this cell is named for a value of %s and the server holds %d bytes under %s, so the rate this row publishes "+
				"counts bytes the server never held", p.ValueLabel(), held, pool[i])
		}
	}
}

// deleteCheckPoolGone fails a cell whose last removal left the pool where it
// was.
//
// It is the other half of the same reply. A removal that answered without
// removing is the failure a caller of this driver would care about most, and
// the timed figures of such a cell are indistinguishable from the ones this row
// publishes. The check is made once, after the loop, because the loop's last
// act is a removal and what it left is what the server can be asked about.
func deleteCheckPoolGone(ctx context.Context, b *testing.B, client rueidis.Client, p deleteParams, pool []string) {
	b.Helper()
	for i, held := range deletePoolHeld(ctx, b, client, pool) {
		if held != 0 {
			b.Errorf("the server still holds %d bytes under %s after this cell's last removal through %s, so the row is the cost of "+
				"a removal that did not remove", held, pool[i], p.Site)
		}
	}
}

// deleteKeysInTheDatabase is how many keys the database held when the cell
// started, which is what an enumeration of it walks.
//
// It is reported beside the row because the prefix removal enumerates before it
// removes, and the cost of an enumeration is the size of the database rather
// than the size of the prefix. The cells own the database on [deleteDatabase]
// so that the figure is small and is this suite's own; the figure is published
// anyway, because a row whose cost depends on a quantity the artefact does not
// record is a row a later run cannot be compared with.
func deleteKeysInTheDatabase(ctx context.Context, b *testing.B, client rueidis.Client) int64 {
	b.Helper()
	held, err := client.Do(ctx, client.B().Dbsize().Build()).AsInt64()
	if err != nil {
		b.Fatalf("asking the server how many keys the database holds: %v", err)
	}
	return held
}

// deleteRemove removes the pool through the call site the cell names.
func deleteRemove(ctx context.Context, store *redis.Store, site, prefix string, pool []string) error {
	if site == deleteSitePrefix {
		return store.DeletePrefix(ctx, deletePoolPrefix(prefix))
	}
	return store.DeleteMany(ctx, pool)
}

// deleteSeed puts the pool back, using the server's own COPY rather than a
// write from here.
//
// One removal needs one key, so a cell that wrote its values over the socket
// would spend the whole of its wall clock transferring bytes that are not in its
// result, and at the large size that is most of it. COPY is not a command this
// driver sends: this is the harness seeding through the escape hatch section 6
// requires, which is what the hatch is for, and it is why the master value is
// written once in the setup and never again.
//
// The copies are issued together rather than one at a time, because the cell is
// charged for the wall clock this takes and a round trip each would make the
// seeding a multiple of the pool size in round trips for no reason.
func deleteSeed(ctx context.Context, b *testing.B, client rueidis.Client, master string, pool []string) {
	b.Helper()
	cmds := make(rueidis.Commands, 0, len(pool))
	for _, key := range pool {
		cmds = append(cmds, client.B().Copy().Source(master).Destination(key).Replace().Build())
	}
	for i, res := range client.DoMulti(ctx, cmds...) {
		if err := res.Error(); err != nil {
			b.Fatalf("seeding %s: %v", pool[i], err)
		}
	}
}

// seed is the wall clock a cell of Redis deletion may spend refilling its pool: what
// its registration declares in a campaign, and no bound otherwise.
func (h budgets) seed(valueLen int) time.Duration {
	if h == campaignBudgets {
		return deleteSeedBudget(valueLen)
	}
	return seedNotHeld
}

// seedNotHeld is the seed budget of a run that holds a cell to none, which is
// every run in inprocess_test.go.
const seedNotHeld = time.Duration(math.MaxInt64)

// seedClock accumulates the wall clock a cell spends outside its timed loop and
// fails the cell when it passes what the registration declared.
//
// It is the same idea as the setup guard in the harness and exists for the same
// reason: an allowance nothing checks is a number that describes whatever
// happened. The difference is where the time goes. A setup runs once and the
// harness guards it; this runs once per timed iteration, so what it costs is
// decided by the loop's length and by the ratio between putting a value back and
// removing it, which is exactly what this suite cannot know before it has run.
type seedClock struct {
	// spent is the wall clock charged so far.
	spent time.Duration
	// budget is what the registration declared as this cell's wait.
	budget time.Duration
}

// charge runs the seeding with the clock stopped and adds what it took.
//
// It fails the cell rather than the suite as soon as the total passes the
// budget, because a cell that ran on past it would make a campaign's wall clock
// disagree with the projection it was admitted on, and the cell that did it
// would be the one nobody could identify afterwards. A failure names the figure
// and the declaration, which are the two numbers whoever changes them needs.
func (s *seedClock) charge(b *testing.B, seed func()) {
	b.Helper()
	b.StopTimer()
	at := time.Now()
	seed()
	s.spent += time.Since(at)
	b.StartTimer()
	if s.spent > s.budget {
		b.Fatalf("seeding the values this cell removes has cost %v, past the %v its registration declares as the cell's wait; "+
			"either the loop is shorter, the pool is smaller, or the registration says what the seeding really costs",
			s.spent.Round(time.Millisecond), s.budget)
	}
}
