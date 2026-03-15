package redisdecisions

import (
	"errors"
	"flag"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/driver/redis"
)

// What these three suites can decide with no container running.
//
// Every cell of them needs a Redis and none is running, so the benchmarks skip
// and nothing in them would ever have executed. That is the state a green
// condition nobody can demonstrate ends in, and a suite whose cells have never
// run a line is indistinguishable from one that does not compile. An in-process
// Redis is enough to drive the apparatus, and it is already in this module for
// the cross-driver checks.
//
// What it does not do is produce a figure anybody may publish. An emulator in
// this process is not the pinned server a campaign measures: it frees a value
// the way Go frees anything, so a timing Redis deletion took against it would be a
// figure about a garbage collector rather than about either command; it answers
// none of the administrative commands a probe asks, so two of Redis compare-and-swap's five
// candidates refuse to open against it; and it publishes no keyspace
// notification of its own, so the one below is made to publish for the sake of
// driving Redis watch delivery's cells and is a script rather than a server. Nothing here
// reads a timing, and that includes the ones a cell reads about itself: a cell
// driven here is held to none of the figures declared for the pinned server
// that a campaign holds it to, for the reasons [budgets] gives.

// The configuration settings the scripted responder reports, which are a Redis
// whose persistence and eviction are at their out-of-the-box values.
//
// They are the same answers the driver's own harness and the cross-driver
// harness script, so a store opened here is the store those packages open.
const (
	settingAppendOnly   = "appendonly"
	settingAppendFsync  = "appendfsync"
	settingSave         = "save"
	settingMaxmemory    = "maxmemory-policy"
	settingNotifyEvents = "notify-keyspace-events"
	settingBulkLimit    = "proto-max-bulk-len"
)

// notifyChannelPrefix is the channel a server with keyspace notifications on
// publishes a change to, for the database every store here selects.
const notifyChannelPrefix = "__keyspace@0__:"

// benchPinTime holds the framework's iteration count for the duration of a test,
// so that a test may run a cell end to end without waiting for a measurement.
//
// The previous value is restored and no test here runs in parallel with another.
func benchPinTime(t *testing.T, spec string) {
	t.Helper()
	f := flag.Lookup("test.benchtime")
	if f == nil {
		t.Skip("the framework's bench time flag is not registered, so a benchmark cannot be bounded here")
	}
	prev := f.Value.String()
	if err := f.Value.Set(spec); err != nil {
		t.Fatalf("setting the bench time to %s: %v", spec, err)
	}
	t.Cleanup(func() {
		if err := f.Value.Set(prev); err != nil {
			t.Errorf("restoring the bench time to %s: %v", prev, err)
		}
	})
}

// inProcessRedis starts an in-process Redis and returns the address to reach it
// at, closed when the test ends.
//
// The one administrative command the probe needs is scripted on top, because the
// emulator does not have it and a store opened against a server that answers
// nothing reports every server-dependent field as unknown. A notifying server
// also publishes a change for every write, which a real Redis does when
// notify-keyspace-events is set and this emulator does not do at all.
func inProcessRedis(tb testing.TB, notifying bool) string {
	tb.Helper()
	addr, _ := inProcessRecordedRedis(tb, notifying)
	return addr
}

// inProcessRecordedRedis starts the same server and hands back what it was
// sent as well as the address.
//
// The record is how a check reaches the axis a cell is named for. A row of
// Redis deletion carries a command and a call site in its name, and neither is visible
// in the cell's result: the two commands remove the same key and answer the
// same reply, and the batch removal and the prefix removal remove the same keys
// and leave the server in the same state. What separates them is what went over
// the wire, so a check that the name is the truth has to read the wire, which is
// how driver/redis decides the same question about itself.
//
// The hook is installed here rather than by each concern that wants one,
// because the emulator keeps a single pre-hook and a second caller of SetPreHook
// would replace the first without saying so.
func inProcessRecordedRedis(tb testing.TB, notifying bool) (string, *commandLog) {
	tb.Helper()
	return inProcessScriptedRedis(tb, notifying, nil, nil)
}

// inProcessLateRedis starts a notifying server that hands the key of every
// write to late before it publishes the notification for it.
//
// It is how a check drives a feed cell against a server whose notifications are
// slow, which is the condition a busy runner produces by accident and a check
// needs on purpose. The notifications are published one at a time and in the
// order of the writes, so holding one back holds back every one behind it as
// well, which is what a slow server looks like to a subscriber.
func inProcessLateRedis(tb testing.TB, late func(key string)) string {
	tb.Helper()
	addr, _ := inProcessScriptedRedis(tb, true, late, nil)
	return addr
}

// inProcessInterceptedRedis is [inProcessRecordedRedis] with one command
// answered by the test rather than by the emulator.
//
// It is how a check drives a cell against a server that answers as a real one
// does in a case nobody can arrange by writing keys. The case this was written
// for is a copy that copies nothing: COPY answers nought and no error when the
// source is not there, so a cell whose pool was never written sends exactly the
// commands a working cell sends and leaves exactly the same record behind. An
// interception that answers the copy that way makes the cell run over a pool
// which does not exist, which is the state the checks in this package could not
// tell from a measurement until one of them read a reply.
//
// The interception is given the connection so that it can answer, and answering
// is what returning true means to the emulator: the command is not carried out.
func inProcessInterceptedRedis(
	tb testing.TB, notifying bool, intercept func(peer *server.Peer, cmd string, args []string) bool,
) (string, *commandLog) {
	tb.Helper()
	return inProcessScriptedRedis(tb, notifying, nil, intercept)
}

// inProcessScriptedRedis is the one place the servers above are built, with
// every part of the script a parameter: whether it publishes a notification for
// a write, what holds a notification back, and which command it answers itself.
// A nil late holds nothing back and a nil intercept answers nothing.
func inProcessScriptedRedis(
	tb testing.TB, notifying bool, late func(key string), intercept func(peer *server.Peer, cmd string, args []string) bool,
) (string, *commandLog) {
	tb.Helper()
	mr := miniredis.RunT(tb)
	scriptConfig(tb, mr, notifying)
	sent := &commandLog{}
	publish := func(string) {}
	if notifying {
		publish = notifyOnWrite(tb, mr, late)
	}
	mr.Server().SetPreHook(func(peer *server.Peer, cmd string, args ...string) bool {
		sent.record(cmd, args)
		if intercept != nil && intercept(peer, cmd, args) {
			return true
		}
		if strings.EqualFold(cmd, "SET") && len(args) > 0 {
			publish(args[0])
		}
		return false
	})
	// Before the publishing goroutine is told to stop, because that cleanup was
	// registered first and the framework runs them in the opposite order: a hook
	// still running when the queue closed would publish into a closed channel.
	tb.Cleanup(func() { mr.Server().SetPreHook(nil) })
	return mr.Addr(), sent
}

// commandLog is what one in-process server received, in the order its
// connections sent it.
//
// It records the arguments as well as the name because one of the two axes it
// decides is in an argument. A prefix removal enumerates before it removes, and
// the enumeration is a SCAN whose MATCH argument is the prefix the caller asked
// for; a batch removal enumerates nothing. The removal a cell performs and the
// sweep of its own keys are therefore told apart by the prefix in the pattern
// rather than by the command, since both end in a removal.
type commandLog struct {
	// mu guards the record, which is written from every connection's goroutine
	// and read once the cell has finished.
	mu sync.Mutex
	// sent is every command the server was given.
	sent []loggedCommand
}

// loggedCommand is one command as the server received it.
type loggedCommand struct {
	// name is the command, upper case, as a reader of the protocol writes it.
	name string
	// args are what followed it.
	args []string
}

// record keeps one command.
//
// The arguments are copied because the emulator reuses the slice it parsed them
// into, and a record that aliased it would describe whatever arrived next.
func (l *commandLog) record(name string, args []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sent = append(l.sent, loggedCommand{name: strings.ToUpper(name), args: slices.Clone(args)})
}

// commands reports how many of each command arrived.
//
// It is a count rather than a set because the question a caller of it asks is
// both whether the command a cell is named for was sent and whether the other
// one was, and a cell that sent both measured neither.
func (l *commandLog) commands() map[string]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make(map[string]int, len(l.sent))
	for _, c := range l.sent {
		out[c.name]++
	}
	return out
}

// enumerations counts the SCAN commands whose pattern covers keys under a
// literal prefix.
//
// The prefix is compared against the MATCH argument rather than the whole
// command, because a cell removing its pool by prefix and the cleanup removing
// everything the cell wrote both enumerate, and what tells them apart is which
// prefix they asked the server for.
func (l *commandLog) enumerations(prefix string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	count := 0
	for _, c := range l.sent {
		if c.name != "SCAN" {
			continue
		}
		for i := 0; i+1 < len(c.args); i++ {
			if strings.EqualFold(c.args[i], "MATCH") && strings.HasPrefix(c.args[i+1], prefix) {
				count++
			}
		}
	}
	return count
}

// written reports how long the value a key was stored with was, and whether the
// server was sent one for that key at all.
//
// It is how the value size in a row of Redis deletion is read back. The size is in the
// name of the row and in nothing the result shows: one value is written in the
// setup and the server copies the whole pool from it, so a cell seeded at the
// other size removes keys of the other size and still reports a transfer rate
// computed from the size in its name. The length is taken from the wire because
// the wire is the only place the value exists after the cell has swept itself.
func (l *commandLog) written(key string) (int, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.sent {
		if c.name == "SET" && len(c.args) > 1 && c.args[0] == key {
			return len(c.args[1]), true
		}
	}
	return 0, false
}

// copies reports how many times each key was made from one source key.
//
// The other half of the size axis is how many keys carry that value. A row's
// rate is the size multiplied by the pool, so a seeding that put back fewer keys
// than the pool holds publishes a rate for bytes the cell never moved, and the
// destinations of the server's own copy command are where that is visible.
func (l *commandLog) copies(source string) map[string]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make(map[string]int)
	for _, c := range l.sent {
		if c.name == "COPY" && len(c.args) > 1 && c.args[0] == source {
			out[c.args[1]]++
		}
	}
	return out
}

// removals reports how many times each key was named in a removal.
//
// Both removal commands take their keys as arguments, and a prefix removal
// passes on what it enumerated, so counting the arguments counts the keys the
// cell asked the server to remove whichever call site it went through. A cell
// that removed part of its pool each iteration is what this is for: it leaves
// the row's rate claiming the whole pool, and the shortfall shows here even
// though the sweep that follows tidies the remainder away.
func (l *commandLog) removals() map[string]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make(map[string]int)
	for _, c := range l.sent {
		if c.name != "DEL" && c.name != "UNLINK" {
			continue
		}
		for _, key := range c.args {
			out[key]++
		}
	}
	return out
}

// scriptConfig attaches the CONFIG GET the probe issues.
//
// FUNCTION is deliberately not attached. The emulator answers that it does not
// have the command, which is what a server without Redis Functions looks like,
// and that is the answer the function candidate is supposed to refuse to open
// on; scripting a yes here would be scripting the thing under test.
func scriptConfig(tb testing.TB, mr *miniredis.Miniredis, notifying bool) {
	tb.Helper()
	notify := ""
	if notifying {
		notify = "KEA"
	}
	err := mr.Server().Register("CONFIG", func(c *server.Peer, _ string, args []string) {
		if len(args) < 2 || !strings.EqualFold(args[0], "GET") {
			c.WriteError("ERR wrong number of arguments for 'config|get' command")
			return
		}
		known := map[string]string{
			settingAppendOnly:   "no",
			settingAppendFsync:  "everysec",
			settingSave:         "3600 1 300 100 60 10000",
			settingMaxmemory:    "noeviction",
			settingNotifyEvents: notify,
			settingBulkLimit:    "536870912",
		}
		var pairs []string
		for _, name := range args[1:] {
			if value, ok := known[strings.ToLower(name)]; ok {
				pairs = append(pairs, name, value)
			}
		}
		c.WriteLen(len(pairs))
		for _, pair := range pairs {
			c.WriteBulk(pair)
		}
	})
	if err != nil {
		tb.Fatalf("registering the scripted CONFIG: %v", err)
	}
}

// notifyOnWrite makes the server publish a keyspace notification for every
// write.
//
// The emulator has the publish and subscribe machinery and does not generate a
// notification from a write, so without this a subscription against it delivers
// nothing and the cells of Redis watch delivery would look like a total loss at the backend.
// What this buys is that the cell's own apparatus runs: the subscription is
// established, the ground truth in the keys comes back through the server, the
// arithmetic that separates this driver's dropped events from the changes nobody
// was told about is computed over real events, and the slow consumer really does
// overrun a buffer of eight. What it does not buy is a latency anybody may
// publish, because the thing publishing is this function.
//
// The publish happens on a goroutine of its own rather than inside the hook: the
// hook runs on the connection's goroutine before the command is dispatched, and
// publishing from there would take the server's own lock on the path that is
// about to take it again. What is returned is the queueing half, because the
// server keeps one pre-hook and the caller above owns it.
//
// The goroutine hands each key to late, when there is one, before publishing
// it, and late may hold it back for as long as it likes; a late that waits on
// the test has to be released before the test's cleanups reach this one.
func notifyOnWrite(tb testing.TB, mr *miniredis.Miniredis, late func(key string)) func(key string) {
	tb.Helper()
	// The queue is a slice under a mutex rather than a buffered channel;
	// wake only says that it changed.
	var (
		mu      sync.Mutex
		changed []string
		closed  bool
	)
	wake := make(chan struct{}, 1)
	nudge := func() {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			mu.Lock()
			keys, stop := changed, closed
			changed = nil
			mu.Unlock()
			for _, key := range keys {
				if late != nil {
					late(key)
				}
				mr.Publish(notifyChannelPrefix+key, "set")
			}
			if stop {
				return
			}
			<-wake
		}
	}()
	tb.Cleanup(func() {
		mu.Lock()
		closed = true
		mu.Unlock()
		nudge()
		<-done
	})
	return func(key string) {
		mu.Lock()
		if len(changed) >= notifyQueueBound {
			// A full queue is this script falling behind, which is a loss the
			// cell will report as one nobody was told about. It is bounded
			// rather than blocking, because blocking here would stop the server
			// answering the write.
			mu.Unlock()
			return
		}
		changed = append(changed, key)
		mu.Unlock()
		nudge()
	}
}

// notifyQueueBound is how many keys notifyOnWrite holds waiting to be
// published before it drops one.
const notifyQueueBound = 4096

// deleteOtherCommand is the removal command a cell is not named for, which is
// the one its wire record has to be free of.
//
// A cell that sent both commands removed some of its pool one way and some of it
// the other, and the row it published would be a mixture wearing the name of one
// of them.
func deleteOtherCommand(command string) string {
	if command == "DEL" {
		return "UNLINK"
	}
	return "DEL"
}

// TestEveryDeleteCellRunsAgainstAnInProcessServer drives every cell of Redis deletion,
// and holds each one to the three axes its own name carries.
//
// A cell of this family stops its own clock, seeds through the escape hatch,
// removes through the call site its name carries and sweeps what it wrote, and
// none of that is decided by reading the cell list. What decides it is running
// one, which is what this does for each of the eight.
//
// Running it is not enough on its own, and this is the one error in a published
// comparison that no reader can detect. All three axes of Redis deletion are in the
// name of the row and in nothing else a reader sees: the two commands answer
// alike, the two call sites leave the server alike, and the value size reaches
// the row through the rate the cell computes from its own parameter rather than
// from anything it read back. So a row named DEL that sent UNLINK, a row named
// DeletePrefix that removed a list of keys, and a row named for a mebibyte whose
// keys held sixty-four bytes all look exactly like the measurement they are not.
//
// So each cell is run against a server that records what it was sent, and the
// record is held to the name. The command is decided by which of the two arrived
// and by the other one not arriving. The call site by whether the cell
// enumerated its own pool before removing it, which is what a prefix removal
// does and a batch removal does not. The value size by the length of the one
// value the server copies the pool from, and by the pool being copied and
// removed in full every iteration, because the rate a row publishes is that size
// multiplied by that many keys.
//
// Both value sizes are driven, the large one included. The emulator copies a
// value by handing on the string it already holds rather than by moving its
// bytes, so driving the large cells here asks it for no transfer it would not
// otherwise make, and the size that reaches the wire is the size this is here
// to read.
func TestEveryDeleteCellRunsAgainstAnInProcessServer(t *testing.T) {
	benchPinTime(t, "20x")
	for _, p := range deleteCells() {
		t.Run(p.Name(), func(t *testing.T) {
			// A server of its own for each cell, because the record is read for
			// the keys of one cell and a shared server would carry the
			// removals and the enumerations of the others as well.
			addr, sent := inProcessRecordedRedis(t, false)
			result := mustRunCell(t, func(b *testing.B) { benchmarkDelete(b, addr, p, wiringBudgets) })

			arrived := sent.commands()
			if arrived[p.Command()] == 0 {
				t.Errorf("this cell is named for %s and the server was never sent one; what arrived was %v",
					p.Command(), arrived)
			}
			if other := deleteOtherCommand(p.Command()); arrived[other] > 0 {
				t.Errorf("this cell is named for %s and the server was sent %s as well, so the row would carry the name of one command and the work of two",
					p.Command(), other)
			}

			prefix := benchPrefix("delete", p.Name())
			// The pool lives under the prefix with a k on the end, and the
			// cleanup that removes everything the cell wrote enumerates the
			// prefix without it, so this counts the enumerations the cell's own
			// removals made and no others.
			enumerated := sent.enumerations(deletePoolPrefix(prefix))
			if p.Site == deleteSitePrefix && enumerated < result.N {
				t.Errorf("this cell is named for %s and enumerated its own pool %d times in %d iterations; a prefix removal finds the keys before it removes them, and one that did not measured the batch removal under the other name",
					p.Site, enumerated, result.N)
			}
			if p.Site == deleteSiteMany && enumerated > 0 {
				t.Errorf("this cell is named for %s and enumerated its own pool %d times; a batch removal is given its keys and asks the server for none",
					p.Site, enumerated)
			}

			checkDeleteValueSize(t, sent, p, prefix, result.N)
		})
	}
}

// checkDeleteValueSize holds one cell of Redis deletion to the bytes its row is
// computed from.
//
// A row of this suite reports a rate, and the rate is the value size in the
// cell's name multiplied by the keys in its pool, declared to the framework
// before anything has been written. Nothing in the result is read back from the
// server, so a cell seeded at the other size, or seeded with part of its pool,
// or removing part of it, publishes a rate for bytes that never moved and a row
// no reader can tell from the one it is named for. All three are read off the
// wire here: the length the one master value was written with, every pool key
// being copied from it, and every pool key being removed.
//
// The two totals are floors rather than exact counts. The sweep that follows the
// loop removes whatever a cell left behind, and a cell that removed part of its
// pool leaves the remainder for that sweep to take, so an exact count would be
// made whole by the very tidying that hides the defect; a floor of one seeding
// and one removal of the whole pool for each iteration the framework reported is
// the claim the row actually makes.
func checkDeleteValueSize(t *testing.T, sent *commandLog, p deleteParams, prefix string, iterations int) {
	t.Helper()
	master := deleteMasterKey(prefix)
	switch wrote, ok := sent.written(master); {
	case !ok:
		t.Errorf("the server was sent no value under %s for this cell's pool to be copied from, so nothing here says what size the cell removed", master)
	case wrote != p.ValueLen:
		t.Errorf("this cell is named for a value of %s and the value its pool is copied from was written with %d bytes; the rate this row publishes is the size in the name multiplied by the pool, so a cell seeded at the other size publishes the other size's row under this one's name",
			p.ValueLabel(), wrote)
	}

	pool := deletePoolKeys(prefix)
	copied, removed := sent.copies(master), sent.removals()
	seeded, cleared := 0, 0
	for _, key := range pool {
		if copied[key] == 0 {
			t.Errorf("%s is one of the %d keys this row's rate counts and the server was never asked to copy the value into it",
				key, deletePoolSize)
		}
		if removed[key] == 0 {
			t.Errorf("%s is one of the %d keys this row's rate counts and the server was never asked to remove it",
				key, deletePoolSize)
		}
		seeded += copied[key]
		cleared += removed[key]
	}
	if want := iterations * deletePoolSize; seeded < want {
		t.Errorf("the cell put %d values back over %d iterations and its row is a rate for %d; a seeding that puts back less than it removes reports bytes it did not move",
			seeded, iterations, want)
	}
	if want := iterations * deletePoolSize; cleared < want {
		t.Errorf("the cell removed %d keys over %d iterations and its row is a rate for %d; a removal that takes part of the pool is the other removal's cost under this one's name",
			cleared, iterations, want)
	}
}

// TestTheSeedGuardFailsACellThatSpendsPastItsDeclaration drives the guard from
// the side that fails.
//
// The guard is what makes the wait a registration declares for these cells a
// claim rather than a number nobody reads back, and a guard that has only been
// run on cells it passes is indistinguishable from one wired shut. So it is
// driven twice, with the same work under a budget that cannot hold it and under
// one that can, and the two outcomes differ.
func TestTheSeedGuardFailsACellThatSpendsPastItsDeclaration(t *testing.T) {
	benchPinTime(t, "5x")
	const spend = 2 * time.Millisecond

	tight := runCell(func(b *testing.B) {
		clock := seedClock{budget: spend / 2}
		for b.Loop() {
			clock.charge(b, func() { time.Sleep(spend) })
		}
	})
	if !tight.failed {
		t.Error("a cell whose seeding cost more than its declared wait was not failed by the guard")
	}

	ample := runCell(func(b *testing.B) {
		clock := seedClock{budget: time.Minute}
		for b.Loop() {
			clock.charge(b, func() { time.Sleep(spend) })
		}
	})
	if ample.failed {
		t.Errorf("a cell whose seeding fitted its declared wait was failed by the guard, and %s", ample.told())
	}
	if ample.result.N == 0 {
		t.Error("a cell whose seeding fitted its declared wait reported no iteration")
	}
}

// TestTheDeleteChecksDoNotDependOnHowFastTheServerAnswers drives one cell
// against a server that is slow to copy, both as a campaign runs it and as the
// checks in this file run it.
//
// The coverage job failed the cell named below in
// TestEveryDeleteCellRunsAgainstAnInProcessServer. That job runs the dev
// module's test binaries several at a time on a small hosted runner that is
// also running the whole container stack. The failure was reproduced off CI by
// starving the test binary of processors, and once [runCell] could read what a
// cell said, what it said was its seed guard: refilling the pool had cost more
// than the hundred milliseconds the registration declares for a cell of this
// size. So that check failed on how busy the runner was, which none of the
// cell's axes is about.
//
// A server that sleeps before every copy is the same condition without the
// race. Against it the campaign's cell has to fail, because its seeding costs
// twice the declaration and the guard is what makes the declaration a claim.
// The run the checks in this file make has to finish, because nothing they
// decide is a duration. The halves differ only in the budget, so the first
// failing and the second passing locates the failure in the budget. Each sleep
// is a quarter of the budget, so one refill sleeps for twice the budget, which
// a clock that ticks as coarsely as Windows' default still reads as past it.
func TestTheDeleteChecksDoNotDependOnHowFastTheServerAnswers(t *testing.T) {
	// One iteration, so the slow half refills the pool twice: once before the
	// loop and once inside it.
	benchPinTime(t, "1x")
	p := deleteParams{ValueLen: deleteSmallValue, Site: deleteSitePrefix}
	perCopy := 2 * deleteSeedBudget(p.ValueLen) / deletePoolSize
	slowCopies := func(_ *server.Peer, cmd string, _ []string) bool {
		if strings.EqualFold(cmd, "COPY") {
			time.Sleep(perCopy)
		}
		// The emulator then carries the copy out, so the pool is there.
		return false
	}

	t.Run(p.Name(), func(t *testing.T) {
		campaign, _ := inProcessInterceptedRedis(t, false, slowCopies)
		if run := runCell(func(b *testing.B) { benchmarkDelete(b, campaign, p, campaignBudgets) }); !run.failed {
			t.Errorf("the cell a campaign runs spent %v on every refill of its pool, twice what its registration declares, "+
				"and nothing failed it, so the declared wait is not held by anything", 2*deleteSeedBudget(p.ValueLen))
		}

		here, _ := inProcessInterceptedRedis(t, false, slowCopies)
		mustRunCell(t, func(b *testing.B) { benchmarkDelete(b, here, p, wiringBudgets) })
	})
}

// TestADeleteCellFailsWhenTheServerNeverHeldItsPool drives the check that
// reads a reply, from the side that fails.
//
// This is the hole this package had. Every other check a cell of Redis deletion makes
// about itself is read from what the server was sent, and a cell whose pool was
// never created sends the same commands as one whose pool was there: COPY
// answers nought without an error when the source is missing, and a batch
// removal discards the count of what it removed. The four cells that remove
// through the batch therefore passed every guard in this file while removing
// nothing, and their rows carried the suite's transfer rates.
//
// So the copy is intercepted and answered as the server answers it when there
// is nothing to copy, and the cell has to fail. The same cell against the same
// server without the interception has to pass, because a check that fails on
// everything decides nothing.
func TestADeleteCellFailsWhenTheServerNeverHeldItsPool(t *testing.T) {
	benchPinTime(t, "20x")
	for _, p := range deleteCells() {
		if p.Site != deleteSiteMany || p.ValueLen != deleteSmallValue {
			continue
		}
		t.Run(p.Name(), func(t *testing.T) {
			honest, _ := inProcessRecordedRedis(t, false)
			if run := runCell(func(b *testing.B) { benchmarkDelete(b, honest, p, wiringBudgets) }); run.failed || run.skipped {
				t.Fatalf("the cell failed or skipped against a server that holds what it wrote, so what follows would decide nothing; %s",
					run.told())
			}

			empty, _ := inProcessInterceptedRedis(t, false, func(peer *server.Peer, cmd string, _ []string) bool {
				if !strings.EqualFold(cmd, "COPY") {
					return false
				}
				// What the server answers a copy whose source is not there,
				// which is nought copied and no error.
				peer.WriteInt(0)
				return true
			})
			if run := runCell(func(b *testing.B) { benchmarkDelete(b, empty, p, wiringBudgets) }); !run.failed {
				t.Error("a cell whose pool the server never held ran to the end and published a rate for bytes that were never there")
			}
		})
	}
}

// inProcessCASCells returns the cells of Redis compare-and-swap whose strategy needs nothing
// deployed.
//
// The other two are the subject of
// [TestTheStrategiesThatNeedSomethingDeployedRefuseToOpen], which is the same
// fact from the other side: what makes them absent here is the refusal that
// makes a cell skip on a server where an operator has not done the deployment.
func inProcessCASCells() []casParams {
	var out []casParams
	for _, p := range casCells() {
		switch p.Mode {
		case redis.CASEnvelope, redis.CASSidecar, redis.CASTransaction:
			out = append(out, p)
		default:
			// The function and native candidates need something an operator
			// deployed, and this server has nothing deployed for either.
		}
	}
	return out
}

// TestEveryPortableStrategyRunsAgainstAnInProcessServer drives the three
// candidates that run on any server, at both contention levels.
//
// It also holds each of them to the axis Redis compare-and-swap exists to price. What criterion 34 is
// about is the cost of keeping a version, so every strategy that can keep one is
// asked for one, and a run that forgot to ask would report an overhead of
// nothing for every candidate but the native one. That table would look like an
// answer: four rows storing nothing beyond the caller's value is the result a
// reader would act on, and no reader could tell it from the truth. So the
// storage overhead is read back from each row, and the three candidates here
// keep a version somewhere, which is what a figure above nothing says they did.
func TestEveryPortableStrategyRunsAgainstAnInProcessServer(t *testing.T) {
	benchPinTime(t, "20x")
	addr := inProcessRedis(t, false)
	census := takeCASCensus(t, addr)
	for _, p := range inProcessCASCells() {
		t.Run(p.Name(), func(t *testing.T) {
			result := mustRunCell(t, func(b *testing.B) { benchmarkCAS(b, addr, p, census, wiringBudgets) })
			// The criterion's own figure, read back from the row. A strategy
			// that waited for the server no times did not perform a
			// compare-and-swap, and a cell reporting nought round trips would
			// be the best row in the table.
			swap, whole := result.Extra["swap-rt/op"], result.Extra["rmw-rt/op"]
			if swap <= 0 {
				t.Errorf("the cell reports %v round trips an operation for the swap, and a swap costs at least one", swap)
			}
			// The two columns are the finding this split was made for: the
			// criterion asks for the strategy's round trips and the cell's
			// operation is a read and then a swap, so a row whose two figures
			// were the same would be publishing the read as part of the
			// strategy's cost under the name of the criterion.
			if whole <= swap {
				t.Errorf("the cell reports %v round trips an operation for its whole read-modify-write and %v for the swap; the read "+
					"is a wait on the server and belongs in the first figure and not in the second", whole, swap)
			}
			if overhead := result.Extra["overhead-B/value"]; overhead <= 0 {
				t.Errorf("the %s strategy reports %v bytes of overhead a value; it keeps a version, in the value or in a key beside it, and a row saying it keeps nothing is a row the version was never asked for",
					p.Mode, overhead)
			}
		})
	}
}

// TestTheCASChecksDoNotDependOnHowFastTheServerAnswers drives one cell of
// Redis compare-and-swap against a server that is slow to answer the probe a store opens
// with, both as a campaign runs it and as the checks in this file run it.
//
// TestEveryPortableStrategyRunsAgainstAnInProcessServer held these cells to the
// harness's setup guard, whose budget is the share of the cell budget a setup
// the iteration ramp repeats may take against the pinned server. On one starved
// processor it failed on the guard in run after run, at setups of up to a few
// times the budget, while nothing the test decides is a duration: an open, five
// writes and a read, against an emulator in the same process, cost what the
// runner lets them cost.
//
// The probe is the slow part here because every strategy's open sends it and
// the loop never does, so the setup is slow and nothing else is. Each answer
// waits more than the whole budget, so one setup is past it on any clock. The
// cell a campaign runs has to fail, and on the guard, because the guard is what
// makes the budget a claim; the run the checks in this file make has to finish.
func TestTheCASChecksDoNotDependOnHowFastTheServerAnswers(t *testing.T) {
	// One iteration, so the ramp runs the setup once.
	benchPinTime(t, "1x")
	p := casParams{Mode: redis.CASEnvelope, Contention: casUncontended}
	census := takeCASCensus(t, inProcessRedis(t, false))
	slowProbe := func(_ *server.Peer, cmd string, args []string) bool {
		if strings.EqualFold(cmd, "CONFIG") && slices.ContainsFunc(args, func(arg string) bool {
			return strings.EqualFold(arg, settingMaxmemory)
		}) {
			time.Sleep(harness.SetupBudget + harness.SetupBudget/4)
		}
		// The emulator then answers it, so the store opens.
		return false
	}

	t.Run(p.Name(), func(t *testing.T) {
		campaign, _ := inProcessInterceptedRedis(t, false, slowProbe)
		run := runCell(func(b *testing.B) { benchmarkCAS(b, campaign, p, census, campaignBudgets) })
		switch {
		case !run.failed:
			t.Errorf("the cell a campaign runs spent more than the %v the setup guard allows on one setup, and nothing failed it, "+
				"so the guard holds nothing", harness.SetupBudget)
		case !strings.Contains(run.said, "the setup of"):
			t.Errorf("the cell a campaign runs failed, and not on the setup guard; %s", run.told())
		case !strings.Contains(run.said, "the setup of "+p.Name()+" took"):
			// The framework names no benchmark a test runs, so this is the
			// cell's own name or none at all.
			t.Errorf("the setup guard failed the cell without naming it; %s", run.told())
		}

		here, _ := inProcessInterceptedRedis(t, false, slowProbe)
		mustRunCell(t, func(b *testing.B) { benchmarkCAS(b, here, p, census, wiringBudgets) })
	})
}

// TestEveryPortableStrategyOpensTheStoreItIsNamedFor decides two axes at the
// seam rather than in the figure.
//
// The first is the strategy, which is what Redis compare-and-swap compares and what every row
// of it is named by. A cell chooses its strategy in one place, the options it
// opens with, and nothing downstream of that reads the choice back: five cells
// that all opened the same store would run, seed, swap, sweep and report, and
// publish five rows of one strategy wearing five names. The store says which it
// is, because the driver's compare-and-swap interface carries the mode, so the
// cell's name is held to it here.
//
// The coarse form of that error is caught elsewhere and only by accident. A run
// in which every cell opened one strategy is noticed when that strategy is one
// the two deployment-dependent candidates were supposed to refuse, because they
// stop refusing; so what was held was the strategy of the two cells that never
// run on a server with nothing deployed, and not the three that do. This is the
// check for the three that do.
//
// The second is the version. The driver publishes what a strategy can do as the
// Go type it hands back: a mode that keeps no version has no version methods at
// all rather than methods that always fail, which is what makes a caller's type
// assertion the truth. So a cell that asked for a version is holding a store
// that has one, and a cell that did not is holding the shape that compares
// values. Reading the shape says which of the two this suite is measuring
// without waiting for a byte to be stored, and it is the same question the row's
// overhead answers from the other end.
func TestEveryPortableStrategyOpensTheStoreItIsNamedFor(t *testing.T) {
	addr := inProcessRedis(t, false)
	for _, p := range inProcessCASCells() {
		t.Run(p.Name(), func(t *testing.T) {
			store, err := redis.OpenCAS(t.Context(), benchConfig(addr), p.Options()...)
			if err != nil {
				t.Fatalf("opening the %s strategy: %v", p.Mode, err)
			}
			t.Cleanup(func() {
				if err := store.Close(); err != nil {
					t.Errorf("closing the store: %v", err)
				}
			})
			if got := store.Mode(); got != p.Mode {
				t.Errorf("this cell is named for the %s strategy and the store it opened is the %s one, so its row would carry one strategy's name and another's cost",
					p.Mode, got)
			}
			if _, ok := store.(iqkvs.VersionedReader); !ok {
				t.Errorf("the %s strategy opened a store with no version to read; every candidate but the native one can keep one, and this suite prices what keeping it costs",
					p.Mode)
			}
		})
	}
}

// TestTheCensusNamesTheStrategiesThisServerCannotRun drives the statement the
// artefact was missing, from both sides.
//
// The campaign published three of criterion 34's five candidates and said nothing
// about the other two, because a strategy that will not open makes its cell skip
// and a skipped benchmark prints nothing a campaign keeps. The cells that do run
// now print the census, so what this decides is that the census names the
// strategies this server cannot run and that the rendering names them too.
//
// The emulator is the server for it because it has nothing deployed for either
// of the two, which is the same state the pinned server was in: the function
// candidate needs its library loaded and the native one needs a server whose own
// documentation of SET names the comparing modifier.
func TestTheCensusNamesTheStrategiesThisServerCannotRun(t *testing.T) {
	census := takeCASCensus(t, inProcessRedis(t, false))
	if !census.taken {
		t.Fatal("the census was not taken, so every cell of the run would say it does not know what the table covers")
	}
	refused := map[redis.CASMode]bool{}
	for _, refusal := range census.refused {
		refused[refusal.Mode] = true
		if refusal.Reason == "" {
			t.Errorf("the census records that %s did not run and says nothing about why, which is the half an operator acts on",
				refusal.Mode)
		}
	}
	for _, mode := range []redis.CASMode{redis.CASFunction, redis.CASNative} {
		if !refused[mode] {
			t.Errorf("the census does not record %s as unable to run against a server with nothing deployed for it", mode)
		}
	}

	said := strings.ToLower(strings.Join(census.NotMeasured(), " "))
	for _, mode := range []redis.CASMode{redis.CASFunction, redis.CASNative} {
		if !strings.Contains(said, mode.String()) {
			t.Errorf("what a cell of this run prints does not name %s, and that strategy has no row in the table the run publishes: %q",
				mode, said)
		}
	}
	for _, mode := range []redis.CASMode{redis.CASEnvelope, redis.CASSidecar, redis.CASTransaction} {
		if strings.Contains(said, "the "+mode.String()+" strategy did not run") {
			t.Errorf("what a cell of this run prints says %s did not run, and it has a row in the table: %q", mode, said)
		}
	}
}

// TestTheCensusOfAServerThatRunsEverythingClaimsNoGap is the other side of the
// same statement.
//
// A note that named a missing strategy on a server which ran all five would be
// the mistake this suite already made in the other direction, where the cells
// printed two omissions that were not the two that were missing. So a census
// with nothing refused says so.
func TestTheCensusOfAServerThatRunsEverythingClaimsNoGap(t *testing.T) {
	said := casCensus{taken: true}.NotMeasured()
	if len(said) != 1 {
		t.Fatalf("a census with nothing refused prints %d lines and one is the count of what the table covers: %q", len(said), said)
	}
	if strings.Contains(said[0], "did not run") {
		t.Errorf("a census with nothing refused says a strategy did not run: %q", said[0])
	}
	if !strings.Contains(said[0], strconv.Itoa(len(redis.CASModes()))) {
		t.Errorf("the line a cell prints does not say how many strategies criterion 34 names: %q", said[0])
	}
}

// TestTheContentionGuardDecidesBothSidesOfItsAxis drives casCheckContention from
// the side that fails as well as from the side that passes.
//
// The guard is what makes the contention in a row's name a claim about what the
// run did rather than a parameter nobody reads back, and until this it was the
// one check in these suites that nothing could see. Two things hid it. The cells
// of Redis compare-and-swap count their iterations with b.N, so a failure they report after the
// framework's first calibration iteration is discarded with the benchmark's
// output and the run still reports the count it reached; and the loop those
// cells are driven at here is shorter than the floor the guard speaks above, so
// its condition was never even reached. [runCell] closes the first. This closes
// the second, by handing the guard the counts a cell would hand it at a loop past
// that floor.
//
// It is driven with counts rather than by contending, because contention is a
// race. A cell at fifty per cent against an in-process server refuses on some
// runs and not on others, so a check that ran one and insisted on a refusal
// would fail this package on the runs where nobody lost the race, and a check
// that did not insist would be the check that is missing. What can be decided
// without a race is that the guard reads the counts the way its rows are named,
// and that is what this decides.
//
// The floor is driven too, in the last case, because it is why the cells above
// pass without ever reaching the guard: below it a run may refuse nothing by
// luck at any contention, so the guard says nothing, and a reader of those cells
// should know that their contention is held by this and not by them.
func TestTheContentionGuardDecidesBothSidesOfItsAxis(t *testing.T) {
	// Past the guard's own floor, which is the number of operations below which
	// it declines to speak.
	benchPinTime(t, "100x")
	for _, c := range []struct {
		name     string
		p        casParams
		refused  int64
		wantFail bool
	}{
		{
			name:     "a contended cell in which nothing was refused",
			p:        casParams{Mode: redis.CASEnvelope, Contention: casContended},
			wantFail: true,
		},
		{
			name:    "a contended cell in which something was refused",
			p:       casParams{Mode: redis.CASEnvelope, Contention: casContended},
			refused: 1,
		},
		{
			name:     "an uncontended cell in which something was refused",
			p:        casParams{Mode: redis.CASEnvelope, Contention: casUncontended},
			refused:  1,
			wantFail: true,
		},
		{
			name: "an uncontended cell in which nothing was refused",
			p:    casParams{Mode: redis.CASEnvelope, Contention: casUncontended},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			run := runCell(func(b *testing.B) {
				for b.Loop() {
				}
				casCheckContention(b, c.p, c.refused)
			})
			switch {
			case c.wantFail && !run.failed:
				t.Errorf("the guard passed a cell named for %d per cent contention in which %d attempts were refused, so the contention in a row's name is decided by nothing",
					c.p.Contention, c.refused)
			case !c.wantFail && run.failed:
				t.Errorf("the guard failed a cell named for %d per cent contention in which %d attempts were refused, which is what that cell is supposed to look like; %s",
					c.p.Contention, c.refused, run.told())
			}
		})
	}

	t.Run("a contended cell below the floor, in which nothing was refused", func(t *testing.T) {
		benchPinTime(t, "20x")
		run := runCell(func(b *testing.B) {
			for b.Loop() {
			}
			casCheckContention(b, casParams{Mode: redis.CASEnvelope, Contention: casContended}, 0)
		})
		if run.failed {
			t.Errorf("the guard failed a run too short to conclude anything from, and a run that refuses nothing over a handful of operations is a run that was lucky; %s",
				run.told())
		}
	})
}

// TestTheStrategiesThatNeedSomethingDeployedRefuseToOpen decides the refusal a
// cell of this suite turns into a skip.
//
// The function candidate needs its library loaded and the native candidate needs
// a server whose own documentation of SET names the comparing modifier, and this
// server has neither. What the cell does with that is record the strategy as
// untested on this server rather than failing a run over somebody else's
// deployment, and it may only do that because the refusal is recognisable. This
// is what says it is: unsupported rather than any other class.
func TestTheStrategiesThatNeedSomethingDeployedRefuseToOpen(t *testing.T) {
	addr := inProcessRedis(t, false)
	for _, mode := range []redis.CASMode{redis.CASFunction, redis.CASNative} {
		t.Run(mode.String(), func(t *testing.T) {
			p := casParams{Mode: mode}
			store, err := redis.OpenCAS(t.Context(), benchConfig(addr), p.Options()...)
			if err == nil {
				if err := store.Close(); err != nil {
					t.Errorf("closing the store: %v", err)
				}
				t.Fatalf("the %s strategy opened against a server that has nothing deployed for it", mode)
			}
			if !isUnsupported(err) {
				t.Errorf("the %s strategy refused with %v, which a cell cannot tell from a real failure", mode, err)
			}
		})
	}
}

// isUnsupported reports whether an error is the class a cell turns into a skip,
// which is the same question casOpen and watchOpen ask.
func isUnsupported(err error) bool { return errors.Is(err, iqkvs.ErrUnsupported) }

// TestTheWatchCellsRunAgainstANotifyingServer drives both feed cells end to end.
//
// The subscription handshake, the ground truth carried in the keys, the
// separation of this driver's dropped events from the changes nobody was told
// about and the bounded drain are all apparatus of these cells rather than of
// the driver, and none of it is decided by reading a cell list.
//
// The two tracking cells are not driven here and cannot be. Their source is the
// server telling a connection that something it cached is no longer good, which
// needs a server that speaks RESP3 and keeps a tracking registration, and the
// emulator in this process has neither: a store asking for the client-side
// cache does not open against it. What holds those two cells is
// TestTheTrackingEvidenceDecidesBothSidesOfItsAxis, which drives their guard
// from both sides with no server at all, and a run against the stack, where
// removing the cache from the reader fails the cell that is named for it.
func TestTheWatchCellsRunAgainstANotifyingServer(t *testing.T) {
	benchPinTime(t, "50x")
	addr := inProcessRedis(t, true)
	for _, p := range watchCells() {
		if p.Source != watchFeed {
			continue
		}
		t.Run(p.Name(), func(t *testing.T) {
			result := mustRunCell(t, func(b *testing.B) { benchmarkWatchFeed(b, addr, p, wiringBudgets) })
			if delivered := result.Extra["delivered/pub"]; delivered <= 0 {
				t.Errorf("the cell reports %v of its changes delivered, so the ground truth did not come back through the server", delivered)
			}
			// Every published change is delivered, dropped by this driver's
			// ring, or lost with nobody told, and the three are reported apart
			// so that the one this library is answerable for can be read on its
			// own. They have to come to all of them: a share that did not add
			// up would mean a change had been counted twice or not at all, and
			// on a run where the drain caught everything the third is nought
			// and the check is the same check.
			shares := result.Extra["delivered/pub"] + result.Extra["ring-dropped/pub"] + result.Extra["backend-lost/pub"]
			if shares < 0.999 || shares > 1.001 {
				t.Errorf("the delivered, dropped and lost shares come to %v of what was published, and every change is one of the three", shares)
			}
			// The condition in the name is the axis, and the only thing that
			// makes it true is the buffer the cell subscribed with. A cell named
			// for a consumer that falls behind and subscribed with the buffer of
			// the one that keeps up loses nothing to the ring, and the row it
			// publishes is the other condition's row wearing this one's name.
			dropped := result.Extra["ring-dropped/pub"]
			switch p.Condition {
			case watchFallsBehind:
				if dropped <= 0 {
					t.Errorf("this cell is named for a consumer that falls behind and lost %v of what it published to this driver's ring; a consumer slower than the rate of change overruns the buffer it subscribed with, and one that lost nothing subscribed with the buffer of the cell next door",
						dropped)
				}
			case watchKeepsUp:
				if dropped > 0 {
					t.Errorf("this cell is named for a consumer that keeps up and lost %v of what it published to this driver's ring, so what it measured was a consumer falling behind",
						dropped)
				}
			}
		})
	}
}

// TestTheWatchChecksDoNotDependOnHowFastTheServerAnswers drives one feed cell
// of Redis watch delivery against servers whose notifications are late, both as a campaign
// runs it and as the checks in this file run it.
//
// A campaign holds a feed cell to two figures about the pinned server beside
// the setup guard. Its subscription has a bound to deliver anything at all, past
// which the server is taken to publish nothing, and the changes still in flight
// when the loop ends have the drain the registration declares, past which they
// are counted as lost. Against the in-process server, which publishes every
// write, neither is a claim about anything, and on a busy runner both measure
// the runner. The bound failed TestTheWatchCellsRunAgainstANotifyingServer on
// a starved processor, and a drain that ended before the changes arrived would
// fail it as well, because it reads what the cell delivered and dropped.
//
// So each is driven twice. For the campaign's half the notifications are held
// back until the cell has finished, which no wall clock can reach; for the
// checks' half they are held back past the campaign's figure and then let go.
// The campaign's cell has to fail on the bound and count what came after the
// drain as lost, and the checks' run has to finish with every change delivered.
func TestTheWatchChecksDoNotDependOnHowFastTheServerAnswers(t *testing.T) {
	benchPinTime(t, "50x")
	p := watchParams{Source: watchFeed, Condition: watchKeepsUp}
	isReady := func(key string) bool { return strings.HasSuffix(key, "ready") }
	isChange := func(key string) bool { return !isReady(key) }

	t.Run("a subscription that is slow to deliver anything", func(t *testing.T) {
		campaign := inProcessGatedRedis(t, func(string) bool { return true })
		run := runCell(func(b *testing.B) { benchmarkWatchFeed(b, campaign.addr, p, campaignBudgets) })
		campaign.release()
		switch {
		case !run.failed:
			t.Errorf("the cell a campaign runs opened a subscription that delivered nothing in %v, and nothing failed it", watchReadyBound)
		case !strings.Contains(run.said, "delivered nothing within"):
			t.Errorf("the cell a campaign runs failed, and not on the bound its subscription is given; %s", run.told())
		}

		here := inProcessLateRedis(t, holdFirst(isReady, watchReadyBound+watchReadyBound/4))
		result := mustRunCell(t, func(b *testing.B) { benchmarkWatchFeed(b, here, p, wiringBudgets) })
		if delivered := result.Extra["delivered/pub"]; delivered != 1 {
			t.Errorf("the cell delivered %v of what it published from a server that publishes every write", delivered)
		}
	})

	t.Run("changes that arrive after the campaign's drain", func(t *testing.T) {
		here := inProcessLateRedis(t, holdFirst(isChange, 2*watchDrain))
		result := mustRunCell(t, func(b *testing.B) { benchmarkWatchFeed(b, here, p, wiringBudgets) })
		if delivered := result.Extra["delivered/pub"]; delivered != 1 {
			t.Errorf("the cell delivered %v of what it published from a server that publishes every write, "+
				"so the run that holds no budget stopped waiting before the changes arrived", delivered)
		}

		// This half has to get past its setup, and the cell a campaign runs is
		// held there to the setup guard and to the subscription's bound, which a
		// busy runner can make it miss before the drain this is about has begun.
		// Such a run decides nothing here and is taken again, and a runner busy
		// enough to make every one of them miss says so rather than failing.
		const attempts = 3
		var run cellRun
		for attempt := 1; ; attempt++ {
			campaign := inProcessGatedRedis(t, isChange)
			run = runCell(func(b *testing.B) { benchmarkWatchFeed(b, campaign.addr, p, campaignBudgets) })
			campaign.release()
			if !run.failed || !failedInItsSetup(run) {
				break
			}
			if attempt == attempts {
				t.Skipf("the cell a campaign runs missed a figure of its setup on each of %d runs, so none of them reached the drain; %s",
					attempts, run.told())
			}
		}
		if run.failed {
			t.Fatalf("the cell a campaign runs failed, and a change that arrives late is a loss it reports rather than a failure; %s",
				run.told())
		}
		if lost := run.result.Extra["backend-lost/pub"]; lost != 1 {
			t.Errorf("the cell a campaign runs counted %v of its changes as lost when none arrived before its drain ended, "+
				"so the drain its registration declares is not what decides the loss", lost)
		}
	})
}

// failedInItsSetup reports whether a feed cell a campaign ran failed on one of
// the figures its setup is held to, the harness's guard or the bound on its
// subscription delivering anything, rather than on anything after it.
func failedInItsSetup(run cellRun) bool {
	return run.failed && (strings.Contains(run.said, "the setup of") || strings.Contains(run.said, "delivered nothing within"))
}

// TestAFallingBehindConsumerOverrunsItsBufferHoweverSlowlyChangesArrive drives
// the feed cell named for a consumer that falls behind against a server that
// hands the changes over more slowly than they are made.
//
// The consumer's slow phase is paced against the publisher, from the instants in
// the keys, and what overruns its buffer is the rate the changes reach it. On a
// busy runner the two came apart: the changes arrived more slowly than the
// consumer slept between them, the ring dropped nothing, and
// TestTheWatchCellsRunAgainstANotifyingServer failed the cell as one that kept
// up. A server that publishes each change a while after the last is the same
// condition without the race, since the publisher's own pace is untouched and
// only the arrivals are slow. Each change waits far longer than the consumer
// sleeps for one, so the pace alone never overruns the ring here, and the cell
// has to fall behind anyway.
func TestAFallingBehindConsumerOverrunsItsBufferHoweverSlowlyChangesArrive(t *testing.T) {
	benchPinTime(t, "50x")
	p := watchParams{Source: watchFeed, Condition: watchFallsBehind}
	const gap = 5 * time.Millisecond
	addr := inProcessLateRedis(t, func(key string) {
		if !strings.HasSuffix(key, "ready") {
			time.Sleep(gap)
		}
	})
	result := mustRunCell(t, func(b *testing.B) { benchmarkWatchFeed(b, addr, p, wiringBudgets) })
	if dropped := result.Extra["ring-dropped/pub"]; dropped <= 0 {
		t.Errorf("this cell is named for a consumer that falls behind and lost %v of what it published to this driver's ring, "+
			"against a server that hands the changes over more slowly than the consumer sleeps between them", dropped)
	}
	if delivered := result.Extra["delivered/pub"]; delivered <= 0 {
		t.Errorf("the cell reports %v of its changes delivered, so the ground truth did not come back through the server", delivered)
	}
}

// gatedRedis is a notifying server that holds back the notifications a test
// chooses until the test lets them go.
type gatedRedis struct {
	// addr is where it listens.
	addr string
	// release lets every held notification go, and may be called more than
	// once.
	release func()
}

// inProcessGatedRedis starts a notifying server that holds back every
// notification whose key held chooses, and every one behind it, until release.
//
// It is the late server with no wall clock in it, which is what lets a check
// say that a campaign's cell gave up rather than that it happened to. The gate
// is also let go when the test ends, before the server's own cleanup waits for
// its publishing goroutine, which would otherwise be waiting on the gate.
func inProcessGatedRedis(tb testing.TB, held func(key string) bool) gatedRedis {
	tb.Helper()
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	addr := inProcessLateRedis(tb, func(key string) {
		if held(key) {
			<-gate
		}
	})
	tb.Cleanup(release)
	return gatedRedis{addr: addr, release: release}
}

// holdFirst returns a late that holds back the first notification whose key
// matches for d, and with it every notification behind it.
//
// The record of having held one is not guarded, because the server's publishing
// goroutine is the only caller.
func holdFirst(match func(key string) bool, d time.Duration) func(key string) {
	held := false
	return func(key string) {
		if !held && match(key) {
			held = true
			time.Sleep(d)
		}
	}
}

// TestTheTrackingEvidenceDecidesBothSidesOfItsAxis drives the guard the
// tracking cells had no version of.
//
// Removing the client-side cache from the reader left the cell green and still
// publishing its staleness figure, because the loop reads until the answer is
// the new one and a reader with nothing cached gets the new one on its first
// read. The figure was then a read of a server under the name of an
// invalidation, and no reader of the row could tell. What separates the two is
// whether any read was answered with the value this connection held before the
// write, and the guard is driven here from both sides for each condition,
// because a guard that fires on everything decides as little as one that fires
// on nothing.
func TestTheTrackingEvidenceDecidesBothSidesOfItsAxis(t *testing.T) {
	for _, c := range []struct {
		name         string
		condition    string
		fromTheCache int
		observed     int
		wantErr      bool
	}{
		{"a cached cell whose reads came from the cache", watchCached, 12, 20, false},
		{"a cached cell with no cache in its path", watchCached, 0, 20, true},
		{"an uncached cell that was told nothing", watchUncached, 0, 20, false},
		{"an uncached cell whose key was cached after all", watchUncached, 3, 20, true},
		{"a cell whose loop the framework ran none of", watchCached, 0, 0, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := watchTrackingEvidence(watchParams{Source: watchTracking, Condition: c.condition}, c.fromTheCache, c.observed)
			if c.wantErr && err == nil {
				t.Error("the cell was accepted, and a row it published could not be told from the one it is named for")
			}
			if !c.wantErr && err != nil {
				t.Errorf("the cell was refused as %q, and it measured what its name says", err)
			}
		})
	}
}

// TestTheTwoTrackingCellsReportDifferentFigures decides that the two conditions
// are not published under one name.
//
// One times how long this connection went on answering with what it had, and
// the other times the read a caller has to make because nothing was delivered.
// They are different quantities, and a column carrying both would be the error
// this suite exists to be careful about.
func TestTheTwoTrackingCellsReportDifferentFigures(t *testing.T) {
	cached := watchTrackingMetric(watchParams{Source: watchTracking, Condition: watchCached})
	uncached := watchTrackingMetric(watchParams{Source: watchTracking, Condition: watchUncached})
	if cached == uncached {
		t.Errorf("both tracking cells report their figure as %q, and one is a staleness window while the other is a read", cached)
	}
	for _, note := range []string{
		watchTrackingNote(watchParams{Source: watchTracking, Condition: watchUncached}),
	} {
		if !strings.Contains(note, "never read") {
			t.Errorf("the cell criterion 39 turns on does not say what it is about: %q", note)
		}
	}
}

// TestAWatchCellRefusesAServerThatPublishesNothing decides the other half of
// that cell's behaviour.
//
// A watching store is refused where the probe found no notification setting,
// because the capability is the server's rather than this driver's. The cell
// turns that into a skip naming the setting, and it may only do so because the
// refusal is the unsupported class; a server whose configuration says nothing is
// what this drives it with.
func TestAWatchCellRefusesAServerThatPublishesNothing(t *testing.T) {
	addr := inProcessRedis(t, false)
	store, err := redis.OpenWatching(t.Context(), benchConfig(addr))
	if err == nil {
		if err := store.Close(); err != nil {
			t.Errorf("closing the store: %v", err)
		}
		t.Fatal("a watching store opened against a server that publishes no keyspace notification")
	}
	if !isUnsupported(err) {
		t.Errorf("the refusal was %v, which a cell cannot tell from a real failure", err)
	}
}

// TestTheGroundTruthSurvivesTheServer decides the one thing a watch cell's
// latency rests on.
//
// The instant a change was published travels in the key, so a key that came back
// from the server has to yield the instant that went in. A key from somewhere
// else has to yield nothing, because counting one would put an event this cell
// did not publish into a figure about the ones it did.
func TestTheGroundTruthSurvivesTheServer(t *testing.T) {
	const prefix = "iqkvs-bench/watch/1/cell/"
	at := time.Now()
	key := watchKey(prefix, 7)
	got, ok := watchPublishedAt(prefix, key)
	if !ok {
		t.Fatalf("the publish instant could not be read back out of %q", key)
	}
	if delta := got.Sub(at); delta < 0 || delta > time.Second {
		t.Errorf("the instant read back out of %q is %v from the one that went in", key, delta)
	}
	for _, foreign := range []string{prefix + "ready", prefix + "not-a-time-0", "somebody-elses-key"} {
		if _, ok := watchPublishedAt(prefix, foreign); ok {
			t.Errorf("a publish instant was read out of %q, which this cell did not publish", foreign)
		}
	}
}
