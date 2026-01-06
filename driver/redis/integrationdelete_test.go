package redis

import (
	"bytes"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs/kvtest"
)

// deferringHashFields is how many fields the barrier value of the delete table
// carries.
//
// It is past hash-max-listpack-entries on every server the stack pins, which is
// what turns the hash into a hash table and gives it a free effort large enough
// for the server to hand the freeing over. A count that left it a listpack
// would be a barrier that never fired, so the table reads the encoding back
// rather than trusting this number.
const deferringHashFields = 4096

// lazyFreedObjectsField is the INFO memory line counting what a server has
// freed off the thread that answered the command.
//
// It is a lifetime count rather than a gauge, so a removal that deferred a free
// moves it and one that did not leaves it alone, which is the only reading from
// outside a server that tells the two apart.
const lazyFreedObjectsField = "lazyfreed_objects"

// lazyFreePendingField is the INFO memory line counting what the server has
// queued for the background thread and not yet freed.
//
// The table waits on it because the count of freed objects is written by the
// thread doing the freeing rather than by the one that answered, so a reading
// taken the instant a reply arrives is a reading taken too early. A queue that
// has drained is what says every free this row provoked has been counted.
const lazyFreePendingField = "lazyfree_pending_objects"

// lazyFreeSettings are the server settings deciding whether a free may be
// deferred at all, read so that a failure says what the server was configured
// to do rather than only what it did.
const lazyFreeSettings = "lazyfree-*"

// lazyFreeDrainWait bounds how long a row waits for the background thread.
//
// It is generous rather than tight because it is only reached when the barrier
// never fires, which is a failing row, and because a row that gave up early on
// a busy shared server would report a defect in this repository that belonged
// to the machine.
const lazyFreeDrainWait = 5 * time.Second

// TestIntegrationUnlinkDefersNoValueThisDriverWrites pins the premise decision
// point criterion 37 rests on, which is not the premise it was written from.
//
// UNLINK is documented as handing the freeing of a value to a background
// thread, and that is true only of an object whose free effort exceeds the
// server's threshold. A string's free effort is one however long the string is,
// and every value this driver writes is a string, so on these servers both
// commands free in the thread that answered and a caller has nothing to choose
// between them. Twelve places in this repository said otherwise before this
// table was written, which is why the claim is now held against a server rather
// than against the command documentation.
//
// Each row removes a value this driver wrote, with each of the two commands,
// and then removes an aggregate written through the escape hatch. The aggregate
// is the barrier and the control at once: it is a value the server does defer,
// it is queued behind the removal under test, and the row waits for the queue to
// drain before it reads. So the count of deferred frees must move by exactly
// one. Two would mean the value this driver wrote was deferred as well, which is
// the claim failing; none would mean the server defers nothing at all, which is
// the row losing its ability to fail, and that is reported rather than passed
// over.
//
// A future Redis that lowers its threshold far enough to defer a string fails
// here, and that is the intent. The sentence in deleteCommand, in
// Config.BlockingDelete, in WithBlockingDelete, in the package documentation, in
// the mapping document beside this package and in the delete benchmark would all
// have to change with it.
func TestIntegrationUnlinkDefersNoValueThisDriverWrites(t *testing.T) {
	for _, server := range integrationServers(t) {
		t.Run(server.name, func(t *testing.T) {
			row := kvtest.UniquePrefix(t)
			// One store for reading the server and writing the barrier, and one
			// per row for the removal, because the command a removal sends is a
			// property of the store's configuration rather than of the call.
			reader, err := Open(t.Context(), integrationConfig(server.addr))
			if err != nil {
				t.Fatalf("opening a store against %s: %v", server.name, err)
			}
			t.Cleanup(func() { _ = reader.Close() })
			client := reader.Client()
			logLazyFreeSettings(t, server, client)

			for _, command := range []struct {
				// name is the command the row is about, and the configuration
				// below is what selects it: a row that named one command and
				// sent the other is the defect deletecommand_test.go catches.
				name     string
				blocking bool
			}{
				{name: "UNLINK"},
				{name: "DEL", blocking: true},
			} {
				t.Run(command.name, func(t *testing.T) {
					var opts []Option
					if command.blocking {
						opts = append(opts, WithBlockingDelete())
					}
					removing, err := Open(t.Context(), integrationConfig(server.addr), opts...)
					if err != nil {
						t.Fatalf("opening a store that removes with %s against %s: %v", command.name, server.name, err)
					}
					t.Cleanup(func() { _ = removing.Close() })

					key := row + "string-" + command.name
					// The size is Redis deletion's large one, because the claim being
					// pinned is that the freeing does not follow the size and a
					// small value would leave a reader wondering whether a
					// larger one behaved differently.
					if err := removing.Set(t.Context(), key, bytes.Repeat([]byte("v"), largeValueBytes)); err != nil {
						t.Fatalf("writing the value to be removed: %v", err)
					}
					barrier := row + "aggregate-" + command.name
					encoding := writeDeferrableAggregate(t, server, client, barrier)

					before := lazyFreedObjects(t, client)
					if err := removing.Delete(t.Context(), key); err != nil {
						t.Fatalf("removing the value this driver wrote: %v", err)
					}
					// Queued behind the removal under test, and always UNLINK:
					// a server that frees on DEL in the answering thread would
					// give this row no barrier to wait on.
					if err := client.Do(t.Context(), client.B().Unlink().Key(barrier).Build()).Error(); err != nil {
						t.Fatalf("removing the barrier through the escape hatch: %v", err)
					}

					deferred := waitForDeferredFrees(t, client, before)
					switch {
					case deferred == 0:
						t.Errorf("%s on %s deferred nothing at all, including a %s of %d fields the server is expected to hand to its background thread, so this row could not have failed whatever the removal did and the claim it exists to pin is unread against this server",
							command.name, server.name, encoding, deferringHashFields)
					case deferred > 1:
						t.Errorf("%s removed a value this driver wrote from %s and the server's %s moved by %d rather than by the one the barrier accounts for, so on this server the freeing of a string is handed to another thread and the documentation's claim that the two commands do the same work for the values written here no longer holds; a second explanation is that something else on this shared server deferred a free during the row, and re-running it says which",
							command.name, server.name, lazyFreedObjectsField, deferred)
					}
				})
			}

			// The count the sweep reports is not judged here, because this
			// table removes what it wrote as the thing it is measuring, so a
			// row of it legitimately ends with nothing left to sweep.
			integrationSweep(t, server, row)
		})
	}
}

// writeDeferrableAggregate writes the barrier and reports the encoding the
// server gave it.
//
// It goes through the escape hatch because no call of this driver creates a key
// of another type, which is the whole reason the rows above read as they do. The
// encoding is read back rather than assumed: the field count that leaves a hash
// past its listpack is a server setting an operator can raise, and a barrier
// still encoded as a listpack has a free effort of one and would never be
// deferred whatever the threshold was.
func writeDeferrableAggregate(tb testing.TB, server integrationServer, client rueidis.Client, key string) string {
	tb.Helper()
	fields := make([]string, 0, deferringHashFields*2)
	for i := range deferringHashFields {
		fields = append(fields, "f"+strconv.Itoa(i), strconv.Itoa(i))
	}
	if err := client.Do(tb.Context(),
		client.B().Arbitrary("HSET").Keys(key).Args(fields...).Build()).Error(); err != nil {
		tb.Fatalf("writing the barrier through the escape hatch: %v", err)
	}
	encoding, err := client.Do(tb.Context(), client.B().ObjectEncoding().Key(key).Build()).ToString()
	if err != nil {
		tb.Fatalf("reading the barrier's encoding: %v", err)
	}
	if encoding == "listpack" || encoding == "ziplist" {
		tb.Fatalf("the barrier is encoded as %s on %s, so its free effort is one and the server would never defer it; this server's hash-max-listpack-entries is at or above %d and the barrier needs more fields than that",
			encoding, server.name, deferringHashFields)
	}
	return encoding
}

// waitForDeferredFrees returns how far the server's count of deferred frees
// moved from before, once the queue behind it has drained.
//
// It waits because the count is written by the thread that does the freeing
// rather than by the one that answered the command, so a reading taken the
// instant a reply arrives is taken too early and would report that nothing was
// deferred whatever the server did. A drained queue and a count that has moved
// is what says the barrier has been freed and everything queued before it with
// it. The wait ends on the bound as well, so that a server which defers nothing
// reports that rather than hanging.
func waitForDeferredFrees(tb testing.TB, client rueidis.Client, before int64) int64 {
	tb.Helper()
	deadline := time.Now().Add(lazyFreeDrainWait)
	for {
		freed := lazyFreedObjects(tb, client)
		if freed > before && infoCount(tb, client, lazyFreePendingField) == 0 {
			return freed - before
		}
		if time.Now().After(deadline) {
			return freed - before
		}
		time.Sleep(time.Millisecond)
	}
}

// lazyFreedObjects reads the server's lifetime count of objects freed off the
// thread that answered.
func lazyFreedObjects(tb testing.TB, client rueidis.Client) int64 {
	tb.Helper()
	return infoCount(tb, client, lazyFreedObjectsField)
}

// infoCount reads one numeric field of INFO memory.
//
// A server with no such field is a failure rather than a skip: this table's only
// reading is those counters, and a run that could not take them would report
// success while deciding nothing, which is what the integration file beside it
// was written to stop.
func infoCount(tb testing.TB, client rueidis.Client, field string) int64 {
	tb.Helper()
	info, err := client.Do(tb.Context(), client.B().Info().Section("memory").Build()).ToString()
	if err != nil {
		tb.Fatalf("reading INFO memory: %v", err)
	}
	for line := range strings.SplitSeq(info, "\n") {
		name, value, found := strings.Cut(strings.TrimSpace(line), ":")
		if !found || name != field {
			continue
		}
		count, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			tb.Fatalf("the server's %s reads %q, which is not a count", field, value)
		}
		return count
	}
	tb.Fatalf("this server's INFO memory carries no %s line, so nothing here can tell which thread freed a value and criterion 37's premise is unpinned against it", field)
	return 0
}

// logLazyFreeSettings prints the settings that decide whether a free may be
// deferred at all.
//
// It is a log rather than an assertion because they belong to the deployment: a
// server with lazyfree-lazy-user-del turned on makes DEL behave as UNLINK does,
// which a reader of a failure wants to know and which is not this driver's to
// refuse. A server that will not answer CONFIG leaves the line unprinted, since
// a locked-down deployment is a correct one.
func logLazyFreeSettings(tb testing.TB, server integrationServer, client rueidis.Client) {
	tb.Helper()
	settings, err := client.Do(tb.Context(),
		client.B().ConfigGet().Parameter(lazyFreeSettings).Build()).AsStrMap()
	if err != nil {
		return
	}
	named := make([]string, 0, len(settings))
	for name, value := range settings {
		named = append(named, name+"="+value)
	}
	slices.Sort(named)
	tb.Logf("%s: %s", server.name, strings.Join(named, " "))
}
