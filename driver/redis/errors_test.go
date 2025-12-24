package redis

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"
	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
)

// TestTheServersOwnErrorSurvives checks the half of the driver report's eighth item a
// store surface can decide without a fault injector.
//
// A caller who needs to know exactly what the server said reaches for
// errors.As. A driver that turned every failure into a message of its own would
// leave them parsing text, so the portable error wraps the client library's
// rather than replacing it.
func TestTheServersOwnErrorSurvives(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "counter", []byte("not a number")); err != nil {
		t.Fatal(err)
	}
	_, err := store.Increment(ctx, "counter", 1, 0)
	if err == nil {
		t.Fatal("incrementing a value that is not a number succeeded")
	}

	// The portable shape first: a caller branching on the sentinel gets the
	// same answer from every driver.
	if !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Errorf("the error does not carry the portable sentinel: %v", err)
	}
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("the error is not an *OpError: %v", err)
	}
	if opErr.Operation != iqkvs.OpIncrement {
		t.Errorf("the error names the operation %v", opErr.Operation)
	}
	if opErr.Ambiguous {
		t.Error("a refusal the server sent is marked ambiguous; the server answered, so nothing is in doubt")
	}

	// Then the half this test is named for, and the half it used to leave out.
	// A caller who has to know exactly what the server said reaches for
	// errors.As, and a refusal that carried only the portable sentinel left
	// them with nothing to reach.
	var native *rueidis.RedisError
	ok := errors.As(err, &native)
	if !ok {
		t.Fatalf("the server's own error did not survive the portable one: %v", err)
	}
	if !strings.Contains(err.Error(), native.Error()) {
		t.Errorf("the rendered error drops what the server said: %v", err)
	}

	// And the other refusal, which means something different and which a
	// caller acts on differently: a counter at the end of its range still
	// holds its old value.
	if err := store.Set(ctx, "big", []byte(strconv.FormatInt(math.MaxInt64, 10))); err != nil {
		t.Fatal(err)
	}
	_, overflow := store.Increment(ctx, "big", 1, 0)
	if !errors.Is(overflow, iqkvs.ErrOverflow) {
		t.Fatalf("incrementing past the end of the range returned %v", overflow)
	}
	if !errors.As(overflow, new(*rueidis.RedisError)) {
		t.Errorf("the server's own error did not survive an overflow: %v", overflow)
	}

	// Neither refusal carries the value, which is the error-classification contract's rule and the one
	// that otherwise puts a caller's data in a log. The value here is a string
	// nothing else in either message could be.
	for _, refusal := range []error{err, overflow} {
		if strings.Contains(refusal.Error(), "not a number") {
			t.Errorf("the error carries the value: %v", refusal)
		}
	}
}

// TestANativeErrorReachesTheCaller checks the same rule on the path where the
// server's own error is what the caller wants.
func TestANativeErrorReachesTheCaller(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	// A key holding a Redis type this store does not manage is somebody else's
	// data in this store's key space, and the server says which type.
	h.server.Lpush("a-list", "item")
	_, _, err := store.Get(ctx, "a-list")
	if err == nil {
		t.Fatal("reading a key of another type succeeded")
	}
	if !errors.As(err, new(*rueidis.RedisError)) {
		t.Errorf("the client library's own error did not survive: %v", err)
	}
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) || opErr.Kind != iqkvs.KindCorrupt {
		t.Errorf("a key of another type arrived as %v", err)
	}
}

// TestTheClientShuttingDownAppliedNothing guards the one branch of this
// driver's classifier that is about the client rather than about the server or
// the wire.
//
// The library reports one sentinel when it is closing or could never reach the
// server at all, and in both cases nothing was accepted, so a write that met it
// was not applied and a caller may retry it. It had a row in a table that was
// removed because the table supplied the answer it existed to check, and
// removing the table took this branch's only cover with it: a driver that began
// calling a shutdown ambiguous would have told every caller to reconcile a
// write that never happened, and nothing would have failed.
func TestTheClientShuttingDownAppliedNothing(t *testing.T) {
	got := classify(rueidis.ErrClosing, true, true)
	if got.Ambiguous {
		t.Error("a write that met the client shutting down was called ambiguous, and nothing was accepted")
	}
	if got.Kind != iqkvs.KindNotAvailable {
		t.Errorf("the kind is %v, want %v", got.Kind, iqkvs.KindNotAvailable)
	}
	if got.Retry != iqkvs.RetryBackoff {
		t.Errorf("the retry class is %v, want %v", got.Retry, iqkvs.RetryBackoff)
	}
}

// TestASuccessIsNeverAFailure guards the branch every operation in this driver
// reaches when nothing went wrong.
//
// Classification runs on the way out of every call, including the ones that
// succeeded, and a classifier that gave a nil error a kind would have every
// successful write reported as a failure of some sort by whatever reads the
// kind.
func TestASuccessIsNeverAFailure(t *testing.T) {
	if got := classify(nil, true, true); got.Kind != iqkvs.KindUnknown || got.Ambiguous || got.Retry != iqkvs.RetryNever {
		t.Errorf("a nil error was classified as %+v", got)
	}
}

// serverRefusal is one reply a Redis server sends in place of running a
// command, and the classification the driver owes it.
type serverRefusal struct {
	name  string
	reply string
	kind  iqkvs.ErrorKind
	retry iqkvs.RetryClass
}

// serverRefusals are the replies both classification tests below drive.
//
// The first group is the server refusing a command before running it, for a
// condition of its own that clears: the write did not happen, a retry after a
// pause succeeds, and a breaker or a failover is looking at a backend in
// trouble. BUSY, MISCONF, NOREPLICAS and the connection limit were classified
// as a caller's mistake that no retry could mend, which is what they are not.
// The rest pin the neighbours, including the two replies that begin with BUSY
// and are something else.
func serverRefusals() []serverRefusal {
	unavailable := func(name, reply string) serverRefusal {
		return serverRefusal{name, reply, iqkvs.KindNotAvailable, iqkvs.RetryBackoff}
	}
	return []serverRefusal{
		unavailable("Loading", "LOADING Redis is loading the dataset in memory"),
		unavailable("BusyScript", "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE."),
		unavailable("BusyFunction", "BUSY Redis is busy running a script. You can only call FUNCTION KILL or SHUTDOWN NOSAVE."),
		unavailable("BusyModule", "BUSY Redis is busy running a module command."),
		unavailable("CannotPersist", "MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk. Commands that may modify the data set are disabled, because this instance is configured to report errors during writes if RDB snapshotting fails (stop-writes-on-bgsave-error option). Please check the Redis logs for details about the RDB error."),
		unavailable("CannotWriteTheAppendOnlyFile", "MISCONF Errors writing to the AOF file: No space left on device"),
		unavailable("TooFewReplicas", "NOREPLICAS Not enough good replicas to write."),
		unavailable("ReplicaPromotedAway", "READONLY You can't write against a read only replica."),
		unavailable("ReplicaWithoutAPrimary", "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'."),
		unavailable("ClusterDown", "CLUSTERDOWN The cluster is down"),
		unavailable("TryAgain", "TRYAGAIN Multiple keys request during rehashing of slot"),
		unavailable("ConnectionLimit", "ERR max number of clients reached"),
		{"Moved", "MOVED 1234 127.0.0.1:7001", iqkvs.KindNotAvailable, iqkvs.RetryImmediate},
		{"OutOfMemory", "OOM command not allowed when used memory > 'maxmemory'.", iqkvs.KindCapacity, iqkvs.RetryBackoff},
		{"KeyExists", "BUSYKEY Target key name already exists.", iqkvs.KindInvalid, iqkvs.RetryNever},
		{"GroupExists", "BUSYGROUP Consumer Group name already exists", iqkvs.KindInvalid, iqkvs.RetryNever},
		{"WrongPassword", "WRONGPASS invalid username-password pair or user is disabled.", iqkvs.KindInvalid, iqkvs.RetryNever},
		{"NotPermitted", "NOPERM User default has no permissions to run the 'set' command", iqkvs.KindInvalid, iqkvs.RetryNever},
		{"WrongType", "WRONGTYPE Operation against a key holding the wrong kind of value", iqkvs.KindCorrupt, iqkvs.RetryNever},
		{"Unrecognised", "ERR syntax error", iqkvs.KindInvalid, iqkvs.RetryNever},
	}
}

// TestTheServersRefusalsAreClassifiedByWhatTheServerSaid drives each refusal
// through a store's write and holds it to its kind and retry class.
//
// A refusal is a reply, so the server decided and nothing is in doubt: none of
// them is ambiguous, whatever it says.
func TestTheServersRefusalsAreClassifiedByWhatTheServerSaid(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	ctx := t.Context()

	var mu sync.Mutex
	answer := ""
	h.recordAnswering(t, func(peer *server.Peer, cmd string, _ []string) bool {
		mu.Lock()
		defer mu.Unlock()
		if cmd != "SET" || answer == "" {
			return false
		}
		peer.WriteError(answer)
		return true
	})

	for _, row := range serverRefusals() {
		t.Run(row.name, func(t *testing.T) {
			mu.Lock()
			answer = row.reply
			mu.Unlock()
			defer func() {
				mu.Lock()
				answer = ""
				mu.Unlock()
			}()

			err := store.Set(ctx, "k", []byte("v"))
			var opErr *iqkvs.OpError
			ok := errors.As(err, &opErr)
			if !ok {
				t.Fatalf("the reply produced %v rather than an operation error", err)
			}
			if opErr.Kind != row.kind {
				t.Errorf("the reply is classified as %v, want %v", opErr.Kind, row.kind)
			}
			if opErr.Retry != row.retry {
				t.Errorf("the reply carries retry class %v, want %v", opErr.Retry, row.retry)
			}
			if opErr.Ambiguous {
				t.Error("a reply the server sent is reported as a write that may have been applied")
			}
			if want := row.retry == iqkvs.RetryBackoff || row.retry == iqkvs.RetryImmediate; iqkvs.IsRetryable(err) != want {
				t.Errorf("IsRetryable is %v, want %v", iqkvs.IsRetryable(err), want)
			}
		})
	}
}

// TestADiscardedTransactionIsClassifiedByWhatDiscardedIt covers the refusal of
// an indivisible batch with expiries, which is a transaction.
//
// The server refuses a transaction in two places, and both leave every command
// in it unapplied: a command it would not queue, after which EXEC is answered
// that the transaction was discarded, and EXEC itself, answered with the
// reason. Either way the batch is refused for the reason a single write would
// have been, and a transient refusal is as retryable here as it is there.
func TestADiscardedTransactionIsClassifiedByWhatDiscardedIt(t *testing.T) {
	const noReplicas = "NOREPLICAS Not enough good replicas to write."
	for _, row := range []struct {
		name string
		// queued is the reply to each SET inside the transaction, in order,
		// and exec the reply to EXEC.
		queued []string
		exec   string
	}{
		{
			name:   "RefusedWhenQueued",
			queued: []string{noReplicas, ""},
			exec:   "EXECABORT Transaction discarded because of previous errors.",
		},
		{
			name:   "EveryCommandRefusedWhenQueued",
			queued: []string{noReplicas, noReplicas},
			exec:   "EXECABORT Transaction discarded because of previous errors.",
		},
		{
			name:   "RefusedAtExec",
			queued: []string{"", ""},
			exec:   "EXECABORT Transaction discarded because of: " + noReplicas,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			store := h.open(t)
			h.warm(t, store)

			var mu sync.Mutex
			sets := 0
			h.recordAnswering(t, func(peer *server.Peer, cmd string, _ []string) bool {
				mu.Lock()
				defer mu.Unlock()
				switch cmd {
				case "MULTI":
					peer.WriteOK()
				case "SET":
					switch reply := row.queued[sets%len(row.queued)]; {
					case reply != "":
						peer.WriteError(reply)
					default:
						peer.WriteInline("QUEUED")
					}
					sets++
				case "EXEC":
					peer.WriteError(row.exec)
				default:
					return false
				}
				return true
			})

			err := store.AtomicSetMany(t.Context(), []iqkvs.SetItem{
				{Key: "{t}a", Value: []byte("1"), TTL: time.Minute},
				{Key: "{t}b", Value: []byte("2"), TTL: time.Minute},
			})
			var opErr *iqkvs.OpError
			ok := errors.As(err, &opErr)
			if !ok {
				t.Fatalf("the refusal produced %v rather than an operation error", err)
			}
			if opErr.Kind != iqkvs.KindNotAvailable || opErr.Retry != iqkvs.RetryBackoff {
				t.Errorf("the refusal is classified as %v with retry class %v, want %v and %v",
					opErr.Kind, opErr.Retry, iqkvs.KindNotAvailable, iqkvs.RetryBackoff)
			}
			if opErr.Ambiguous {
				t.Error("a transaction the server discarded is reported as one that may have been applied")
			}
			if errors.Is(err, iqkvs.ErrCorrupt) {
				t.Error("a transaction the server discarded is reported as partly applied")
			}
		})
	}
}
