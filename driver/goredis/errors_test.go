package goredis

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"
	"github.com/redis/go-redis/v9"

	"github.com/iqhive/iqkvs"
)

// TestAMissIsNeverAnOperationError is the driver report item 5 over the client library
// that makes it hardest.
//
// go-redis reports a key that is not there as redis.Nil, a sentinel error, and
// every read in this driver has to convert it before the error is looked at. A
// conversion that was forgotten on one path would compile, would pass every
// test that only reads a key that exists, and would reach a caller as an
// *iqkvs.OpError for the ordinary case of a cache miss.
//
// So every read shape is driven against a key that is not there, and each is
// held to two things: no error at all, and the miss reported through the value
// the portable model reports it through.
func TestAMissIsNeverAnOperationError(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	for _, row := range []struct {
		name string
		call func() (found bool, err error)
	}{
		{
			name: "Get",
			call: func() (bool, error) {
				_, found, err := store.Get(ctx, "absent")
				return found, err
			},
		},
		{
			name: "Append",
			call: func() (bool, error) {
				_, found, err := store.Append(ctx, "absent", nil)
				return found, err
			},
		},
		{
			name: "GetAndTouch",
			call: func() (bool, error) {
				_, found, err := store.GetAndTouch(ctx, "absent", time.Minute)
				return found, err
			},
		},
		{
			name: "Swap",
			call: func() (bool, error) {
				_, found, err := store.Swap(ctx, "absent", []byte("v"), iqkvs.WriteOptions{})
				return found, err
			},
		},
		{
			name: "ReplaceThatFindsNothing",
			call: func() (bool, error) {
				return store.Replace(ctx, "absent-2", []byte("v"), iqkvs.WriteOptions{})
			},
		},
		{
			name: "GetManyOverAnAbsentKey",
			call: func() (bool, error) {
				results, err := store.GetMany(ctx, []string{"absent-3"}, nil)
				if err != nil || len(results) != 1 {
					return false, err
				}
				return results[0].Found, results[0].Err
			},
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			found, err := row.call()
			if err != nil {
				if errors.As(err, new(*iqkvs.OpError)) {
					t.Fatalf("a miss came back as an operation error: %v", err)
				}
				t.Fatalf("a miss came back as an error: %v", err)
			}
			if found {
				t.Fatal("a key that is not there was reported as found")
			}
			if errors.Is(err, redis.Nil) {
				t.Fatal("the client library's miss sentinel reached the caller")
			}
		})
	}
}

// TestTheServersOwnErrorSurvivesErrorsAs is the error-classification contract's other half.
//
// A portable sentinel is what a caller branches on, and the server's own error
// is what they read when they have to know exactly what it said. Wrapping must
// therefore leave the client library's error in the chain, and the one case
// where it does not is the error whose text carried a credential, which is
// replaced rather than wrapped and is covered by its own check.
// TestAnExhaustedPoolIsCapacityAndNeverAmbiguous decides the one of the eight
// wire faults nobody produces against this driver.
//
// The pool is the client library's own and no proxy can exhaust it, so the wire
// fault run declares no pool size and that row skips with the reason. The
// mapping document offers this branch as what is known instead, and a sentence
// in a document that nothing decides is the shape this phase has been correcting
// all week: the two sentinels appeared only as fuzz seeds, which exercise them
// and pin nothing about what they mean.
//
// What they mean is that a command never got a connection, so it was never
// written to one. A caller may retry it, and calling it ambiguous would ask
// somebody to reconcile a write that certainly did not happen.
func TestAnExhaustedPoolIsCapacityAndNeverAmbiguous(t *testing.T) {
	for _, sentinel := range []error{redis.ErrPoolTimeout, redis.ErrPoolExhausted} {
		t.Run(sentinel.Error(), func(t *testing.T) {
			got := classify(sentinel, true, true)
			if got.Ambiguous {
				t.Error("a write that never got a connection was called ambiguous")
			}
			if got.Kind != iqkvs.KindCapacity {
				t.Errorf("the kind is %v, want %v", got.Kind, iqkvs.KindCapacity)
			}
			if got.Retry != iqkvs.RetryBackoff {
				t.Errorf("the retry class is %v, want %v", got.Retry, iqkvs.RetryBackoff)
			}
		})
	}
}

func TestTheServersOwnErrorSurvivesErrorsAs(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	ctx := t.Context()

	h.recordAnswering(t, func(peer *server.Peer, cmd string, _ []string) bool {
		if cmd != "SET" {
			return false
		}
		peer.WriteError("OOM command not allowed when used memory > 'maxmemory'")
		return true
	})

	err := store.Set(ctx, "k", []byte("v"))
	if err == nil {
		t.Fatal("the server refused the write and the call succeeded")
	}

	var serverErr redis.Error
	if !errors.As(err, &serverErr) {
		t.Fatalf("errors.As no longer reaches the client library's error: %v", err)
	}
	if !strings.HasPrefix(serverErr.Error(), "OOM") {
		t.Errorf("the error reached is %q rather than the server's own", serverErr.Error())
	}

	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("the failure is not an operation error: %v", err)
	}
	if opErr.Kind != iqkvs.KindCapacity {
		t.Errorf("a server at its memory limit is classified as %v", opErr.Kind)
	}
	if opErr.Ambiguous {
		t.Error("a write the server refused by name is reported as ambiguous, which would stop a caller retrying something that certainly did not happen")
	}
}

// TestTheClassificationIsTheServersAnswerRatherThanTheLibrarys drives the
// conditions a Redis reports and holds each to its kind and retry class.
//
// It is a table over the server's own error prefixes because that is what the
// judgement is made from here: rueidis parses a reply into a type with a
// question per condition and go-redis hands back the text, so this driver reads
// prefixes where the other reads methods. Two drivers that classified one
// outage differently would have callers retrying on one and not on the other,
// and the cross-driver test in the development module drives these same answers
// through both stores; this one is what localises a failure to this driver.
func TestTheClassificationIsTheServersAnswerRatherThanTheLibrarys(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	ctx := t.Context()

	var answer string
	h.recordAnswering(t, func(peer *server.Peer, cmd string, _ []string) bool {
		if cmd != "SET" || answer == "" {
			return false
		}
		peer.WriteError(answer)
		return true
	})

	for _, row := range []struct {
		name      string
		reply     string
		kind      iqkvs.ErrorKind
		retry     iqkvs.RetryClass
		ambiguous bool
	}{
		{"Loading", "LOADING Redis is loading the dataset in memory", iqkvs.KindNotAvailable, iqkvs.RetryBackoff, false},
		// The server refusing a command before running it, for a condition of
		// its own that clears. These four were classified as a caller's mistake
		// that no retry could mend, so a breaker, a failover and a retry did
		// nothing while a primary answered them, and a write-back tier dropped
		// the writes it had acknowledged.
		{"BusyScript", "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.", iqkvs.KindNotAvailable, iqkvs.RetryBackoff, false},
		{"BusyModule", "BUSY Redis is busy running a module command.", iqkvs.KindNotAvailable, iqkvs.RetryBackoff, false},
		{"CannotPersist", "MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk. Commands that may modify the data set are disabled, because this instance is configured to report errors during writes if RDB snapshotting fails (stop-writes-on-bgsave-error option). Please check the Redis logs for details about the RDB error.", iqkvs.KindNotAvailable, iqkvs.RetryBackoff, false},
		{"TooFewReplicas", "NOREPLICAS Not enough good replicas to write.", iqkvs.KindNotAvailable, iqkvs.RetryBackoff, false},
		{"ConnectionLimit", "ERR max number of clients reached", iqkvs.KindNotAvailable, iqkvs.RetryBackoff, false},
		{"ReplicaWithoutAPrimary", "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.", iqkvs.KindNotAvailable, iqkvs.RetryBackoff, false},
		{"ClusterDown", "CLUSTERDOWN The cluster is down", iqkvs.KindNotAvailable, iqkvs.RetryBackoff, false},
		{"TryAgain", "TRYAGAIN Multiple keys request during rehashing of slot", iqkvs.KindNotAvailable, iqkvs.RetryBackoff, false},
		{"Moved", "MOVED 1234 127.0.0.1:7001", iqkvs.KindNotAvailable, iqkvs.RetryImmediate, false},
		{"OutOfMemory", "OOM command not allowed when used memory > 'maxmemory'", iqkvs.KindCapacity, iqkvs.RetryBackoff, false},
		{"ReplicaPromotedAway", "READONLY You can't write against a read only replica", iqkvs.KindNotAvailable, iqkvs.RetryBackoff, false},
		// Two replies that begin with BUSY and are neither transient nor about
		// the server, which is why the code is read as a word.
		{"KeyExists", "BUSYKEY Target key name already exists.", iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{"GroupExists", "BUSYGROUP Consumer Group name already exists", iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{"WrongPassword", "WRONGPASS invalid username-password pair", iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{"NotPermitted", "NOPERM this user has no permissions to run the 'set' command", iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{"WrongType", "WRONGTYPE Operation against a key holding the wrong kind of value", iqkvs.KindCorrupt, iqkvs.RetryNever, false},
		{"CrossSlot", "CROSSSLOT Keys in request don't hash to the same slot", iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{"Unrecognised", "ERR syntax error", iqkvs.KindInvalid, iqkvs.RetryNever, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			answer = row.reply
			defer func() { answer = "" }()

			err := store.Set(ctx, "k", []byte("v"))
			var opErr *iqkvs.OpError
			if !errors.As(err, &opErr) {
				t.Fatalf("%q produced %v rather than an operation error", row.reply, err)
			}
			if opErr.Kind != row.kind {
				t.Errorf("%q is classified as %v, want %v", row.reply, opErr.Kind, row.kind)
			}
			if opErr.Retry != row.retry {
				t.Errorf("%q carries retry class %v, want %v", row.reply, opErr.Retry, row.retry)
			}
			if opErr.Ambiguous != row.ambiguous {
				t.Errorf("%q reports ambiguous=%v; a reply the server sent is a decision the server made", row.reply, opErr.Ambiguous)
			}
		})
	}
}

// TestACancelledContextBoundsTheWait decides the clause go-redis does not
// honour by default.
//
// The client library ignores the deadline on the caller's context unless it is
// asked to respect it, so a call whose context expires in a millisecond waits
// the client's own read timeout instead, which is seconds. The portable
// contract makes the caller's context the bound on an operation, and this is
// what holds the constructor to having asked.
//
// The server is made to hold the reply rather than to fail, because a command
// that fails quickly would pass whatever the option said.
func TestACancelledContextBoundsTheWait(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	h.recordAnswering(t, func(peer *server.Peer, cmd string, _ []string) bool {
		if cmd != "GET" {
			return false
		}
		<-release
		peer.WriteNull()
		return true
	})

	const bound = 150 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	started := time.Now()
	_, _, err := store.Get(ctx, "k")
	elapsed := time.Since(started)

	if err == nil {
		t.Fatal("a call whose context expired returned successfully")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("the failure is %v rather than the caller's deadline", err)
	}
	// The store's own read timeout is measured in seconds, so anything near
	// the caller's bound is the caller's bound and anything near the store's is
	// the client library ignoring it.
	if elapsed > time.Second {
		t.Errorf("the call took %v for a context bounded at %v, so the client library is not honouring the caller's deadline", elapsed, bound)
	}
}

// TestADiscardedTransactionIsClassifiedByWhatDiscardedIt covers the refusal of
// an indivisible batch with expiries, which is a transaction.
//
// The server refuses a transaction in two places, and both leave every command
// in it unapplied: a command it would not queue, after which EXEC is answered
// that the transaction was discarded, and EXEC itself, answered with the
// reason. Either way the batch is refused for the reason a single write would
// have been, as the other Redis driver refuses it, and it is not a batch that
// was partly applied. go-redis answers with EXEC's reply in both, and records
// the refusal of a command it would not queue only on that command, which is
// where the driver reads it.
//
// That holds for a refusal that does not clear as well: the server's memory
// limit is full and its access control list invalid, where this driver used to
// report every such batch as a discarded transaction, to be retried at once.
func TestADiscardedTransactionIsClassifiedByWhatDiscardedIt(t *testing.T) {
	const (
		noReplicas  = "NOREPLICAS Not enough good replicas to write."
		outOfMemory = "OOM command not allowed when used memory > 'maxmemory'."
		notPermit   = "NOPERM User default has no permissions to run the 'set' command"
		discarded   = "EXECABORT Transaction discarded because of previous errors."
	)
	for _, row := range []struct {
		name string
		// queued is the reply to each SET inside the transaction, in order,
		// and exec the reply to EXEC.
		queued []string
		exec   string
		kind   iqkvs.ErrorKind
		retry  iqkvs.RetryClass
	}{
		{
			name:   "RefusedWhenQueued",
			queued: []string{noReplicas, ""},
			exec:   discarded,
			kind:   iqkvs.KindNotAvailable, retry: iqkvs.RetryBackoff,
		},
		{
			name:   "EveryCommandRefusedWhenQueued",
			queued: []string{noReplicas, noReplicas},
			exec:   discarded,
			kind:   iqkvs.KindNotAvailable, retry: iqkvs.RetryBackoff,
		},
		{
			name:   "RefusedAtExec",
			queued: []string{"", ""},
			exec:   "EXECABORT Transaction discarded because of: " + noReplicas,
			kind:   iqkvs.KindNotAvailable, retry: iqkvs.RetryBackoff,
		},
		{
			name:   "RefusedWhenQueuedForTheMemoryLimit",
			queued: []string{"", outOfMemory},
			exec:   discarded,
			kind:   iqkvs.KindCapacity, retry: iqkvs.RetryBackoff,
		},
		{
			name:   "RefusedWhenQueuedForTheCredentials",
			queued: []string{notPermit, ""},
			exec:   discarded,
			kind:   iqkvs.KindInvalid, retry: iqkvs.RetryNever,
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
			if opErr.Kind != row.kind || opErr.Retry != row.retry {
				t.Errorf("the refusal is classified as %v with retry class %v, want %v and %v",
					opErr.Kind, opErr.Retry, row.kind, row.retry)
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
