package redisdrivers

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
)

// TestBothDriversClassifyTheServersRefusalsAlike drives each reply a server
// gives in place of running a command through both drivers, and requires the
// same kind, retry class and ambiguity from each.
//
// The judgement is about what the server said rather than which client library
// carried it, and each driver's own table holds it to the answer. What this
// adds is the comparison: two drivers that classified one outage differently
// would have callers retrying on one and not on the other, and a breaker or a
// failover acting on one and not on the other, over the same server. Both
// drivers' classifiers said a cross-driver test held them to this, and until
// this one there was none.
//
// The first group is the server refusing a command before running it for a
// condition that clears, which both drivers once classified as a caller's
// mistake no retry could mend. The rest are the neighbours, including the two
// replies that begin with BUSY and are something else.
func TestBothDriversClassifyTheServersRefusalsAlike(t *testing.T) {
	type want struct {
		kind  iqkvs.ErrorKind
		retry iqkvs.RetryClass
	}
	unavailable := want{iqkvs.KindNotAvailable, iqkvs.RetryBackoff}
	rows := []struct {
		name  string
		reply string
		want  want
	}{
		{"Loading", "LOADING Redis is loading the dataset in memory", unavailable},
		{"Busy", "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.", unavailable},
		{"CannotPersist", "MISCONF Errors writing to the AOF file: No space left on device", unavailable},
		{"TooFewReplicas", "NOREPLICAS Not enough good replicas to write.", unavailable},
		{"ReplicaPromotedAway", "READONLY You can't write against a read only replica.", unavailable},
		{"ReplicaWithoutAPrimary", "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.", unavailable},
		{"ClusterDown", "CLUSTERDOWN The cluster is down", unavailable},
		{"TryAgain", "TRYAGAIN Multiple keys request during rehashing of slot", unavailable},
		{"ConnectionLimit", "ERR max number of clients reached", unavailable},
		{"OutOfMemory", "OOM command not allowed when used memory > 'maxmemory'.", want{iqkvs.KindCapacity, iqkvs.RetryBackoff}},
		{"KeyExists", "BUSYKEY Target key name already exists.", want{iqkvs.KindInvalid, iqkvs.RetryNever}},
		{"NotPermitted", "NOPERM User default has no permissions to run the 'set' command", want{iqkvs.KindInvalid, iqkvs.RetryNever}},
		{"WrongType", "WRONGTYPE Operation against a key holding the wrong kind of value", want{iqkvs.KindCorrupt, iqkvs.RetryNever}},
		{"Unrecognised", "ERR syntax error", want{iqkvs.KindInvalid, iqkvs.RetryNever}},
	}

	h := newHarness(t)
	stores := map[string]iqkvs.Store{}
	for _, driver := range driverNames() {
		stores[driver] = h.open(t, driver, "refusals-"+driver)
	}

	// The server answers SET with the reply, where the reply is set. Inside a
	// transaction, which is how both drivers write an indivisible batch with
	// expiries, it answers MULTI, refuses the first SET with the reply as it
	// refuses a command it will not queue, queues the rest, and answers EXEC
	// that the transaction was discarded, as Redis does.
	var (
		mu            sync.Mutex
		answer        string
		inTransaction bool
		queued        int
	)
	h.server.Server().SetPreHook(func(peer *server.Peer, cmd string, _ ...string) bool {
		mu.Lock()
		defer mu.Unlock()
		if answer == "" {
			return false
		}
		switch strings.ToUpper(cmd) {
		case "MULTI":
			inTransaction, queued = true, 0
			peer.WriteOK()
		case "SET":
			switch {
			case !inTransaction || queued == 0:
				peer.WriteError(answer)
			default:
				peer.WriteInline("QUEUED")
			}
			queued++
		case "EXEC":
			inTransaction = false
			peer.WriteError("EXECABORT Transaction discarded because of previous errors.")
		default:
			return false
		}
		return true
	})
	t.Cleanup(func() { h.server.Server().SetPreHook(nil) })

	// Each write shape a refusal reaches: a single write, and the same refusal
	// of a command the server would not queue, which discards the whole
	// transaction and is classified as the refusal it is, as a single write
	// meeting it is.
	shapes := []struct {
		name  string
		write func(context.Context, iqkvs.Store) error
	}{
		{"Set", func(ctx context.Context, s iqkvs.Store) error { return s.Set(ctx, "k", []byte("v")) }},
		{"RefusedWhenQueued", func(ctx context.Context, s iqkvs.Store) error {
			batcher, ok := s.(iqkvs.AtomicBatcher)
			if !ok {
				return errors.New("the store has no indivisible batch")
			}
			return batcher.AtomicSetMany(ctx, []iqkvs.SetItem{
				{Key: "{t}a", Value: []byte("1"), TTL: time.Minute},
				{Key: "{t}b", Value: []byte("2"), TTL: time.Minute},
			})
		}},
	}

	for _, row := range rows {
		for _, shape := range shapes {
			t.Run(row.name+"/"+shape.name, func(t *testing.T) {
				mu.Lock()
				answer = row.reply
				mu.Unlock()
				defer func() {
					mu.Lock()
					answer, inTransaction = "", false
					mu.Unlock()
				}()

				got := map[string]*iqkvs.OpError{}
				for _, driver := range driverNames() {
					err := shape.write(t.Context(), stores[driver])
					var opErr *iqkvs.OpError
					ok := errors.As(err, &opErr)
					if !ok {
						t.Fatalf("%s: the reply produced %v rather than an operation error", driver, err)
					}
					got[driver] = opErr
					if opErr.Kind != row.want.kind || opErr.Retry != row.want.retry || opErr.Ambiguous {
						t.Errorf("%s: the reply is classified as %v, retry class %v, ambiguous %v; want %v, %v, not ambiguous",
							driver, opErr.Kind, opErr.Retry, opErr.Ambiguous, row.want.kind, row.want.retry)
					}
					if errors.Is(err, iqkvs.ErrCorrupt) && row.want.kind != iqkvs.KindCorrupt {
						t.Errorf("%s: a refusal the server made before running anything is reported as corrupt: %v", driver, err)
					}
				}
				first, second := got[rueidisDriver], got[goredisDriver]
				if first.Kind != second.Kind || first.Retry != second.Retry || first.Ambiguous != second.Ambiguous {
					t.Errorf("the drivers disagree: %s says %v, %v, ambiguous %v; %s says %v, %v, ambiguous %v",
						rueidisDriver, first.Kind, first.Retry, first.Ambiguous,
						goredisDriver, second.Kind, second.Retry, second.Ambiguous)
				}
			})
		}
	}
}
