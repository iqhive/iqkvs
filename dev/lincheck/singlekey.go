package lincheck

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strconv"
	"sync"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// recorder turns wall-clock instants into the origin-relative nanoseconds a
// history is recorded in.
//
// One origin per run, taken before the first goroutine starts, so that every
// operation in a history is measured against the same zero and the monotonic
// reading Go carries inside a [time.Time] is what the arithmetic uses.
//
// Two equal readings order nothing. Go reads Windows' monotonic clock from a
// counter the kernel advances on each timer interrupt, so there a call made
// just after another operation returned can read the same instant as that
// return. Every check here therefore orders two operations only when one
// reading is strictly earlier than the other, and treats a tie as overlap.
type recorder struct {
	origin time.Time
	// tick, when positive, rounds every reading down to a multiple of itself,
	// which is what a clock that only advances on an interrupt records. It is
	// [Options.Resolution], and it is how a machine with a fine clock checks
	// that nothing here reads a tie as an order.
	tick int64
}

// newRecorder starts a run's clock at the resolution the options ask for.
func newRecorder(o Options) recorder {
	return recorder{origin: time.Now(), tick: max(o.Resolution.Nanoseconds(), 0)}
}

// now is the instant to record, as nanoseconds from the run's origin.
func (r recorder) now() int64 {
	t := time.Since(r.origin).Nanoseconds()
	if r.tick > 0 {
		t -= t % r.tick
	}
	return t
}

// after waits until the clock reads later than t, and returns that reading.
//
// A reading taken after this returns is strictly later than t, so an operation
// called after it is ordered after whatever returned at t, which on a coarse
// clock is not true of an operation called merely after that return. It yields
// rather than sleeps, because a sleep on the clock that needs this is as coarse
// as the clock, and on a fine clock the first reading already answers.
func (r recorder) after(t int64) int64 {
	for {
		if now := r.now(); now > t {
			return now
		}
		runtime.Gosched()
	}
}

// runConcurrent drives the store from several goroutines and records what
// happened.
//
// It is [kvtest.RunConcurrent] with the keyspace under this package's control
// and without the testing.TB that one takes. The keyspace matters here in a way
// it does not there: the matrix runs this against seventeen tables rather than
// two, and the size of the keyspace is what decides how often two operations on
// one key overlap, which is the only thing a linearizability search can find
// anything in. The record itself is [kvtest.History] and [kvtest.Op], which is
// the point: the same recording is checked by Porcupine here and by the
// standard-library search in kvtest, and two checkers agreeing is only evidence
// if they are reading the same history.
func runConcurrent(store iqkvs.Store, o Options) *kvtest.History {
	h := &kvtest.History{}
	rec := newRecorder(o)
	ctx := context.Background()
	keys := max(o.Keys, 1)

	var wg sync.WaitGroup
	for client := range o.clients() {
		wg.Go(func() {
			// The stream is seeded from the client number so that a failing run
			// can be reproduced from the run's seed alone.
			r := rand.New(rand.NewPCG(o.Seed, uint64(client)))
			for i := range o.Ops {
				key := "k" + strconv.Itoa(r.IntN(keys))
				op := kvtest.Op{Client: client, Key: key}

				switch r.IntN(4) {
				case 0:
					value := "c" + strconv.Itoa(client) + "-" + strconv.Itoa(i)
					op.Kind, op.Input = kvtest.OpSet, value
					op.Call = rec.now()
					op.Err = store.Set(ctx, key, []byte(value))
				case 1:
					op.Kind = kvtest.OpDelete
					op.Call = rec.now()
					op.Err = store.Delete(ctx, key)
				default:
					op.Kind = kvtest.OpGet
					op.Call = rec.now()
					v, found, err := store.Get(ctx, key)
					op.Output, op.Found, op.Err = string(v), found, err
				}
				op.Return = rec.now()
				h.Record(op)
			}
		})
	}
	wg.Wait()
	return h
}

// checkSingleKey searches a concurrent get, set and delete history for an
// ordering no register can explain.
//
// Both checkers are asked, because the reason two of them exist is to disagree
// audibly. Porcupine is the one that can finish over a long history; the
// standard-library search in kvtest is the one a consumer of the library can
// run without acquiring a dependency, and a defect in either would otherwise be
// invisible until it mattered.
func checkSingleKey(st *opened, o Options) result {
	h := runConcurrent(st, o)
	res := result{ops: h.Len()}

	err := Check(h, o.Budget)
	if err != nil {
		res.err = err
		res.detail = err.Error()
		return res
	}

	trimmed := trimPerKey(h, crossCheckOps)
	if stdErr := kvtest.CheckLinearizable(trimmed); stdErr != nil && !errors.Is(stdErr, kvtest.ErrUndecided) {
		res.err = fmt.Errorf(
			"lincheck: the two checkers disagree on one history; Porcupine accepted it and kvtest says: %w",
			stdErr)
		res.detail = res.err.Error()
		return res
	}

	res.detail = "no ordering violation over " + strconv.Itoa(res.ops) +
		" recorded operations from " + strconv.Itoa(o.clients()) +
		" clients on " + strconv.Itoa(max(o.Keys, 1)) +
		" keys, and the standard-library checker agrees over the first " +
		strconv.Itoa(crossCheckOps) + " on each key"
	return res
}

// crossCheckOps is how many operations per key the standard-library checker is
// given.
//
// It refuses a history longer than a limit of its own rather than appearing to
// hang, and says so in the refusal, which is the right behaviour for a checker
// that searches naively and the wrong thing to hand this function: a refusal
// would be reported as the two checkers disagreeing when one of them had not
// looked. So it is given a subset, which is sound in the only direction that
// matters. Every subset of a linearizable history is linearizable, and a subset
// that is not linearizable proves the whole is not, so a cross-check over a
// prefix can be weaker than the full one and cannot be wrong.
//
// The number is comfortably inside the limit kvtest names in its own refusal.
// If that limit ever drops below this, the cross-check starts failing with
// kvtest's own message, which is a true report that the two checkers'
// assumptions have drifted apart and is what somebody should see.
const crossCheckOps = 128

// trimPerKey returns the first n operations on each key, in call order.
//
// Taking them per key rather than from the history as a whole is what keeps the
// subset worth checking: the search splits by key, so a hundred operations
// spread over four keys is four searches of twenty-five and finds far less than
// one search of a hundred on one key.
func trimPerKey(h *kvtest.History, n int) *kvtest.History {
	out := &kvtest.History{}
	kept := map[string]int{}
	for _, op := range h.Ops() {
		if kept[op.Key] >= n {
			continue
		}
		kept[op.Key]++
		out.Record(op)
	}
	return out
}
