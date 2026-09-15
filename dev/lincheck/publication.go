package lincheck

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"sync"
)

// publicationRounds is how many times the writer rewrites every hot key.
//
// Each round is one more chance for a reader to be handed a value from the
// wrong side of a publication, and the check is linear in the rounds, so this
// is not a budget so much as a resolution. Eight is enough for a directory that
// widens under the run to widen between rounds rather than only before the
// first one.
const publicationRounds = 8

// publicationHotKeys is the size of the set a reader reads from.
//
// It is small because the claim is per key: a reader and a writer have to meet
// on one key for a disagreement about that key's publication to exist at all.
// The store is made large by the growth writes below, not by this.
const publicationHotKeys = 32

// checkPublication asks whether the moment a write becomes visible is a single
// moment every reader agrees on, at a size no search can reach.
//
// The design's correctness argument for the extendible-directory variant
// is that a reader always observes a superset table, that a writer holds the
// resize lock, and that the linearization point is the last covering directory
// store. The last of those is the part a test can attack, and the attack has to
// happen while the directory is widening, because a widening is the one moment
// the covering store publishes a table laid out differently from the one the
// reader loaded. A widening needs more entries in a shard than Porcupine can
// search over, so this column does not search. It writes a rising round number
// into a small hot set while the same writer grows the store underneath it, and
// then asks three questions of the readings, all of them linear in the number
// of rounds rather than exponential in the overlap.
//
// The first is that no reader saw a round before the write that produced it was
// even called, which is a value from the future. The second is that no reader
// was called after round r+1's write had returned and still came back with
// round r, which is a reader disagreeing with the writer. The third is that no
// reader was called after another reader had returned round r+1 and still came
// back with round r, which is two readers disagreeing about when round r
// stopped being the answer, and which can happen while the write is still
// running, where the second question cannot see it. For one writer whose rounds
// only ever rise, the first two make the store a regular register and the third
// makes it an atomic one, which is per-key linearizability for this workload.
func checkPublication(st *opened, o Options) result {
	hot := publicationHotKeys
	slots := publicationRounds + 1
	ctx := context.Background()
	rec := newRecorder(o)

	// Indexed by key times slots plus round, so that the whole record is two
	// flat slices rather than a map per key: the readers touch these on every
	// observation, and a map there would be measuring the recorder.
	writeCall := make([]int64, hot*slots)
	writeReturn := make([]int64, hot*slots)
	for i := range writeCall {
		writeCall[i], writeReturn[i] = -1, -1
	}

	hotKey := func(k int) string { return "hot-" + strconv.Itoa(k) }

	// Round zero before anything reads, so that a miss is always a defect
	// rather than a key the writer has not reached yet.
	for k := range hot {
		writeCall[k*slots] = rec.now()
		if err := st.Set(ctx, hotKey(k), []byte("0")); err != nil {
			return result{detail: "the store refused the initial write: " + err.Error(), err: err}
		}
		writeReturn[k*slots] = rec.now()
	}

	done := make(chan struct{})
	readers := max(o.clients()-1, 1)
	views := make([]*publicationView, readers)

	// Every reader reads every hot key once before the first round and once
	// after the last, besides whatever it reads in between. Without the two
	// sweeps a reader the scheduler did not run until the writer had finished
	// observed nothing, and a run in which no reader observed anything passed:
	// under a coverage build on a busy machine the stale store below was
	// accepted over zero observations. The first sweep is what the writer
	// waits for, and the last is a reading of every key from after every round
	// was written, which is the reading a stale store cannot answer correctly.
	var wg, swept sync.WaitGroup
	swept.Add(readers)
	for reader := range readers {
		v := newPublicationView(hot, slots)
		views[reader] = v
		wg.Go(func() {
			read := func(k int) {
				call := rec.now()
				value, found, err := st.Get(ctx, hotKey(k))
				v.observe(k, slots, string(value), found, err, call, rec.now())
			}
			for k := range hot {
				read(k)
			}
			swept.Done()
			r := rand.New(rand.NewPCG(o.Seed, uint64(reader)+1))
			for {
				select {
				case <-done:
					for k := range hot {
						read(k)
					}
					return
				default:
				}
				read(r.IntN(hot))
			}
		})
	}
	swept.Wait()

	// One writer, because the rounds have to be totally ordered in real time
	// for the staleness question to have an answer at all: with two writers on
	// one key, a reader holding the older of two overlapping rounds is not
	// stale, it is early, and this column would be asking a question the
	// single-key column already asks properly.
	growthPerStep := max(o.Large/(publicationRounds*hot), 1)
	grown := 0
	var lastReturn int64
	for round := 1; round <= publicationRounds; round++ {
		value := []byte(strconv.Itoa(round))
		for k := range hot {
			i := k*slots + round
			writeCall[i] = rec.now()
			if err := st.Set(ctx, hotKey(k), value); err != nil {
				close(done)
				wg.Wait()
				return result{detail: "the store refused a hot write: " + err.Error(), err: err}
			}
			writeReturn[i] = rec.now()
			lastReturn = writeReturn[i]

			// The growth is what makes the directory widen while the readers
			// are reading, which is the whole reason this column is not just
			// the single-key column with different values.
			for range growthPerStep {
				if err := st.Set(ctx, "grow-"+strconv.Itoa(grown), []byte("g")); err != nil {
					close(done)
					wg.Wait()
					return result{detail: "the store refused a growth write: " + err.Error(), err: err}
				}
				grown++
			}
		}
	}

	// The last sweep is only a reading from after every round if the clock
	// can tell it was taken after the last round returned, and a clock that
	// advances on a timer interrupt often cannot: the sweep starts within
	// microseconds of the last write's return, so on Windows' default tick it
	// often reads the same instant, the verdict rightly reads that as
	// overlap, and on such a clock a store serving stale reads was accepted.
	// Waiting for the clock to move past that return is what makes the sweep
	// evidence on any clock; on a fine one the first reading has already
	// moved.
	rec.after(lastReturn)
	close(done)
	wg.Wait()

	merged := mergePublicationViews(views, hot, slots)
	return merged.verdict(hot, slots, writeCall, writeReturn, grown)
}

// publicationView is one reader's summary of what it saw.
//
// A reader performs far more reads than a history could hold, and none of them
// carries information beyond the earliest and the latest time it saw each round
// of each key. Keeping those two numbers instead of the reads themselves is
// what lets a reader run flat out for the whole of the writer's program without
// the recording becoming the thing being measured.
type publicationView struct {
	// minReturn is the earliest moment this reader returned that round for that
	// key, and maxCall the latest moment it was called and still returned it.
	minReturn []int64
	maxCall   []int64
	// misses and failures are reads that found nothing and reads that failed.
	// Neither is possible in this workload, so either is a defect.
	misses, failures int
	// unknown counts values the writer never wrote, which is the one thing the
	// two time checks cannot see.
	unknown int
}

// newPublicationView returns a view with every slot unobserved.
func newPublicationView(keys, slots int) *publicationView {
	v := &publicationView{
		minReturn: make([]int64, keys*slots),
		maxCall:   make([]int64, keys*slots),
	}
	for i := range v.minReturn {
		v.minReturn[i], v.maxCall[i] = math.MaxInt64, -1
	}
	return v
}

// observe folds one read into the view.
func (v *publicationView) observe(k, slots int, value string, found bool, err error, call, ret int64) {
	switch {
	case err != nil:
		v.failures++
		return
	case !found:
		v.misses++
		return
	}
	round, convErr := strconv.Atoi(value)
	if convErr != nil || round < 0 || round > publicationRounds {
		v.unknown++
		return
	}
	i := k*slots + round
	v.minReturn[i] = min(v.minReturn[i], ret)
	v.maxCall[i] = max(v.maxCall[i], call)
}

// mergePublicationViews combines the readers' summaries into one.
//
// The question is about readers disagreeing with one another, so the check runs
// over the union: the earliest return of a round across every reader against
// the latest call that still saw the round before it across every reader.
func mergePublicationViews(views []*publicationView, keys, slots int) *publicationView {
	out := newPublicationView(keys, slots)
	for _, v := range views {
		out.misses += v.misses
		out.failures += v.failures
		out.unknown += v.unknown
		for i := range out.minReturn {
			out.minReturn[i] = min(out.minReturn[i], v.minReturn[i])
			out.maxCall[i] = max(out.maxCall[i], v.maxCall[i])
		}
	}
	return out
}

// verdict reports what the merged readings mean.
func (v *publicationView) verdict(keys, slots int, writeCall, writeReturn []int64, grown int) result {
	observed := 0
	for i := range v.minReturn {
		if v.maxCall[i] >= 0 {
			observed++
		}
	}
	res := result{ops: observed}

	// A read that failed, missed or returned a value nobody wrote observes no
	// round, so a run whose every read went wrong also observed nothing. Those
	// arms come first so that such a run is reported by what went wrong with
	// its reads, and not as a run that never read at all.
	switch {
	case v.failures > 0:
		res.err = fmt.Errorf("lincheck: %d reads of a key that is always present failed", v.failures)
	case v.misses > 0:
		res.err = fmt.Errorf("lincheck: %d reads missed a key that was written before any read began", v.misses)
	case v.unknown > 0:
		res.err = fmt.Errorf("lincheck: %d reads returned a value no writer ever wrote", v.unknown)
	case observed == 0:
		// Nothing was seen and nothing went wrong, so nothing was checked,
		// and a pass would claim a run that did not happen.
		res.err = errors.New("lincheck: the readers observed no round of any key, so the run checked nothing")
	}
	if res.err != nil {
		res.detail = res.err.Error()
		return res
	}

	// Both comparisons are strict, because two equal readings order nothing. A
	// read called at the instant the next round's write returned may have been
	// called before that return, and one that returned at the instant its own
	// round's write was called may have returned after that call. On a clock
	// that advances on a timer interrupt that describes most of the reads in a
	// run, and reading the tie as an order refused every subject on the
	// Windows race leg, the ones guarded by a single mutex included.
	for k := range keys {
		for round := range slots {
			i := k*slots + round
			if v.maxCall[i] < 0 {
				continue
			}
			if c := writeCall[i]; c >= 0 && v.minReturn[i] < c {
				res.err = fmt.Errorf(
					"lincheck: a read of hot-%d returned round %d at %dns, and the write that "+
						"produced that round was not called until %dns; the value came from the future",
					k, round, v.minReturn[i], c)
				res.detail = res.err.Error()
				return res
			}
			next := i + 1
			if round+1 >= slots || writeReturn[next] < 0 {
				continue
			}
			if v.maxCall[i] > writeReturn[next] {
				res.err = fmt.Errorf(
					"lincheck: a read of hot-%d was called at %dns and returned round %d, and the "+
						"write of round %d had returned at %dns, before that call; the read was "+
						"served a round its writer had already replaced",
					k, v.maxCall[i], round, round+1, writeReturn[next])
				res.detail = res.err.Error()
				return res
			}
		}
	}

	// The third question is the one the merged view exists for: no read was
	// called after another read had returned a later round and still came
	// back with an earlier one. The question above measures a reader against
	// a write that has returned, so it cannot see a write that reaches some
	// readers before others, and that is the shape a widening would take if
	// the new table were published through one directory slot before the
	// last covering store: every disagreement happens while the write is
	// still running. Walking down from the top round, later is the earliest
	// return of any round above the one being looked at. Strict again,
	// because a call in the instant another read returned overlaps it, which
	// means two readers that disagree within one tick of a coarse clock are
	// not seen: only a disagreement the clock can tell apart is.
	for k := range keys {
		later, laterRound := int64(math.MaxInt64), -1
		for round := slots - 1; round >= 0; round-- {
			i := k*slots + round
			if v.maxCall[i] >= 0 && v.maxCall[i] > later {
				res.err = fmt.Errorf(
					"lincheck: a read of hot-%d was called at %dns and returned round %d, and another "+
						"read had already returned round %d at %dns; two readers do not agree on the "+
						"moment round %d became visible",
					k, v.maxCall[i], round, laterRound, later, laterRound)
				res.detail = res.err.Error()
				return res
			}
			if v.minReturn[i] < later {
				later, laterRound = v.minReturn[i], round
			}
		}
	}

	res.detail = "no reader saw a value from the future or a value another reader had already " +
		"superseded, over " + strconv.Itoa(observed) + " observed key and round pairs, " +
		strconv.Itoa(publicationRounds) + " rounds of " + strconv.Itoa(keys) +
		" hot keys, with " + strconv.Itoa(grown) + " further keys written underneath the readers"
	return res
}
