package lincheck

import (
	"context"
	"fmt"
	"strconv"
	"sync"

	"github.com/iqhive/iqkvs"
)

// checkAtomicBatch asks whether a batch that claims to be indivisible is
// indivisible to a reader.
//
// The claim has never been checked here, and it is not the claim
// [iqkvs.CapAtomicBatch] makes: every store this package builds sets that bit,
// and what separates them is [iqkvs.MultiKey] from [iqkvs.MultiKeyScoped] in
// the descriptor's atomicity. A table that publishes one shard at a time is
// scoped: the batch is indivisible against another writer, and a reader walking
// between two publications sees the shards the batch has reached changed and
// the rest not. So this column runs the same recording for every subject and
// searches it against the model the subject's own descriptor earns.
//
// The writer is a single goroutine whose batches do not overlap one another, so
// the real-time order of the batches is fixed and the only freedom in the
// search belongs to the readers. That is deliberate: two overlapping batches
// would let a reader that saw either one be right, which is the question the
// single-key column already answers and not this one.
func checkAtomicBatch(st *opened, promised bool, o Options) result {
	batcher, ok := st.ManagedStore.(iqkvs.AtomicBatcher)
	if !ok {
		return result{detail: "the store implements no AtomicBatcher, so there is no indivisible batch to record"}
	}
	reader, ok := st.ManagedStore.(iqkvs.BatchReader)
	if !ok {
		return result{detail: "the store implements no BatchReader, so a reader cannot see several keys at one instant"}
	}

	keys := crossKeys("batch-", o.Keys)
	h := newKeyspaceHistory(keys)
	rec := newRecorder(o)
	ctx := context.Background()
	rounds := o.crossOps()

	var wg sync.WaitGroup
	var readFailures counter
	for client := 1; client <= o.crossReaders(); client++ {
		wg.Go(func() {
			// One key at a time, and recorded one key at a time. A reader that
			// straddles a batch does it by reading one key and then another, so
			// the pair of readings has to keep its own two windows for the
			// straddle to be visible at all. GetMany would collapse them into
			// one window and, worse, would be asserting that a batch read is
			// itself an instant, which it is not: it reads the keys one after
			// another exactly as this loop does.
			for i := range rounds * len(keys) {
				key := keys[i%len(keys)]
				call := rec.now()
				value, found, err := st.Get(ctx, key)
				ret := rec.now()
				if err != nil {
					readFailures.add(1)
					continue
				}
				h.record(client,
					keyspaceInput{kind: ksRead, key: key},
					keyspaceOutput{state: fieldOf(string(value), found)},
					call, ret)
			}
		})
	}

	items := make([]iqkvs.SetItem, len(keys))
	for round := range rounds {
		value := "r" + strconv.Itoa(round)
		for i, k := range keys {
			items[i] = iqkvs.SetItem{Key: k, Value: []byte(value)}
		}

		call := rec.now()
		setErr := batcher.AtomicSetMany(ctx, items)
		ret := rec.now()
		if setErr != nil {
			wg.Wait()
			return failed("the store refused an atomic batch write", setErr)
		}
		h.record(0, keyspaceInput{kind: ksWrite, value: value}, keyspaceOutput{}, call, ret)

		call = rec.now()
		delErr := batcher.AtomicDeleteMany(ctx, keys)
		ret = rec.now()
		if delErr != nil {
			wg.Wait()
			return failed("the store refused an atomic batch delete", delErr)
		}
		h.record(0, keyspaceInput{kind: ksRemove}, keyspaceOutput{}, call, ret)
	}
	wg.Wait()

	if n := readFailures.load(); n > 0 {
		err := fmt.Errorf("lincheck: %d reads failed on a store that was never closed or overloaded", n)
		return result{ops: len(h.ops()), err: err, detail: err.Error()}
	}
	if err := allOrNothing(ctx, batcher, reader, keys); err != nil {
		return result{ops: len(h.ops()), err: err, detail: err.Error()}
	}
	return searchKeyspace(h, keys, promised, o,
		"an atomic batch never appeared half applied to a reader",
		"every key's own history stayed linearizable across the batches, and a batch left "+
			"either all of its keys written or none of them")
}

// checkSnapshot asks whether a snapshot is one instant.
//
// One engine's snapshot was found this phase to be documented as an instant the
// table does not provide, and the mechanism is general rather than that
// engine's: [engine.Snapshotter] collects one atomic load per shard in a loop,
// so a view of several shards is several instants and a view of one shard is
// one. That is why the shard count is part of a subject and why [Subject.claim]
// reads the promise off it. What this function does is the same for both: a
// single writer walks the keyspace writing a rising tag, one key at a time,
// with each write returning before the next is called, and the views are
// recorded as reads of the whole keyspace. A view that shows a later key's new
// tag beside an earlier key's old one is a state the store was never in, and
// the model says so without being told which shard anything landed in.
//
// The refusal this records for a sharded subject is not a theoretical one. Run
// against a sharded table with the promise asserted anyway, this column finds
// such a view, and how often depends on how long the table takes to collect its
// pointers rather than on anything a caller did: a table whose reader has to
// announce itself on each shard leaves a wider window than one whose reader
// makes a plain load. The views it finds hold two adjacent states and never a
// value from a write that had not been called, so what the window straddles is
// a publication rather than a generation the table had already recycled. How
// wide the window is belongs to the machine and to the bake-off; what belongs
// here is that it exists and has been seen.
func checkSnapshot(st *opened, promised bool, o Options) result {
	if st.readMostly == nil {
		return result{detail: "this front end exposes no Snapshot method, so there is no view to record"}
	}
	probe := st.readMostly.Snapshot()
	if probe == nil {
		return result{detail: "the table under this front end produced no view"}
	}
	// Released at once. It is taken only to find out whether the method answers
	// at all, and a view held past that would keep the generations it was taken
	// from alive for the whole of the run below.
	probe.Release()

	keys := crossKeys("snap-", o.Keys)
	h := newKeyspaceHistory(keys)
	rec := newRecorder(o)
	rounds := o.crossOps()

	var wg sync.WaitGroup
	var unstable counter
	for client := 1; client <= o.crossReaders(); client++ {
		wg.Go(func() {
			for range rounds {
				call := rec.now()
				view := st.readMostly.Snapshot()
				state := encodeKeyspace(keys, func(_ int, k string) (string, bool) {
					return view.LoadString(k)
				})
				// A view read twice has to answer twice the same, or it is not
				// a view of anything. This is cheap and it is the one defect
				// the model below cannot see, because the model is only ever
				// shown one reading per view.
				again := encodeKeyspace(keys, func(_ int, k string) (string, bool) {
					return view.LoadString(k)
				})
				view.Release()
				ret := rec.now()
				if again != state {
					unstable.add(1)
					continue
				}
				h.record(client, keyspaceInput{kind: ksRead}, keyspaceOutput{state: state}, call, ret)
			}
		})
	}

	writeErr := writeRounds(h, st, rec, keys, rounds, "s")
	wg.Wait()

	if writeErr != nil {
		return failed("the store refused a write while snapshots were being taken", writeErr)
	}
	if n := unstable.load(); n > 0 {
		err := fmt.Errorf("lincheck: %d snapshots answered the same key twice with different values", n)
		return result{ops: len(h.ops()), err: err, detail: err.Error()}
	}
	return searchKeyspace(h, keys, promised, o,
		"no snapshot showed a combination of values the store was never in",
		"every key's own value in a snapshot was one the store held at some instant during it")
}

// checkConsistentRange asks the same question of an enumeration.
//
// It is [checkSnapshot] for the caller who never touches a snapshot directly
// and reads [iqkvs.CapConsistentScan] in the descriptor instead. The two are
// separate columns because they are separate promises to separate audiences,
// and because the enumeration is served through the portable API by both front
// ends while the snapshot is a method on one concrete type.
func checkConsistentRange(st *opened, promised bool, o Options) result {
	scanner, ok := st.ManagedStore.(iqkvs.Scanner)
	if !ok {
		return result{detail: "the store implements no Scanner, so there is no enumeration to record"}
	}

	keys := crossKeys("range-", o.Keys)
	opts := iqkvs.ScanOptions{Prefix: "range-", Values: true, Unbounded: true, Consistent: true}
	if _, err := scanState(context.Background(), scanner, keys, opts); err != nil {
		return result{detail: "the store refuses a consistent enumeration: " + err.Error()}
	}

	h := newKeyspaceHistory(keys)
	rec := newRecorder(o)
	rounds := o.crossOps()

	var wg sync.WaitGroup
	var refused counter
	for client := 1; client <= o.crossReaders(); client++ {
		wg.Go(func() {
			for range rounds {
				call := rec.now()
				state, err := scanState(context.Background(), scanner, keys, opts)
				ret := rec.now()
				if err != nil {
					refused.add(1)
					continue
				}
				h.record(client, keyspaceInput{kind: ksRead}, keyspaceOutput{state: state}, call, ret)
			}
		})
	}

	writeErr := writeRounds(h, st, rec, keys, rounds, "e")
	wg.Wait()

	if writeErr != nil {
		return failed("the store refused a write while enumerations were running", writeErr)
	}
	if n := refused.load(); n > 0 {
		err := fmt.Errorf("lincheck: %d consistent enumerations failed after the first one succeeded", n)
		return result{ops: len(h.ops()), err: err, detail: err.Error()}
	}
	return searchKeyspace(h, keys, promised, o,
		"no consistent enumeration returned a combination of values the store was never in",
		"every entry the enumeration returned carried a value the store held at some instant during the walk")
}

// writeRounds walks the keyspace writing a rising tag, one key at a time.
//
// It runs on the calling goroutine and never overlaps itself, so the real-time
// order of every write in the recording is total. That is what gives the
// cross-key question an answer: a reader that saw the later key change and not
// the earlier one has seen a state that no instant of this execution held, and
// with two writers it would merely have seen one of two orders that were both
// available.
func writeRounds(h *keyspaceHistory, st *opened, rec recorder, keys []string, rounds int, tag string) error {
	ctx := context.Background()
	for round := range rounds {
		value := tag + strconv.Itoa(round)
		for _, k := range keys {
			call := rec.now()
			if err := st.Set(ctx, k, []byte(value)); err != nil {
				// Returned rather than swallowed, because a writer that stopped
				// early leaves a history the readers were checked against and
				// the store was not, and that reads as a column that held.
				return err
			}
			h.record(0, keyspaceInput{kind: ksWrite, key: k, value: value}, keyspaceOutput{}, call, rec.now())
		}
	}
	return nil
}

// searchKeyspace runs the cross-key model where the subject promised the
// cross-key claim, and the per-key model always.
//
// The per-key search runs on both roads on purpose. Where the cross-key claim
// is promised it is a second opinion on the same recording, from a model that
// cannot express the stronger claim and so cannot be wrong in the same way.
// Where it is not promised it is the whole of what is checked, and it is what
// [Claim.Instead] names: a subject that offers a reader no instant across keys
// still offers one within each key, and that is a claim a search can hold it to.
func searchKeyspace(h *keyspaceHistory, keys []string, promised bool, o Options, heldCross, heldPerKey string) result {
	ops := h.ops()
	res := result{ops: len(ops)}

	if promised {
		if err := search(keyspaceModel(keys), ops, o.Budget); err != nil {
			res.err, res.detail = err, err.Error()
			return res
		}
	}
	if err := Check(h.perKey, o.Budget); err != nil {
		res.err, res.detail = err, err.Error()
		return res
	}

	detail := heldPerKey
	if promised {
		detail = heldCross + ", and " + heldPerKey
	}
	res.detail = detail + ", over " + strconv.Itoa(len(ops)) + " recorded operations on " +
		strconv.Itoa(len(keys)) + " keys"
	return res
}

// allOrNothing checks what an atomic batch leaves behind when nothing is racing
// it.
//
// This is the half of atomicity that holds for every subject here, including
// the ones a reader is not isolated from: a batch applies all of its keys or
// none of them. It is checked quietly, after the readers have stopped, because
// it is a statement about the store's final state rather than about any
// interleaving.
func allOrNothing(ctx context.Context, batcher iqkvs.AtomicBatcher, reader iqkvs.BatchReader, keys []string) error {
	items := make([]iqkvs.SetItem, len(keys))
	for i, k := range keys {
		items[i] = iqkvs.SetItem{Key: k, Value: []byte("settled")}
	}
	if err := batcher.AtomicSetMany(ctx, items); err != nil {
		return fmt.Errorf("lincheck: the settling batch write failed: %w", err)
	}
	got, err := reader.GetMany(ctx, keys, nil)
	state, ok := encodeResults(keys, got, err)
	if !ok {
		return fmt.Errorf("lincheck: reading the settled keys failed: %w", err)
	}
	want := encodeKeyspace(keys, func(int, string) (string, bool) { return "settled", true })
	if state != want {
		return fmt.Errorf("lincheck: an atomic batch with nothing racing it left %s rather than every key written",
			describeKeyspace(keys, state))
	}

	if err := batcher.AtomicDeleteMany(ctx, keys); err != nil {
		return fmt.Errorf("lincheck: the settling batch delete failed: %w", err)
	}
	got, err = reader.GetMany(ctx, keys, nil)
	state, ok = encodeResults(keys, got, err)
	if !ok {
		return fmt.Errorf("lincheck: reading the settled keys failed: %w", err)
	}
	if state != emptyKeyspace(keys) {
		return fmt.Errorf("lincheck: an atomic batch delete with nothing racing it left %s rather than nothing",
			describeKeyspace(keys, state))
	}
	return nil
}

// fieldOf renders one key's reading in the form [readField] reads back.
func fieldOf(value string, found bool) string {
	if !found {
		return absentMark
	}
	return value
}

// encodeResults renders a batch read as an encoded state, reporting false when
// the batch or any key in it failed.
//
// A failed operation is dropped rather than recorded, for the reason [convert]
// drops one: it may or may not have taken effect, and asserting either would
// manufacture a violation.
func encodeResults(keys []string, got []iqkvs.GetResult, err error) (string, bool) {
	if err != nil || len(got) != len(keys) {
		return "", false
	}
	for _, r := range got {
		if r.Err != nil {
			return "", false
		}
	}
	return encodeKeyspace(keys, func(i int, _ string) (string, bool) {
		return string(got[i].Value), got[i].Found
	}), true
}

// scanState reads the whole keyspace through an enumeration.
func scanState(ctx context.Context, scanner iqkvs.Scanner, keys []string, o iqkvs.ScanOptions) (string, error) {
	seen := make(map[string]string, len(keys))
	for entry, err := range scanner.Scan(ctx, o) {
		if err != nil {
			return "", err
		}
		seen[entry.Key] = string(entry.Value)
	}
	return encodeKeyspace(keys, func(_ int, k string) (string, bool) {
		v, ok := seen[k]
		return v, ok
	}), nil
}

// failed builds the result of a store refusing an operation the column needs.
func failed(what string, err error) result {
	return result{detail: what + ": " + err.Error(), err: fmt.Errorf("lincheck: %s: %w", what, err)}
}

// counter tallies something the readers saw.
//
// It is a mutex rather than an atomic because it is only touched on the paths
// that have already decided to discard a reading, which are the paths nothing
// here is trying to keep cheap.
type counter struct {
	mu sync.Mutex
	n  int
}

// add records n more.
func (c *counter) add(n int) {
	c.mu.Lock()
	c.n += n
	c.mu.Unlock()
}

// load returns the count, which is only read once every goroutine has stopped.
func (c *counter) load() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}
