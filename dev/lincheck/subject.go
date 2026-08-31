package lincheck

import (
	"errors"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
)

// opened is a store behind the front end that built it, with the front end's
// own additions still reachable.
//
// The portable [iqkvs.Store] is not enough for this matrix, because the one
// operation the snapshot column exists to check is a method on the concrete
// read-mostly type and is reachable through no interface. Keeping the concrete
// front end beside the interface is what lets every other column go through the
// portable API, which is the API a caller has, while the snapshot column
// reaches the method a caller of that front end has.
type opened struct {
	iqkvs.ManagedStore

	// readMostly is the front end when the subject named that role, and nil
	// otherwise. Nil is the answer the snapshot column wants: a balanced store
	// offers no snapshot however capable the table under it is.
	readMostly *memory.ReadMostly
}

// open builds the subject's store.
//
// It returns an error rather than panicking on a pair that cannot work, which
// the constructors do, because the matrix is meant to record an unbuildable
// pair as a cell rather than to stop the run at it.
func (s Subject) open() (*opened, error) {
	cfg := s.Config()
	if err := cfg.Validate(s.Role.defaultEngine()); err != nil {
		return nil, fmt.Errorf("lincheck: %s cannot be built: %w", s, err)
	}
	if s.Role == ReadMostly {
		rm := memory.NewReadMostly(cfg)
		return &opened{ManagedStore: rm, readMostly: rm}, nil
	}
	return &opened{ManagedStore: memory.NewBalanced(cfg)}, nil
}

// descriptor returns the store's own description of itself.
//
// The front ends publish one, so the fallback in [iqkvs.Inspect] is never taken
// here. Going through it anyway keeps the matrix reading the descriptor the way
// a caller does rather than through a type assertion of its own.
func (o *opened) descriptor() iqkvs.Descriptor { return iqkvs.Inspect(o.ManagedStore) }

// errUnbuildable is the error a subject that cannot be built reports.
//
// It carries the pair rather than a bare sentinel, because the only thing a
// caller can do about it is change the engine or the role and the message is
// what tells them which two were asked for.
func errUnbuildable(s Subject) error {
	return fmt.Errorf("lincheck: %s cannot be built: this engine cannot serve this front end", s)
}

// Check runs one cell of the matrix and reports what it found.
//
// A cell whose property the subject does not promise is recorded rather than
// run, which is the design's own instruction: an engine held to a
// promise it never made would fail for keeping its own contract, and a blank
// where the refusal should be is the thing the next reader disproves in ten
// minutes. What the matrix checks in the refusal's place is in
// [Claim.Instead], and it is checked: the weaker claim is a claim.
func (s Subject) Check(p Property, o Options) Cell {
	cell := Cell{Subject: s, Property: p}
	if !s.Buildable() {
		cell.Outcome = Unbuildable
		cell.Detail = "this engine cannot serve this front end, so there is no store to record from"
		return cell
	}

	st, err := s.open()
	if err != nil {
		cell.Outcome = Unbuildable
		cell.Detail = err.Error()
		cell.Err = err
		return cell
	}
	defer func() { _ = st.Close() }()

	cell.Claim = s.claim(p, st.descriptor())

	var res result
	switch p {
	case SingleKey:
		res = checkSingleKey(st, o)
	case Publication:
		res = checkPublication(st, o)
	case AtomicBatch:
		res = checkAtomicBatch(st, cell.Claim.Promised, o)
	case SnapshotInstant:
		res = checkSnapshot(st, cell.Claim.Promised, o)
	case ConsistentRange:
		res = checkConsistentRange(st, cell.Claim.Promised, o)
	case EventStream:
		res = checkEventStream(st, o)
	default:
		res = result{detail: "no check is wired for this property"}
	}

	cell.Ops = res.ops
	cell.Detail = res.detail
	cell.Err = res.err
	cell.Outcome = outcomeOf(cell.Claim, res)
	return cell
}

// result is what one check found, before it is turned into an outcome.
//
// The check reports what it saw and the promise decides what that means,
// because the same observation is a failure for a subject that promised the
// property and a recorded refusal for one that did not, and a check that knew
// which it was talking to would be two checks.
type result struct {
	ops    int
	detail string
	err    error
}

// outcomeOf turns a check's finding into a cell's outcome.
//
// An unfinished search is never a violation, for the reason [TimeoutError]
// gives. A check that could not be run at all, because the operation is not
// reachable through this front end or the option is refused, reports no error
// and no operations, and that is [NotPromised] rather than a pass: a column
// nothing ran in must not read as a column that held.
//
// A subject that does not promise the property is still held to the weaker
// claim [Claim.Instead] names, and breaking that is a violation like any other.
// The alternative would be a cell that swallowed a real failure because the
// engine had declined the stronger question, which is the shape of oversight
// this matrix exists to remove rather than to add.
func outcomeOf(c Claim, res result) Outcome {
	var unfinished *TimeoutError
	switch {
	case errors.As(res.err, &unfinished):
		return Unfinished
	case res.err != nil:
		return Violated
	case !c.Promised:
		return NotPromised
	case res.ops == 0:
		return NotChecked
	default:
		return Held
	}
}

// Run checks every property of every subject and returns the whole matrix.
//
// It is one pass and not a goroutine per cell. The searches are the expensive
// part and Porcupine already parallelises a partitioned one internally, so
// running cells alongside each other would multiply that by the number of
// subjects on a machine this repository has promised not to take over.
func Run(subjects []Subject, properties []Property, o Options) []Cell {
	out := make([]Cell, 0, len(subjects)*len(properties))
	for _, s := range subjects {
		for _, p := range properties {
			out = append(out, s.Check(p, o))
		}
	}
	return out
}
