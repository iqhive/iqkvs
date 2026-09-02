package kvtest

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// OpKind names an operation in a recorded history.
type OpKind uint8

// The operations a history records. They are the ones every store supports, so
// that a history from one store can be checked the same way as a history from
// another.
const (
	// OpGet read a key.
	OpGet OpKind = iota
	// OpSet wrote a key.
	OpSet
	// OpDelete removed a key.
	OpDelete
)

// String returns the operation's name.
func (k OpKind) String() string {
	switch k {
	case OpSet:
		return "set"
	case OpDelete:
		return "delete"
	default:
		return "get"
	}
}

// Op is one operation as it happened.
//
// Both the moment the call was made and the moment it returned are recorded,
// because that pair is what makes a history checkable: an operation may have
// taken effect at any instant between them, and a history is linearizable if
// some choice of instants produces a sequential execution that the model
// accepts.
type Op struct {
	// Client identifies the goroutine that issued the operation.
	Client int
	// Kind, Key and Input describe what was asked for.
	Kind  OpKind
	Key   string
	Input string
	// Output and Found describe what came back.
	Output string
	Found  bool
	// Err is the error, if any. An operation that failed is excluded from the
	// linearizability check: it may or may not have taken effect, and a
	// checker that assumed either would report a violation that is not one.
	Err error
	// Call and Return are the moments the call was made and returned, as
	// nanoseconds from an arbitrary origin.
	Call, Return int64
}

// String renders one operation for a failure message.
func (o Op) String() string {
	s := fmt.Sprintf("c%d %s(%q", o.Client, o.Kind, o.Key)
	if o.Kind == OpSet {
		s += ", " + strconv.Quote(o.Input)
	}
	s += ")"
	switch {
	case o.Err != nil:
		s += " = error"
	case o.Kind == OpGet && o.Found:
		s += " = " + strconv.Quote(o.Output)
	case o.Kind == OpGet:
		s += " = miss"
	}
	return fmt.Sprintf("%s  [%d, %d]", s, o.Call, o.Return)
}

// History is a recorded sequence of concurrent operations.
type History struct {
	mu  sync.Mutex
	ops []Op
}

// Record adds an operation. It is safe to call from several goroutines.
func (h *History) Record(op Op) {
	h.mu.Lock()
	h.ops = append(h.ops, op)
	h.mu.Unlock()
}

// Ops returns the operations, ordered by the moment they were called.
func (h *History) Ops() []Op {
	h.mu.Lock()
	defer h.mu.Unlock()

	out := append([]Op(nil), h.ops...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].Call < out[j].Call })
	return out
}

// Len returns the number of operations recorded.
func (h *History) Len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.ops)
}

// ByKey splits the history into one history per key.
//
// Every store here is a set of independent registers: no operation reads or
// writes two keys at once, so a whole history is linearizable exactly when
// each key's history is. Splitting turns one intractable search into many
// small ones, which is what makes a standard-library checker possible at all.
func (h *History) ByKey() map[string]*History {
	out := map[string]*History{}
	for _, op := range h.Ops() {
		k := out[op.Key]
		if k == nil {
			k = &History{}
			out[op.Key] = k
		}
		k.ops = append(k.ops, op)
	}
	return out
}

// RunConcurrent drives a store from several goroutines and records what
// happened.
//
// The operations are drawn from a seeded generator, so a failing run can be
// reproduced from its seed, and the key space is deliberately tiny: a violation
// needs two operations on one key to overlap, and a large key space makes that
// rare enough to hide.
func RunConcurrent(tb testing.TB, store iqkvs.Store, clients, opsPerClient int, seed uint64) *History {
	tb.Helper()

	const keys = 4
	h := &History{}
	origin := time.Now()
	ctx := context.Background()

	var wg sync.WaitGroup
	for client := range clients {
		// The stream is seeded from the client number so that a failing run
		// can be reproduced from its seed alone.
		stream := uint64(max(client, 0))
		wg.Go(func() {
			r := rand.New(rand.NewPCG(seed, stream))
			for i := range opsPerClient {
				key := "k" + strconv.Itoa(r.IntN(keys))
				op := Op{Client: client, Key: key}

				switch r.IntN(4) {
				case 0:
					value := fmt.Sprintf("c%d-%d", client, i)
					op.Kind, op.Input = OpSet, value
					op.Call = time.Since(origin).Nanoseconds()
					op.Err = store.Set(ctx, key, []byte(value))
				case 1:
					op.Kind = OpDelete
					op.Call = time.Since(origin).Nanoseconds()
					op.Err = store.Delete(ctx, key)
				default:
					op.Kind = OpGet
					op.Call = time.Since(origin).Nanoseconds()
					v, found, err := store.Get(ctx, key)
					op.Output, op.Found, op.Err = string(v), found, err
				}
				op.Return = time.Since(origin).Nanoseconds()
				h.Record(op)
			}
		})
	}
	wg.Wait()
	return h
}

// CheckLinearizable reports whether a history could have happened.
//
// It splits the history by key and checks each one against a register: a get
// returns the value of the most recent set, or a miss if the most recent
// operation was a delete or there was none. A history passes if, for every key,
// there is some order of the overlapping operations consistent with that.
//
// The search is exponential in the number of operations that overlap. It
// remembers every configuration it has found no way on from, which keeps a
// history of heavily overlapping operations, such as a coarse clock records,
// to the configurations that differ; it refuses a history longer than the
// limit, and it gives up with an error that says it could not decide after a
// fixed number of configurations, rather than appear to hang either way. For
// longer or richer histories, dev/lincheck runs the same histories through
// Porcupine.
func CheckLinearizable(h *History) error {
	const limit = 200

	// Every key is checked, in order, and a key no order explains is reported
	// ahead of one the search could not decide: an undecided key says nothing
	// about the others, and returning it first would hide a violation.
	byKey := h.ByKey()
	keys := make([]string, 0, len(byKey))
	for key := range byKey {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var undecided error
	for _, key := range keys {
		ops := usable(byKey[key].Ops())
		if len(ops) > limit {
			return fmt.Errorf(
				"kvtest: the history for key %q has %d operations; this checker handles %d, use dev/lincheck for more",
				key, len(ops), limit)
		}
		err := linearizableRegister(ops)
		switch {
		case err == nil:
		case errors.Is(err, ErrUndecided):
			if undecided == nil {
				undecided = fmt.Errorf("key %q: %w", key, err)
			}
		default:
			return fmt.Errorf("key %q: %w", key, err)
		}
	}
	return undecided
}

// usable drops the operations a checker cannot reason about.
//
// An operation that returned an error may or may not have taken effect. Both
// possibilities are consistent with some execution, so including it as either
// would report a violation that is not one.
func usable(ops []Op) []Op {
	out := ops[:0:0]
	for _, op := range ops {
		if op.Err == nil {
			out = append(out, op)
		}
	}
	return out
}

// state is a register: a value, or nothing.
type state struct {
	value   string
	present bool
}

// apply runs one operation against the register, reporting whether the result
// the store actually returned is consistent with it.
func (s state) apply(op Op) (state, bool) {
	switch op.Kind {
	case OpSet:
		return state{value: op.Input, present: true}, true
	case OpDelete:
		return state{}, true
	default:
		return s, op.Found == s.present && (!op.Found || op.Output == s.value)
	}
}

// linearizableRegister runs the Wing and Gong search over one key's history.
//
// The idea is short even though the code is not. Take the operation that
// returns earliest among those already called. If it can be linearized here,
// remove it and carry on with the rest; if the rest then fails, put it back and
// try the next candidate. An operation cannot be linearized before another has
// returned if the other returned before it was called, which is what bounds the
// search: only genuinely overlapping operations have a choice.
// searchBudget is how many configurations the search visits before it gives
// up undecided, a few seconds' search even under the race detector. With
// failed configurations remembered, a history this package records on a fine
// clock is decided in a few thousand.
const searchBudget = 1 << 20

// ErrUndecided is what [CheckLinearizable] wraps when it could not decide a
// history within its search budget. It is no verdict: the history may be
// linearizable or not, and dev/lincheck, whose Porcupine search is not
// bounded this way, can decide it. A history whose operations mostly overlap,
// as a clock too coarse to order them records, is the usual cause.
var ErrUndecided = errors.New("kvtest: the linearizability search ran out of budget")

func linearizableRegister(ops []Op) error {
	if len(ops) == 0 {
		return nil
	}
	// A read that found a value needs a write of that value that began
	// before the read returned. The search would refute a history without
	// one only by trying every order, which for operations that all overlap
	// is more than it can afford, so the condition is checked first.
	sorted := append([]Op(nil), ops...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Call < sorted[j].Call })
	listing := func() string {
		var b []byte
		for _, op := range sorted {
			b = append(b, "\n  "...)
			b = append(b, op.String()...)
		}
		return string(b)
	}

	for _, read := range ops {
		if read.Kind != OpGet || !read.Found {
			continue
		}
		written := false
		for _, w := range ops {
			if w.Kind == OpSet && w.Input == read.Output && w.Call <= read.Return {
				written = true
				break
			}
		}
		if !written {
			return fmt.Errorf("a read by client %d found a value no write of the key that began before the read returned could have produced:%s", read.Client, listing())
		}
	}

	done := make([]bool, len(sorted))
	// failed holds every configuration, the set of operations already placed
	// and the register's state after them, from which no ordering of the rest
	// succeeded. The time bound a configuration carries is the latest call
	// among its placed operations, so the pair determines it, and a
	// configuration that failed once fails again: without this memory a history
	// whose operations mostly overlap, as a coarse clock records them, is
	// searched once for every order in which the same set can be placed.
	type configuration struct {
		placed [4]uint64
		state
	}
	failed := map[configuration]bool{}
	var placed [4]uint64
	explored := 0
	undecided := false
	var search func(s state, at int64, remaining int) bool
	search = func(s state, at int64, remaining int) bool {
		if remaining == 0 {
			return true
		}
		if undecided {
			return false
		}
		here := configuration{placed: placed, state: s}
		if failed[here] {
			return false
		}
		if explored++; explored > searchBudget {
			undecided = true
			return false
		}
		// The earliest return among the operations still to be placed. Nothing
		// may be linearized after it without contradicting real time.
		earliestReturn := int64(-1)
		for i, op := range sorted {
			if !done[i] && (earliestReturn < 0 || op.Return < earliestReturn) {
				earliestReturn = op.Return
			}
		}

		for i, op := range sorted {
			if done[i] || op.Call > earliestReturn || op.Return < at {
				continue
			}
			next, ok := s.apply(op)
			if !ok {
				continue
			}
			done[i] = true
			placed[i/64] |= 1 << (i % 64)
			if search(next, max(at, op.Call), remaining-1) {
				return true
			}
			done[i] = false
			placed[i/64] &^= 1 << (i % 64)
		}
		if !undecided {
			failed[here] = true
		}
		return false
	}

	if search(state{}, 0, len(sorted)) {
		return nil
	}
	if undecided {
		return fmt.Errorf("%w: %d operations were searched through %d configurations without an answer; dev/lincheck checks such a history", ErrUndecided, len(sorted), searchBudget)
	}
	return fmt.Errorf("no ordering of these operations is consistent with a register:%s", listing())
}
