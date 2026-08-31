// Package lincheck checks recorded histories with Porcupine.
//
// kvtest ships a standard-library checker so that a linearizability failure is
// visible to anybody running the tests without adding a dependency to the
// library. That checker searches naively and is limited to short histories.
// This package runs the same histories through Porcupine, which searches the
// same space with the partitioning and memoisation that make longer ones
// tractable, and which produces a visualisation when a check fails.
//
// It lives in the development module because it is the only thing here that
// needs a third-party dependency to do its job, and the library's promise is
// that a consumer inherits none.
package lincheck

import (
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/iqhive/iqkvs/kvtest"
)

// input is what one operation asked for.
//
// The key travels with the input because Porcupine's Operation has nowhere
// else to put it, and the partition function needs it to split the history
// into one register per key.
type input struct {
	key   string
	kind  kvtest.OpKind
	value string
}

// output is what came back.
type output struct {
	value string
	found bool
}

// register is the model every key is checked against: a value, or nothing.
//
// It is deliberately the same model the standard-library checker uses. Two
// checkers agreeing is only evidence if they are checking the same claim.
func register() porcupine.Model {
	return porcupine.Model{
		Init: func() any { return output{} },
		Step: func(st, in, out any) (bool, any) {
			s := st.(output)
			i := in.(input)
			o := out.(output)

			switch i.kind {
			case kvtest.OpSet:
				return true, output{value: i.value, found: true}
			case kvtest.OpDelete:
				return true, output{}
			default:
				return o.found == s.found && (!o.found || o.value == s.value), s
			}
		},
		Equal: func(a, b any) bool { return a.(output) == b.(output) },
		DescribeOperation: func(in, out any) string {
			i := in.(input)
			o := out.(output)
			switch i.kind {
			case kvtest.OpSet:
				return "set(" + strconv.Quote(i.value) + ")"
			case kvtest.OpDelete:
				return "delete()"
			case kvtest.OpGet:
				if o.found {
					return "get() = " + strconv.Quote(o.value)
				}
				return "get() = miss"
			default:
				return "unknown"
			}
		},
		Partition: partitionByKey,
	}
}

// partitionByKey splits a history into one problem per key.
//
// Every key is an independent register, so the search splits, and this is the
// whole reason a history of any size is checkable at all. It is a function
// rather than a closure because the event stream is checked against a different
// model that partitions the same way: what makes a per-key split sound is that
// no operation in either model reads or writes two keys, and that is a property
// of the operations rather than of the model over them.
func partitionByKey(ops []porcupine.Operation) [][]porcupine.Operation {
	byKey := map[string][]porcupine.Operation{}
	var order []string
	for _, op := range ops {
		key := op.Input.(input).key
		if _, seen := byKey[key]; !seen {
			order = append(order, key)
		}
		byKey[key] = append(byKey[key], op)
	}
	sort.Strings(order)
	out := make([][]porcupine.Operation, 0, len(order))
	for _, k := range order {
		out = append(out, byKey[k])
	}
	return out
}

// Check reports whether a history is linearizable, within a time budget.
//
// An answer of "the search did not finish" is not the same as "the history is
// wrong", and the two are reported differently: treating a timeout as a failure
// turns a slow machine into a broken build.
func Check(h *kvtest.History, budget time.Duration) error {
	return search(register(), convert(h), budget)
}

// search runs one model over one history and turns Porcupine's three answers
// into this package's two errors and a nil.
//
// It is separate from [Check] because the matrix checks claims that no register
// can express. A snapshot that is one instant and a batch that is indivisible
// are both statements about several keys at once, so they are checked against a
// model of the whole keyspace rather than one per key, and the only thing the
// two have in common is what the three results mean.
func search(model porcupine.Model, ops []porcupine.Operation, budget time.Duration) error {
	if len(ops) == 0 {
		return nil
	}

	result, info := porcupine.CheckOperationsVerbose(model, ops, budget)
	switch result {
	case porcupine.Ok:
		return nil
	case porcupine.Illegal:
		return &ViolationError{Info: info, Ops: len(ops)}
	default:
		return &TimeoutError{Budget: budget, Ops: len(ops)}
	}
}

// ViolationError reports a history no ordering can explain.
type ViolationError struct {
	// Info carries the data Porcupine needs to render a visualisation.
	Info porcupine.LinearizationInfo
	// Ops is how many operations were in the history.
	Ops int
}

func (e *ViolationError) Error() string {
	return fmt.Sprintf("lincheck: no ordering of the %d recorded operations is linearizable", e.Ops)
}

// TimeoutError reports a search that ran out of time.
type TimeoutError struct {
	Budget time.Duration
	Ops    int
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf(
		"lincheck: the search over %d operations did not finish within %v; this is not a violation, it is an unfinished search",
		e.Ops, e.Budget)
}

// convert turns a recorded history into Porcupine's form.
//
// Operations that returned an error are dropped: one that failed may or may not
// have taken effect, and asserting either would manufacture a violation.
//
// The key is carried inside the input, because Porcupine's Operation has
// nowhere else for it and the partition function needs it.
func convert(h *kvtest.History) []porcupine.Operation {
	var out []porcupine.Operation
	for _, op := range h.Ops() {
		if op.Err != nil {
			continue
		}
		out = append(out, porcupine.Operation{
			ClientId: op.Client,
			Input:    input{key: op.Key, kind: op.Kind, value: op.Input},
			Output:   output{value: op.Output, found: op.Found},
			Call:     op.Call,
			Return:   op.Return,
		})
	}
	return out
}
