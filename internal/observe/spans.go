package observe

import (
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errkind"
)

// The span names, which are the telemetry contract's and not each tracing library's idea of
// a good default.
//
// Six names for a store's whole surface, because a span name is a
// low-cardinality dimension in every backend that stores them and one per
// method would make a hundred. An operation with no name here gets metrics and
// no span, which is the same decision the design makes by naming six.
const (
	SpanGet      = "iqkvs.get"
	SpanSet      = "iqkvs.set"
	SpanDelete   = "iqkvs.delete"
	SpanBatchGet = "iqkvs.batch_get"
	SpanScan     = "iqkvs.scan"
	SpanWatch    = "iqkvs.watch"
)

// SpanName returns the span name for an operation, and whether it has one.
//
// The mapping is wider than the six names: a conditional write is a set, a
// compare-and-delete is a delete, and an existence check is a get, because what
// a span is for is the shape of the call rather than the method that made it.
func SpanName(op iqkvs.Operation) (string, bool) {
	switch op {
	case iqkvs.OpGet, iqkvs.OpExists, iqkvs.OpGetAndTouch, iqkvs.OpExpiration:
		return SpanGet, true
	case iqkvs.OpSet, iqkvs.OpCreate, iqkvs.OpReplace, iqkvs.OpCompareAndSwap,
		iqkvs.OpIncrement, iqkvs.OpSwap, iqkvs.OpTouch, iqkvs.OpPersist:
		return SpanSet, true
	case iqkvs.OpDelete, iqkvs.OpCompareAndDelete:
		return SpanDelete, true
	case iqkvs.OpGetMany:
		return SpanBatchGet, true
	case iqkvs.OpSetMany, iqkvs.OpDeleteMany:
		// A batch write is a set from a span's point of view: the
		// design names batch_get alone, and inventing batch_set here
		// would be this wrapper adding a name to the contract.
		return SpanSet, true
	case iqkvs.OpScan:
		return SpanScan, true
	case iqkvs.OpWatch:
		return SpanWatch, true
	default:
		// Transactions, images, clearing, flushing, counting and pinging. Each
		// gets metrics and no span, because the design names no span
		// for it.
		return "", false
	}
}

// OperationName is the low-cardinality label an operation is counted under.
//
// It is [iqkvs.Operation.String], named here so that the three modules use one
// spelling and a recorder never reaches for the method itself, which would let
// one of them lower-case it and the other not.
func OperationName(op iqkvs.Operation) string { return op.String() }

// KindOf classifies a failure, through the reader the wrapper itself uses.
//
// It is here so that a recorder which needs a classification outside an event,
// such as one setting a span's status, reaches the same judgement the metrics
// reached rather than a second one written beside it.
func KindOf(err error) iqkvs.ErrorKind { return errkind.Of(err) }

// ResultClass is the low-cardinality label a result is counted under.
//
// Four values and not the error's text, which is one of the telemetry contract's forbidden
// labels: an error string is unbounded, may carry an address or a credential,
// and would turn one counter into a new time series per distinct failure.
func ResultClass(ev Event) string {
	switch {
	case !ev.Failed && ev.Read && !ev.Found:
		return "miss"
	case !ev.Failed:
		return "ok"
	case ev.Kind == iqkvs.KindInvalid || ev.Kind == iqkvs.KindUnsupported ||
		ev.Kind == iqkvs.KindConflict:
		// The caller's request rather than the backend, which is the
		// distinction an operator reads first: one of these is a deployment
		// problem and the other is a bug in the program.
		return "rejected"
	default:
		return "error"
	}
}
