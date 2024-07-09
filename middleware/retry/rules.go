package retry

import "github.com/iqhive/iqkvs"

// operationCount is one past the last operation the root package declares. The
// gate is an array of this size, so an operation added to the root without a
// row here would index out of it, which a test holds rather than the runtime.
const operationCount = int(iqkvs.OpLoadImage) + 1

// rule is one operation's answer and the reason for it.
//
// The reason is not decoration. the wrapper contract licenses a retry for idempotent
// operations only, and idempotency is a property of the operation rather than
// of the failure, so this table is where the judgement lives and it should be
// readable as an argument rather than as a list.
type rule struct {
	again  bool
	reason string
}

// rules is the gate: every operation the root package declares, with whether
// this wrapper will attempt it again.
//
// Absence is not a permission. The array the wrapper holds is built from this
// table and is false everywhere the table does not say otherwise, so an
// operation added to the root package and forgotten here is refused rather than
// retried, which is the direction that cannot corrupt anything.
func rules() map[iqkvs.Operation]rule {
	const (
		read = "a read returns what is there; repeating it returns what is there again"
		same = "repeating it reaches the same state, provided nobody else wrote to the key in between, " +
			"which is a caveat this wrapper cannot check and the documentation states"
	)

	return map[iqkvs.Operation]rule{
		iqkvs.OpGet:        {true, read},
		iqkvs.OpExists:     {true, read},
		iqkvs.OpGetMany:    {true, read},
		iqkvs.OpScan:       {true, read + "; the retry is of establishing the scan, not of a scan already yielding"},
		iqkvs.OpLen:        {true, read},
		iqkvs.OpBytes:      {true, read},
		iqkvs.OpExpiration: {true, read},
		iqkvs.OpPing:       {true, "a ping has no effect at all, which is the whole of what it is for"},

		iqkvs.OpSet:        {true, same},
		iqkvs.OpDelete:     {true, same + "; deleting an absent key is not an error, so a repeat is not one either"},
		iqkvs.OpSetMany:    {true, same + "; a batch that was partly applied is refused separately"},
		iqkvs.OpDeleteMany: {true, same + "; a batch that was partly applied is refused separately"},
		iqkvs.OpTouch:      {true, same + "; the expiry is set to the same instant relative to the retry"},
		iqkvs.OpPersist:    {true, same},

		iqkvs.OpCreate: {false, "a create that failed without reaching the backend may be retried and reports created; " +
			"the same call whose reply was lost is ambiguous, and a retry reports not created for a key this " +
			"caller did create, which is a wrong answer rather than a duplicated effect"},
		iqkvs.OpReplace: {false, "a replace reports whether the key was there, and a retry after the first " +
			"attempt took effect reports the state the first attempt left"},
		iqkvs.OpCompareAndSwap: {false, "the second attempt compares against a version the first attempt may have " +
			"moved, so it reports a conflict that did not happen"},
		iqkvs.OpCompareAndDelete: {false, "as for compare-and-swap: the second attempt asks about a state the " +
			"first may have changed"},
		iqkvs.OpIncrement: {false, "an increment applied twice is a different number, which is the plainest case " +
			"in this table and the reason the error and retry model exists"},
		iqkvs.OpSwap: {false, "a swap returns the value it replaced, and the second attempt returns the value the " +
			"first attempt wrote"},
		iqkvs.OpGetAndTouch: {false, "it writes an expiry and reports a value, so it carries both a repeated " +
			"effect and a changed answer"},
		iqkvs.OpTxn: {false, "a transaction's function may have run, and this wrapper cannot see what it did or " +
			"whether running it again is safe"},

		iqkvs.OpUnknown: {false, "nothing is known about it, which is the one case where the safe answer is obvious"},
		iqkvs.OpWatch: {false, "re-establishing a subscription loses whatever happened between the attempts, and " +
			"a caller who saw no event cannot tell that from nothing having happened"},
		iqkvs.OpClear: {false, "it destroys everything; a retry after a partial failure destroys what somebody " +
			"wrote in between, which for a set is one key and for this is the store"},
		iqkvs.OpFlush: {false, "a flush is a durability barrier whose meaning is a moment in time, and a second " +
			"one is a different moment rather than the same one again"},
		iqkvs.OpOpen:  {false, "opening is the caller's own call and belongs to the code that chose the backend"},
		iqkvs.OpClose: {false, "a close that failed may have released the resources anyway"},
		iqkvs.OpSaveImage: {false, "it writes to a caller's writer, and the bytes already written are not " +
			"taken back by a second attempt"},
		iqkvs.OpLoadImage: {false, "it reads from a caller's reader, which a second attempt cannot rewind"},
	}
}
