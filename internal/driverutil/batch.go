package driverutil

import "github.com/iqhive/iqkvs"

// Chunk splits a batch into pieces a backend will accept.
//
// Backends cap the number of operations in one request, and a driver that sends
// more gets an error whose text says nothing useful about which items were
// affected. Splitting first, and documenting that it happens, is the difference
// between a batch that works at any size and one that works until somebody
// passes a big enough slice.
func Chunk(total, maxPerRequest int) [][2]int {
	if total <= 0 {
		return nil
	}
	if maxPerRequest <= 0 || total <= maxPerRequest {
		return [][2]int{{0, total}}
	}

	chunks := make([][2]int, 0, (total+maxPerRequest-1)/maxPerRequest)
	for start := 0; start < total; start += maxPerRequest {
		end := min(start+maxPerRequest, total)
		chunks = append(chunks, [2]int{start, end})
	}
	return chunks
}

// CollectBatchErrors turns per-item failures into one error naming their
// positions.
//
// Positions rather than keys, so the error can be logged without disclosing
// what was being stored.
//
// The failure it carries is an ambiguous one where any item's was. A caller
// reads that one failure to decide whether to send the batch again, and an
// item certain not to have been written would hide one that may have been.
func CollectBatchErrors(errs []error) error {
	var (
		failed    []int
		carried   error
		succeeded int
	)
	for i, err := range errs {
		if err != nil {
			failed = append(failed, i)
			if carried == nil || (iqkvs.IsAmbiguous(err) && !iqkvs.IsAmbiguous(carried)) {
				carried = err
			}
			continue
		}
		succeeded++
	}
	if len(failed) == 0 {
		return nil
	}
	return &iqkvs.BatchError{
		Indexes: failed,
		Partial: succeeded > 0,
		Err:     carried,
	}
}

// AlignResults reports whether a backend's replies line up with the request.
//
// A batch reply that has lost or reordered an item is a correctness problem,
// not a formatting one: the caller matches results to inputs by position, so a
// misalignment attributes one key's value to another. Checking costs a
// comparison per item and catches a class of bug that is otherwise found in
// production.
func AlignResults(keys []string, results []iqkvs.GetResult) bool {
	if len(keys) != len(results) {
		return false
	}
	for i := range keys {
		if results[i].Key != keys[i] {
			return false
		}
	}
	return true
}
