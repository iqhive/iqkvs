package retry

import (
	"os"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
)

// page is the documentation this wrapper publishes, read from the repository
// rather than restated here.
const page = "../../docs/middleware/retry.md"

// documented maps the method names the page's table uses to the operations the
// gate is keyed by. It is written out because the two vocabularies are
// genuinely different: a page names methods, because that is what a reader
// calls, and the gate names operations, because that is what an error carries.
func documented() map[string]iqkvs.Operation {
	return map[string]iqkvs.Operation{
		"Get":              iqkvs.OpGet,
		"Exists":           iqkvs.OpExists,
		"GetMany":          iqkvs.OpGetMany,
		"Scan":             iqkvs.OpScan,
		"Len":              iqkvs.OpLen,
		"Bytes":            iqkvs.OpBytes,
		"Expiration":       iqkvs.OpExpiration,
		"Ping":             iqkvs.OpPing,
		"Set":              iqkvs.OpSet,
		"Delete":           iqkvs.OpDelete,
		"SetMany":          iqkvs.OpSetMany,
		"DeleteMany":       iqkvs.OpDeleteMany,
		"Touch":            iqkvs.OpTouch,
		"Persist":          iqkvs.OpPersist,
		"Create":           iqkvs.OpCreate,
		"Replace":          iqkvs.OpReplace,
		"CompareAndSwap":   iqkvs.OpCompareAndSwap,
		"CompareAndDelete": iqkvs.OpCompareAndDelete,
		"Increment":        iqkvs.OpIncrement,
		"Swap":             iqkvs.OpSwap,
		"GetAndTouch":      iqkvs.OpGetAndTouch,
		"Txn":              iqkvs.OpTxn,
	}
}

// TestThePageAndTheGateSayTheSameThing is what stops the documentation from
// being a second implementation that drifts.
//
// The page's table is the thing a caller reads before deciding whether to put
// this wrapper in front of their writes, so a row that says an operation is
// retried when the gate refuses it, or the other way round, is worse than no
// page at all.
func TestThePageAndTheGateSayTheSameThing(t *testing.T) {
	retried, refused := tableOf(t)
	if len(retried) == 0 || len(refused) == 0 {
		t.Fatalf("the page's table was not found: %d retried, %d refused", len(retried), len(refused))
	}

	names := documented()
	gate := rules()

	for _, column := range []struct {
		methods []string
		again   bool
		where   string
	}{
		{retried, true, "the retried column"},
		{refused, false, "the not-retried column"},
	} {
		for _, method := range column.methods {
			op, known := names[method]
			if !known {
				t.Errorf("%s names %s, which this test cannot map to an operation", column.where, method)
				continue
			}
			if got := gate[op].again; got != column.again {
				t.Errorf("%s names %s and the gate says again=%v: %s",
					column.where, method, got, gate[op].reason)
			}
		}
	}

	// And the other direction, which is the one a page drifts in: an operation
	// the gate retries and the page does not mention is a promise nobody made
	// and a caller cannot rely on.
	listed := map[iqkvs.Operation]bool{}
	for _, method := range append(append([]string{}, retried...), refused...) {
		if op, known := names[method]; known {
			listed[op] = true
		}
	}
	for op, r := range gate {
		if r.again && !listed[op] {
			t.Errorf("the gate retries %v and the page's table does not name it", op)
		}
	}
}

// tableOf returns the two columns of the page's table of operations.
func tableOf(t *testing.T) (retried, refused []string) {
	t.Helper()

	raw, err := os.ReadFile(page)
	if err != nil {
		t.Fatalf("the page this wrapper publishes could not be read: %v", err)
	}

	advance, finish := sequtil.Pull(compatLines(string(raw)))
	defer finish()
	for {
		line, available := advance()
		if !available {
			break
		}

		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "| `") {
			continue
		}
		columns := strings.Split(strings.Trim(line, "|"), "|")
		if len(columns) != 2 {
			t.Fatalf("a row of the table has %d columns: %s", len(columns), line)
		}
		retried = append(retried, identifiers(columns[0])...)
		refused = append(refused, identifiers(columns[1])...)

	}
	finish()

	return retried, refused
}

// identifiers returns the backticked names in one cell.
func identifiers(cell string) []string {
	var out []string
	for i, part := range strings.Split(cell, "`") {
		if i%2 == 1 && part != "" {
			out = append(out, part)
		}
	}
	return out
}

// TestEveryOperationHasARule holds the gate to the root package's own list, so
// that an operation added there and forgotten here fails a test rather than
// being silently refused for ever.
func TestEveryOperationHasARule(t *testing.T) {
	gate := rules()
	for op := iqkvs.OpUnknown; int(op) < operationCount; op++ {
		r, ok := gate[op]
		if !ok {
			t.Errorf("%v has no rule, so it is refused by default and nobody said why", op)
			continue
		}
		if r.reason == "" {
			t.Errorf("%v has a rule with no reason", op)
		}
	}
	if len(gate) != operationCount {
		t.Errorf("the gate has %d rules and the root package declares %d operations",
			len(gate), operationCount)
	}
}
