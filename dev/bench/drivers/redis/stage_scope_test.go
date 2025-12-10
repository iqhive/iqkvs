package redisbench

import (
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"testing"
)

func TestTheFirstStageRunsOnlyItsDeliveredScope(t *testing.T) {
	s, ok := suites.Lookup("redis")
	if !ok {
		t.Fatal("missing suite")
	}
	cells := benchCells()
	if s.Cells != 2*len(cells) {
		t.Fatalf("registration counts %d cells, benchmark has %d arms", s.Cells, 2*len(cells))
	}
	for _, p := range cells {
		if p.Parallel != 1 || p.Topology != harness.RemoteStandalone || libraryOf(p) != rueidisLibrary {
			t.Error("cell outside the delivered first stage", p.Name())
		}
	}
}
