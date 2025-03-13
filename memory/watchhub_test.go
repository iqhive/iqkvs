package memory

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// A subscription that reaches a hub after the hub has been closed, which is a
// watch racing the close of its store, is told the store is closed rather than
// left waiting for events nobody will publish. A hub given no depth of its own
// takes the default one.
func TestAWatchThatReachesAClosedHubIsToldItIsClosed(t *testing.T) {
	h := newWatchHub(0)
	if h.buffer != iqkvs.DefaultWatchBuffer {
		t.Errorf("a hub given no depth holds %d events per subscriber, want the default %d",
			h.buffer, iqkvs.DefaultWatchBuffer)
	}
	h.close()

	n := 0
	for _, err := range h.watch(testutil.CleanupContext(t), iqkvs.WatchOptions{}, nil) {
		n++
		var oe *iqkvs.OpError
		if !errors.As(err, &oe) || oe.Kind != iqkvs.KindClosed || oe.Operation != iqkvs.OpWatch ||
			!errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("a watch of a closed hub was handed %v, want the closed error for a watch", err)
		}
	}
	if n != 1 {
		t.Errorf("a watch of a closed hub yielded %d times, want once", n)
	}
	if len(h.subs) != 0 {
		t.Errorf("a watch of a closed hub left %d subscribers registered", len(h.subs))
	}
}
