package redis

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// The two subscribers B-RD-04 measures.
//
// They differ in one thing, which is the thing the suite is about: a buffer
// large enough that a consumer keeping up never loses anything, and one small
// enough that the same rate overruns it. A run of only the first would report a
// latency and say nothing about loss, and a run of only the second would report
// loss and no latency worth having.
const (
	watchBenchAmpleBuffer = 4096
	watchBenchTightBuffer = 8
)

// watchBenchDrain is how long a cell waits after its last publish for the
// events still in flight.
//
// A subscription is asynchronous, so the last few events are somewhere between
// the server and the consumer when the loop ends, and counting them as lost
// would report a loss this driver did not cause. It is bounded because the
// whole point of the count is that some events really are lost, and a wait for
// all of them would never end.
const watchBenchDrain = 250 * time.Millisecond

// BenchmarkRedisWatch is B-RD-04, the suite criterion 39 is measured
// with.
//
// It measures two things against a recorded ground truth: how long an event
// takes to reach a caller after the server published it, and how many events
// never reach one. The second is the reason the ground truth exists. A feed
// that loses events silently looks exactly like a quiet server, so the cells
// count what was published, what was delivered and what this driver's own ring
// reported as dropped, and the difference between them is loss at the backend.
//
// Separating the two is the clause this suite exists for. A drop this driver
// made is one a subscriber was told about, in a lagged event carrying the
// count, and it means the consumer was slower than the rate of change. A loss
// at the backend is one nobody was told about: a server whose output buffer for
// a subscriber overflows disconnects it, and the events between that and the
// resubscription are gone with nothing said. The first is this library's
// behaviour and is measured here; the second is the server's and is not, which
// the record says rather than reporting a zero as though it were a result.
//
// What this cell cannot do is produce that second kind of loss. The in-process
// server hands each message to the subscriber's connection and waits, so it
// never overflows and never disconnects anybody: a backend-lost figure of
// nought here is a property of the double rather than a measurement of a
// deployment. A pinned Redis with client-output-buffer-limit set is what
// decides it.
func BenchmarkRedisWatch(b *testing.B) {
	for _, cell := range []struct {
		name   string
		buffer int
		// slow makes the consumer fall behind, which is what fills a buffer.
		slow bool
	}{
		{name: "consumer=keeping-up", buffer: watchBenchAmpleBuffer},
		{name: "consumer=falling-behind", buffer: watchBenchTightBuffer, slow: true},
	} {
		b.Run(cell.name, func(b *testing.B) {
			benchmarkWatch(b, cell.buffer, cell.slow)
		})
	}
}

// benchmarkWatch runs one cell of B-RD-04.
func benchmarkWatch(b *testing.B, buffer int, slow bool) {
	h := newHarness(b, configAnswers, watchSettings())
	store := h.openWatching(b)
	b.Log("measured against an in-process server that hands every message to the subscriber and waits, so it drops nothing of its own: the loss this cell reports is this driver's ring, and loss at the backend is decided by a pinned server with client-output-buffer-limit set")

	ctx, cancel := context.WithCancel(b.Context())
	defer cancel()

	published := make([]time.Time, b.N)
	var (
		mu        sync.Mutex
		latency   time.Duration
		delivered int
		dropped   uint64
	)
	consuming := make(chan struct{})
	go func() {
		defer close(consuming)
		for event, err := range store.Watch(ctx, iqkvs.WatchOptions{Prefix: "w-", Buffer: buffer}) {
			if err != nil {
				return
			}
			at := time.Now()
			switch event.Type {
			case iqkvs.EventLagged:
				mu.Lock()
				dropped += event.Dropped
				mu.Unlock()
				continue
			case iqkvs.EventPut:
			default:
				continue
			}
			index, ok := watchBenchIndex(event.Key)
			if !ok || index >= len(published) {
				continue
			}
			mu.Lock()
			latency += at.Sub(published[index])
			delivered++
			mu.Unlock()
			if slow {
				// A consumer that is slower than the rate of change, which is
				// what the bounded ring exists for. It is a fixed pause rather
				// than a proportion so that the cell measures the same
				// subscriber on every machine.
				time.Sleep(time.Microsecond)
			}
		}
	}()

	// The subscription is established asynchronously, and an event published
	// before it exists reaches nobody. Waiting for one to arrive is what makes
	// the ground truth a ground truth rather than a list of messages sent into
	// the air.
	h.publish(b, "w-warm", watchEventSet)

	b.ResetTimer()
	for i := range b.N {
		published[i] = time.Now()
		h.server.Publish("__keyspace@0__:w-"+strconv.Itoa(i), watchEventSet)
	}
	settled := time.Now().Add(watchBenchDrain)
	for time.Now().Before(settled) {
		mu.Lock()
		done := delivered+int(dropped) >= b.N
		mu.Unlock()
		if done {
			break
		}
		time.Sleep(time.Millisecond)
	}
	b.StopTimer()
	cancel()
	<-consuming

	mu.Lock()
	defer mu.Unlock()
	if b.N == 0 || delivered == 0 {
		return
	}
	operations := float64(b.N)
	b.ReportMetric(float64(latency)/float64(delivered), "event-latency-ns")
	b.ReportMetric(float64(delivered)/operations, "delivered/op")
	b.ReportMetric(float64(dropped)/operations, "ring-lost/op")
	// Whatever is neither delivered nor reported as dropped was lost between
	// the server and this driver, which is the loss a subscriber is never told
	// about. Against this server it is the tail still in flight when the drain
	// window ended rather than a server dropping anybody.
	b.ReportMetric(float64(b.N-delivered-int(dropped))/operations, "backend-lost/op")
}

// watchBenchIndex reads the sequence number back out of a key.
func watchBenchIndex(key string) (int, bool) {
	rest, ok := strings.CutPrefix(key, "w-")
	if !ok {
		return 0, false
	}
	index, err := strconv.Atoi(rest)
	if err != nil {
		return 0, false
	}
	return index, true
}

// TestTheWatchBenchmarkMeasuresBothSubscribers holds B-RD-04 to the shape
// criterion 39 needs from it.
//
// One consumer that keeps up and one that does not, because the suite's whole
// content is the difference between them: the first is where the latency comes
// from and the second is where the loss does. It is decided by running the
// benchmark and reading the cells it printed, for the same reason the other two
// suites' fairness clauses are.
func TestTheWatchBenchmarkMeasuresBothSubscribers(t *testing.T) {
	cells := benchmarkCells(t, "^BenchmarkRedisWatch$")
	for _, cell := range []string{
		"BenchmarkRedisWatch/consumer=keeping-up",
		"BenchmarkRedisWatch/consumer=falling-behind",
	} {
		if !ranCell(cells, cell) {
			t.Errorf("B-RD-04 printed no %s cell, so it measures one subscriber and reports on two: it ran %v", cell, cells)
		}
	}
}

// TestTheWatchBenchmarkSeparatesTheTwoKindsOfLoss is the claim the suite is
// built on, driven rather than asserted.
//
// The claim is that a drop this driver made is one the subscriber was told
// about. A run whose consumer cannot keep up with a buffer of eight must
// therefore produce lagged events carrying a count, and the store's own metrics
// must agree with what the subscriber was told; a run where the same events go
// missing with nothing reported would be the silent loss this suite exists to
// tell apart, and it would be indistinguishable from a quiet server.
func TestTheWatchBenchmarkSeparatesTheTwoKindsOfLoss(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store := h.openWatching(t)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	const published = 512
	var (
		mu        sync.Mutex
		delivered int
		dropped   uint64
	)
	release := make(chan struct{})
	consuming := make(chan struct{})
	go func() {
		defer close(consuming)
		first := true
		for event, err := range store.Watch(ctx, iqkvs.WatchOptions{Prefix: "w-", Buffer: watchBenchTightBuffer}) {
			if err != nil {
				return
			}
			if first {
				// Nothing is consumed until the publishing has finished, which
				// is a consumer that has fallen as far behind as it can.
				<-release
				first = false
			}
			mu.Lock()
			switch event.Type {
			case iqkvs.EventLagged:
				dropped += event.Dropped
			default:
				delivered++
			}
			mu.Unlock()
		}
	}()

	h.publish(t, "w-warm", watchEventSet)
	for i := range published {
		h.server.Publish("__keyspace@0__:w-"+strconv.Itoa(i), watchEventSet)
	}
	close(release)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		enough := dropped > 0
		mu.Unlock()
		if enough {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-consuming

	mu.Lock()
	defer mu.Unlock()
	if dropped == 0 {
		t.Fatalf("a consumer that read nothing while %d events arrived was told about no loss at all", published)
	}
	if delivered == 0 {
		t.Error("a subscriber that lost events received none either, so the feed stopped rather than dropping")
	}
	if metrics := store.WatchMetrics(); metrics.Dropped < int64(dropped) {
		t.Errorf("the subscriber was told about %d dropped events and the store counted %d", dropped, metrics.Dropped)
	}
}
