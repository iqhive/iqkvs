package redis

import (
	"bytes"
	"strconv"
	"testing"
)

// The two value sizes criterion 37 is measured at.
//
// They are the design's rather than a sweep, and they are the two ends of
// the range a caller of this driver writes. The design chose them when
// criterion 37 was still believed to turn on the size of the value; it does not, because
// the server decides which thread frees a value by the object's free effort and
// a string's effort is one whatever the string weighs. They are kept because the
// criterion is latency by value size and because two sizes are what says the
// figures do not move with the size either. A sweep between them would report a
// curve whose shape nobody would act on.
const (
	smallValueBytes = 64
	largeValueBytes = 1 << 20
)

// deletePoolSize is how many keys one cell seeds before it starts removing
// them, and therefore how often it stops the clock to seed again.
//
// It is small on purpose. At the large size the pool is the memory this cell
// asks the in-process server to hold, and a pool big enough to make the seeding
// rare would be a benchmark that allocates by the gibibyte; this repository has
// already had one of those and it made an ordinary test run unrunnable.
const deletePoolSize = 16

// BenchmarkRedisDelete is Redis deletion, the suite criterion 37 is decided
// from.
//
// The two commands remove the same key and differ in which thread frees the
// value, and the server chooses that thread by the object's free effort rather
// than by the bytes it holds. A string's free effort is one whatever the string
// weighs and every value this driver writes is a string, so both commands free
// in the thread that answered, at both of these sizes and at any other. There is
// therefore no difference here for a cell to find, and the table is a table of
// two commands that do the same work rather than a comparison with a winner.
// the benchmark criteria's criterion is latency by value size and the cells report it,
// which is what makes the absence visible rather than assumed.
//
// It is kept because a claim that two commands cost a caller the same is worth
// a row a reader can check, and because the axis would come back if the thing
// being removed changed: a value whose free effort exceeded the server's
// threshold, meaning an aggregate past its compact encoding, is the case UNLINK
// exists for, and it is not a value any call of this driver can create. The
// integration table holds that against the pinned servers, in
// TestIntegrationUnlinkDefersNoValueThisDriverWrites.
//
// The server here is the in-process one, which frees a value the way Go frees
// anything and has no background thread at all, so it can no more produce the
// deferred case than the pinned servers can for a string. What these cells are
// worth is in the line each of them logs.
func BenchmarkRedisDelete(b *testing.B) {
	for _, size := range []int{smallValueBytes, largeValueBytes} {
		for _, blocking := range []bool{false, true} {
			b.Run(deleteCellName(size, blocking), func(b *testing.B) {
				benchmarkDelete(b, size, blocking)
			})
		}
	}
}

// deleteCellName names one cell by the two things that vary in it.
func deleteCellName(size int, blocking bool) string {
	command := "UNLINK"
	if blocking {
		command = "DEL"
	}
	return "value=" + strconv.Itoa(size) + "B/command=" + command
}

// benchmarkDelete runs one cell.
func benchmarkDelete(b *testing.B, size int, blocking bool) {
	h := newHarness(b, configAnswers, defaultSettings())
	var opts []Option
	if blocking {
		opts = append(opts, WithBlockingDelete())
	}
	store := h.open(b, opts...)
	h.warm(b, store)
	b.Log("measured against an in-process server, and the two commands are expected to agree: a Redis frees a string in the thread that answered whichever of them removed it, because the object's free effort decides the thread and a string's effort does not grow with the string, so there is no server-side difference hidden behind this reply")

	ctx := b.Context()
	const master = "removed-master"
	if err := store.Set(ctx, master, bytes.Repeat([]byte("v"), size)); err != nil {
		b.Fatalf("writing the value the pool is copied from: %v", err)
	}
	keys := make([]string, deletePoolSize)
	for i := range keys {
		keys[i] = "removed-" + strconv.Itoa(i)
	}

	// The pool is refilled with the server's own COPY rather than by writing
	// the value again. One removal needs one key, so a cell that wrote its
	// values over the socket would spend the whole run transferring bytes it
	// does not measure, and at the large size that is most of the wall clock
	// for a figure that is not in the result. COPY is not a command this driver
	// sends; it is the harness seeding through the escape hatch, which is what
	// the hatch is for.
	client := store.Client()
	seed := func() {
		for _, key := range keys {
			if err := client.Do(ctx, client.B().Copy().Source(master).Destination(key).Replace().Build()).Error(); err != nil {
				b.Fatalf("seeding the pool: %v", err)
			}
		}
	}

	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		if i%deletePoolSize == 0 {
			// The seeding is not what this cell measures, and it costs more
			// than the removal does at the large size, so the clock stops for
			// it. What is left running is one removal of one key.
			b.StopTimer()
			seed()
			b.StartTimer()
		}
		if err := store.Delete(ctx, keys[i%deletePoolSize]); err != nil {
			b.Fatalf("removing: %v", err)
		}
	}
	b.StopTimer()
}

// TestTheDeleteBenchmarkDrivesBothCommandsAtBothSizes holds Redis deletion to the
// shape criterion 37 needs from it.
//
// A comparison between two commands that ran one of them is not a comparison,
// and a table that reports one size cannot say that the figures do not move
// with the size, which is what criterion 37 turned out to be about. Both are decided by
// running the benchmark and reading the cells it printed, for the same reason
// Redis compare-and-swap's fairness clause is: a check that walked the list the cells are built
// from would be comparing that list with itself.
func TestTheDeleteBenchmarkDrivesBothCommandsAtBothSizes(t *testing.T) {
	cells := benchmarkCells(t, "^BenchmarkRedisDelete$")
	for _, size := range []int{smallValueBytes, largeValueBytes} {
		for _, blocking := range []bool{false, true} {
			cell := "BenchmarkRedisDelete/" + deleteCellName(size, blocking)
			if !ranCell(cells, cell) {
				t.Errorf("Redis deletion printed no %s cell, so criterion 37 would be decided from a table with a row missing: it ran %v", cell, cells)
			}
		}
	}
}
