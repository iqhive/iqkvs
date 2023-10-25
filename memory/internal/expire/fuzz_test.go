package expire_test

import (
	"strconv"
	"testing"
	"time"
)

// decodeProgram turns arbitrary bytes into a program of insertions, deadline
// changes, removals, clock advances and sweeps.
//
// Three bytes make one instruction: what to do, which key, and how much. The
// keyspace is tiny on purpose, so that the interesting collisions, rewriting a
// key that is already waiting, forgetting one twice, expiring one that was made
// persistent a moment ago, happen by accident rather than having to be
// contrived by the fuzzer.
func decodeProgram(data []byte) []op {
	// A cap on the program length keeps one input from dominating a fuzzing
	// run. Failures in this package are structural, and a structural failure
	// that needs more than a few hundred instructions to appear is rare.
	const maxOps = 512

	ops := make([]op, 0, min(len(data)/3+1, maxOps))
	for i := 0; i+2 < len(data) && len(ops) < maxOps; i += 3 {
		key := "k" + strconv.Itoa(int(data[i+1])%8)
		arg := int64(data[i+2])

		switch data[i] % 5 {
		case 0:
			ttl := (arg % 32) * msNanos
			if arg%29 == 0 {
				// Occasionally past the wheel's horizon, which is the path
				// where a deadline cannot be addressed directly and has to be
				// parked and reconsidered.
				ttl = 20 * 24 * time.Hour.Milliseconds() * msNanos
			}
			ops = append(ops, set(key, ttl))
		case 1:
			ops = append(ops, persist(key))
		case 2:
			ops = append(ops, remove(key))
		case 3:
			by := (arg % 64) * msNanos
			if arg%37 == 0 {
				// A jump big enough to carry the wheel's hand through whole
				// revolutions of its outer levels in one step.
				by = 13 * int64(time.Hour)
			}
			ops = append(ops, advance(by))
		case 4:
			ops = append(ops, step(int(arg%8)))
		}
	}
	return ops
}

// FuzzExpirySweeper runs the differential check over programs decoded from
// arbitrary bytes.
//
// It protects three things. No sweeper may panic, whatever sequence of
// deadlines, rewrites and clock jumps it is given, because a sweeper runs in a
// background goroutine where a panic takes the process with it. No sweeper may
// offer a key whose deadline has not passed, since the caller acts on that
// offer by deleting the key and a premature offer is data loss. And all four
// must agree at every step on which keys are live, for the reasons set out
// above runProgram.
func FuzzExpirySweeper(f *testing.F) {
	// A key that expires, is stepped over, and is stepped again.
	f.Add([]byte{0, 0, 5, 3, 0, 10, 4, 0, 4, 4, 0, 4})
	// A key whose deadline is pushed out before it can fire.
	f.Add([]byte{0, 1, 4, 3, 0, 2, 0, 1, 200, 3, 0, 60, 4, 0, 8})
	// A key made persistent, then swept for.
	f.Add([]byte{0, 2, 1, 1, 2, 0, 3, 0, 40, 4, 0, 8})
	// A key removed while it is still waiting.
	f.Add([]byte{0, 3, 9, 2, 3, 0, 3, 0, 40, 4, 0, 8})
	// A deadline beyond the horizon, followed by long jumps.
	f.Add([]byte{0, 4, 29, 3, 0, 37, 3, 0, 37, 4, 0, 7})
	// Nothing but sweeps, on an empty sweeper.
	f.Add([]byte{4, 0, 0, 4, 0, 3, 4, 0, 7})
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		runProgram(t, decodeProgram(data))
	})
}
