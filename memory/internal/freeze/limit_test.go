package freeze

import "testing"

// Copying a larger overlay costs more per write, while rebuilding a shard
// less often saves work. The balance depends on the expected entries per shard.
func TestTheOverlayLimitIsTheSquareRootOfAShard(t *testing.T) {
	cases := []struct {
		expected int
		shards   int
		want     int
	}{
		// A store that says nothing about its size cannot be derived from, so
		// it gets the documented guess.
		{expected: 0, shards: 64, want: DefaultOverlayLimit},
		{expected: 65_536, shards: 64, want: 32},
		{expected: 1_000_000, shards: 64, want: 125},
		{expected: 10_000, shards: 64, want: 13},
		{expected: 4_194_304, shards: 64, want: 256},
		// The floor. A shard of nine entries asks for three, which is a rebuild
		// every third write and an overlay copy that amortises almost nothing.
		{expected: 576, shards: 64, want: minOverlayLimit},
	}
	for _, c := range cases {
		if got := overlayLimitFor(c.expected, c.shards); got != c.want {
			t.Errorf("a store of %d entries over %d shards asks for an overlay limit of %d, want %d",
				c.expected, c.shards, got, c.want)
		}
	}
}

// An explicit limit is an override, including the degenerate ones: the bake-off
// sweeps this dial from one write per rebuild upwards, and a constructor that
// quietly corrected the endpoints would be measuring something other than what
// the sweep asked for.
func TestAnExplicitOverlayLimitIsTakenAsGiven(t *testing.T) {
	for _, limit := range []int{1, 3, 4096} {
		if got := New(Config{Shards: 4, ExpectedEntries: 1 << 20, OverlayLimit: limit}).limit; got != limit {
			t.Errorf("New with OverlayLimit %d used %d", limit, got)
		}
	}
}

// A benchmark needs the effective threshold. Rounding and the minimum
// threshold can both affect the value reported for a small shard.
func TestATableReportsTheLimitItSettledOn(t *testing.T) {
	cases := []struct {
		expected int
		shards   int
		want     int
	}{
		{expected: 256, shards: 64, want: minOverlayLimit},
		{expected: 10_000, shards: 64, want: 13},
		{expected: 0, shards: 64, want: DefaultOverlayLimit},
	}
	for _, c := range cases {
		got := New(Config{Shards: c.shards, ExpectedEntries: c.expected}).OverlayLimit()
		if got != c.want {
			t.Errorf("a store of %d entries over %d shards reports an overlay limit of %d, want %d",
				c.expected, c.shards, got, c.want)
		}
	}
	// An explicit limit is reported as it was given, so that the accessor can
	// be read the same way whether or not the caller chose the number.
	if got := New(Config{Shards: 4, OverlayLimit: 9}).OverlayLimit(); got != 9 {
		t.Errorf("an explicit limit of 9 is reported as %d", got)
	}
}
