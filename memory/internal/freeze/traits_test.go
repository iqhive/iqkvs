package freeze

import (
	"math"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// The traced-pointer figure this table publishes is the steady-state one, two
// per entry, and the comment beside it corrects for the overlay: a shard of E
// entries carrying an overlay of L holds those L keys and records a second
// time, so it traces 2 + 2L/E pointers per entry until the next merge, a
// fraction L/E more than the figure reported. That correction was quoted as under a per cent for
// years after the number it was computed from stopped existing, because it was
// calibrated against a fixed limit of 256 in a shard of 65 536 and the limit is
// now the square root of the shard. The two figures the comment now quotes are
// pinned here, so that the next change to the derivation breaks the comment
// rather than outliving it.
func TestTheTracedPointerCorrectionIsWhatTheTraitCommentSays(t *testing.T) {
	cases := []struct {
		entries int
		// want is the percentage by which a full overlay lifts the traced
		// pointers above the two reported, as the trait comment states it.
		want float64
	}{
		// The 1 024-entry shards the derivation is written around.
		{entries: 65_536, want: 3.1},
		// A store small enough that the square root of a shard is a large
		// fraction of it, which is where the old wording was most wrong.
		{entries: 10_000, want: 8.3},
	}
	for _, c := range cases {
		tb := New(Config{Shards: 64, ExpectedEntries: c.entries})
		perShard := c.entries/64 + 1
		got := 100 * float64(tb.OverlayLimit()) / float64(perShard)
		if math.Abs(got-c.want) > 0.05 {
			t.Errorf("a full overlay lifts the traced pointers of a %d-entry store over %d shards by %.2f per cent, and the trait comment says %.1f",
				c.entries, tb.Shards(), got, c.want)
		}
	}
}

// The correction above is a bound rather than a hope only because an overlay
// cannot outgrow the limit: the write that would take it there merges instead.
// This walks a filled store rather than reasoning about one, since the bound is
// what the trait comment, the growth argument and the memory column all rest
// on. Ordinary writes are used because a single atomic batch is allowed to
// overshoot by its own size before it merges, which the package documentation
// says and this test deliberately does not exercise.
func TestNoOverlayOutgrowsTheLimitUnderOrdinaryWrites(t *testing.T) {
	const entries = 10_000

	tb := New(Config{Shards: 64, ExpectedEntries: entries})

	count := entries
	for i := 0; i < count; i++ {

		k := "k" + strconv.Itoa(i)
		if _, err := tb.Update(tb.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		}); err != nil {
			t.Fatalf("writing %q: %v", k, err)
		}
		for j := range tb.shards {
			j := j
			{
				if n := len(*tb.shards[j].overlay.Load()); n >= tb.limit {
					t.Fatalf("shard %d holds %d overlay entries against a limit of %d after %d writes",
						j, n, tb.limit, i+1)
				}
			}
		}

	}

}
