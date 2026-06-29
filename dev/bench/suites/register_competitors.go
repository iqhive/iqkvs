package suites

import (
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// The library's own engines the comparison ranks the field against, which are
// the role defaults and not the whole register: a reader comparing this library
// with another wants the engine a caller gets by naming a role, and the sixteen
// candidates behind the roles are what the engine sweeps are for.
//
// They are counted here rather than read from the cells package because the
// comparison's cells live in the engines package, for the reason its file
// gives, and a registration may not import a test package.
const (
	competitorMineMap      = 2 // the read-mostly and balanced defaults
	competitorMineEvicting = 1 // the bounded default
	competitorRatios       = 2 // the read-heavy and write-heavy ratios
)

// competitorCells is how many cells the comparison runs: every engine of a
// class, this library's and the field's, at each of the two ratios.
func competitorCells() int {
	perClass := competitorMineMap + len(engines.CompetitorsOfClass(engines.ClassMap)) +
		competitorMineEvicting + len(engines.CompetitorsOfClass(engines.ClassEvicting))
	return perClass * competitorRatios
}

// The comparison against other libraries is registered on demand rather than in
// the campaign, and the reason is what the campaign is for rather than what the
// comparison costs.
//
// A campaign is what a release is gated on and what a decision is
// computed from, and every suite in it measures this library against itself
// under configurations this repository controls. The field does not hold still
// in the same way: a competitor's version is pinned in dev/bench/competitors.lock
// and changes when somebody bumps it, its semantics differ from this library's
// in ways the published table has to label rather than average away, and an
// evicting cache ranked beside a map can be made to win by being given a
// capacity too small to be useful. A number that moves for those reasons does
// not belong in the gate that decides whether a release ships.
//
// So an operator runs it by name, against a lock file that says which versions
// were measured, and the published comparison is regenerated from that lock.
// The campaign's ceiling is the second reason and not the first: at the time of
// writing the default campaign is inside two minutes of it, and this suite is
// larger than that.
func registerCompetitors() {
	register(Suite{
		Name: "competitors",
		Description: "this library's role defaults against the maintained Go concurrent maps and caches, " +
			"at the read-heavy and write-heavy ratios, with the evicting caches ranked apart from the maps " +
			"because a cache that discards an entry nobody deleted is not doing the same work; " +
			"the versions are dev/bench/competitors.lock's and the semantic differences are columns of the " +
			"published table rather than something averaged into a score",
		Package:   "./bench/engines",
		Match:     "^BenchmarkCompetitors$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     competitorCells(),
		OnDemand:  true,
		// None. A decision's criterion may not be computed from a
		// number that moves when somebody bumps a dependency, and the balanced engine selection's
		// parity clause, which is the one clause of any criterion that names a
		// competitor, therefore waits on a run of this suite recorded against a
		// stated lock rather than on a campaign. register_balsweep.go says so
		// where that criterion is registered.
	})
}
