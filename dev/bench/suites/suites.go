// Package suites holds the benchmark suites, one per criterion plus the
// release and sentinel suites.
//
// A suite is named so that a decision can cite it and a reader can
// reproduce it: `iqkvs-bench run -suite ` runs exactly the measurements
// that the read-mostly engine selection rests on.
//
// A suite is also budgeted before it is run. The registration states how many
// cells the suite has, the budget in the harness package says what each costs,
// and the projection of the two is what the runner admits a suite on and what
// a test here holds every suite and the whole campaign to. Nothing about a
// suite's cost is discovered by running it.
package suites

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// Suite is one named group of benchmark cells.
type Suite struct {
	// Name is the identifier used on the command line and in decisions.
	Name string
	// Description says what question the suite answers.
	Description string
	// Criteria lists the criteria this suite informs.
	Criteria []int
	// Provides names the design identifiers this suite is the
	// measurement for, written exactly as a decision cites them in its
	// bench front matter, for example B-RM-09. Criteria says what a
	// suite informs; this says what a record may cite it for, and it is what
	// lets a citation be checked, because an identifier a record cites and no
	// suite lists is a decision resting on a measurement that does not exist.
	//
	// A suite lists an identifier only when the record's selection criterion
	// is computed from this suite's cells. Sharing an engine or a ratio with
	// the cited measurement is not enough, because a reader who followed the
	// identifier here and found cells the decision was not made from would
	// have been sent to the wrong evidence. Where the design pins an
	// identifier to one measurement, as it pins B-RM-09 to the shard-sizing
	// sweep, only the suite that runs that measurement lists it. Where it
	// numbers a range over a list of measurements and never says which number
	// is which, as it does for B-RM-01 to B-RM-08 and B-BAL-01 to B-BAL-08,
	// the suite the criterion rests on lists the range whole, less any
	// identifier inside it that the design pins elsewhere, because
	// attributing one number within such a range to one suite would be a
	// precision the design does not have. More than one suite may list
	// an identifier when the criterion is computed from cells in each of them.
	//
	// Empty is a legitimate value, and the registration says why in each
	// case: a suite that measures the machine rather than an engine, or one
	// that no record's criterion is computed from, answers to nothing, and a
	// composite suite answers through its members rather than by repeating
	// them.
	Provides []string

	// Package is the Go package holding the benchmarks, relative to the
	// development module.
	Package string
	// BuildTags are the build constraint tags the package is compiled under,
	// passed to go test as -tags. Most suites need none. A suite lists them
	// when the alternative it measures exists only in a build made with them,
	// as the unsafe build of criterion 1 does: one binary cannot hold
	// both sides of that comparison, so the comparison is two suites and the
	// tag is what tells them apart. The runner passes the tags on every
	// invocation and records them in the environment manifest, so that a
	// result can be traced to the build that produced it and two results that
	// differ only by the tag are never mistaken for a regression.
	BuildTags []string
	// Match is the regular expression passed to -bench. Register refuses one
	// that go test would refuse, because a pattern that fails to compile
	// would fail at the start of a run rather than at registration, and one
	// that compiles but selects nothing is what [Suite.Selects] lets the
	// cells package check.
	Match string
	// BenchTime is the target for each cell's timed loop, as -benchtime takes
	// it. Every suite registers [harness.BenchTime] and Register refuses more,
	// because the cell budget is derived from it: a suite that ran its loops
	// longer would be a suite whose cells could not be held to three seconds.
	// It stays a field rather than a constant the runner reads so that the
	// manifest a run writes records what was passed, and so that a suite
	// whose cells are bound by the wall clock rather than the loop can
	// register less.
	BenchTime time.Duration
	// Count is how many times each cell is repeated, and it is
	// [harness.Count] for every suite: fewer gives benchstat no spread to
	// report and more is paid for by every cell of the campaign. Register
	// refuses any other value, so the field is a statement rather than a
	// choice, and the manifest records it beside the bench time.
	Count int
	// Cells is how many cells the suite's match selects, skipped ones
	// included, because a skip is decided inside a cell and a projection
	// cannot see it. The registry cannot count cells, which are built in a
	// test package it cannot import, so the registration states the number
	// and a test in the cells package holds it true by enumerating every cell
	// it would run and counting the ones [Suite.Selects] admits. Zero means
	// the count has not been supplied: a suite without one cannot be
	// projected, the projection test fails naming it, and the runner will not
	// run it.
	Cells int
	// Shapes describes the cells of this suite whose executions cost the wall
	// clock something [harness.Guarded] does not charge: a setup the iteration
	// ramp runs again on every run, a population known to cost more than the
	// allowance, or a wait on a deadline that no loop measures. Every cell the
	// shapes do not account for is charged the guarded execution, so a suite
	// whose cells are ordinary states none of these and is projected exactly
	// as it was before they existed.
	//
	// What a shape may say is bounded by what a cell may do. Register refuses
	// a shape charging one setup more than the guard allows a cell running
	// that many setups, and one whose execution comes to more than
	// [harness.CellBudget], which is the owner's ceiling: a registration that
	// could declare an execution past the ceiling would make the projection
	// agree with a cell that may not run.
	//
	// It is stated here because a cell cannot state it. The cells live in a
	// test package the registry cannot import, so the only place a suite can
	// say what its cells do is its registration, and a suite that says nothing
	// is taken at the default. The first campaign is what this exists for:
	// three suites came in over their projections, each for a property of its
	// own cells that the default model has no way to know.
	Shapes []Shape
	// Members names the suites a composite stands in for. A composite's match
	// selects the union of its members' cells and its count is the sum of
	// theirs, so it states no Cells of its own, and it is the composite rather
	// than the members that a campaign runs, because running both would run
	// the members' cells twice. A member is never itself a composite.
	Members []string
	// Backend names the container a suite's cells cannot run without, as the
	// service is spelled in dev/integration/compose.yml.
	//
	// It keeps the suite out of the default campaign's ceiling without making
	// it a suite nobody runs, which is a third thing from the two below it. A
	// driver suite is a release obligation for a Tier 1 driver and its cells
	// inform a criterion, so it is not on demand; and it cannot run at all
	// on a machine with no container, so charging the default campaign's
	// ceiling for it would be reserving time for a run that cannot happen and
	// would take that time from the suites that can. What a campaign with the
	// stack up records for these is the runner's decision.
	//
	// A suite that names one still projects, is still held to the suite budget
	// and the cell budget, and is still run by name. What it does not do is
	// spend the ceiling that pays for the measurements of the memory engines.
	Backend string
	// Dials names the other services of dev/integration/compose.yml a suite's
	// cells open when the stack is up, beside the one Backend names.
	//
	// These are recorded only where the container stack is meant to be up,
	// because a suite listed here may be one whose cells fall back to a server
	// of their own making where it is not: the two etcd suites of the etcd lease strategy
	// prepare against an etcd inside the benchmark process on a machine with no
	// container, and recording the cluster's digests for such a run would name
	// three servers the run never spoke to. The runner decides it from the
	// variable that says the stack is meant to be up, which is the one those
	// cells read first.
	//
	// What that leaves, said here because the gap is the record's and not the
	// suite's: those two etcd suites choose between the stack's deployments by
	// a second variable of their own module, so an operator who exported the
	// first without the second would have them measure a single pinned server
	// under a manifest naming the cluster. `make integration` exports both, and
	// TestTheEtcdSuitesDeclareTheDeploymentTheirCellsDial holds the driver's
	// chooser to preferring the cluster, so the documented route is covered and
	// a hand-made environment is not. Closing that would mean a run reading
	// back which deployment each cell reported rather than which the
	// registration declared, and the cells name it in their rows already.
	//
	// It is a declaration rather than a reading from the run, in the same sense
	// as the digest beside it: what it records is what the registration says
	// its cells dial. What holds it to the cells is a test in each driver's
	// bench package, where the list the cells resolve their addresses from is
	// in scope.
	Dials []string
	// OnDemand keeps a suite out of the campaign the runner runs by default
	// without keeping it out of the registry.
	//
	// The campaign has a ceiling the owner set, and what earns a place under
	// it is a measurement a decision rests on: a suite whose cells no decision
	// record's selection criterion is computed from is evidence somebody
	// consults when a score surprises them, and that is a run somebody asks
	// for rather than a run every campaign pays for. Such a suite is still
	// registered, still projected, still held to the suite budget and still
	// run by name; it is only the default set it is out of. A suite that lists
	// an identifier under Provides is never on demand, because a record
	// citing it would then cite a measurement the campaign does not make, and
	// neither is one that lists a Criteria entry: the first campaign
	// left a sweep out while its criteria stayed on the registration
	// and the records that read them went on citing a measurement nobody was
	// taking, which is the failure the Provides rule alone did not catch.
	OnDemand bool
}

// Shape is a group of a suite's cells that cost more to execute than the
// default model charges, and what they cost instead.
//
// The registration states one of these per group rather than one per suite,
// because a suite can run cells of both kinds: the sweeper suite watches for
// reclamation on its refresh cells and does not on its refusal cells, and
// charging the wait to both would refuse the suite for a cost half its cells
// do not have.
type Shape struct {
	// Cells is how many of the suite's cells have this shape. It is never
	// more than the suite's own count, and what is left over is charged
	// [harness.Guarded].
	Cells int
	// Setups is how many times one execution of one of these cells runs its
	// setup: [harness.RampRuns] for a cell that counts its iterations with
	// b.N, because the framework calls such a cell again for every larger
	// count. Zero means once.
	Setups int
	// Setup is what one of those setups is charged. Zero means
	// [harness.SetupAllowance], which is what a cell whose population is
	// inside the allowance costs. A cell known to cost more than that states
	// what it costs, and never more than [harness.SetupsBudget] of the setups
	// it states, because the guard fails a setup over that and a registration
	// allowed to charge more would be projecting a cell that cannot finish.
	Setup time.Duration
	// Wait is the wall-clock time one execution spends waiting, which no loop
	// measures. A suite states the same arithmetic its own cell budget test
	// computes the worst case from, so that the two cannot disagree about
	// what the cell does.
	Wait time.Duration
}

// execution is what one execution of one of a shape's cells is charged, with
// the zero values read as the defaults the fields describe.
func (sh Shape) execution(benchTime time.Duration) harness.Execution {
	e := harness.Guarded(benchTime)
	if sh.Setups > 0 {
		e.Setups = sh.Setups
	}
	if sh.Setup > 0 {
		e.Setup = sh.Setup
	}
	e.Wait = sh.Wait
	return e
}

// registry holds the suites by name. It is filled on first use rather than by
// init functions, so that importing the package does nothing until a caller
// asks it for a suite. Every exported function that reads it goes through
// loaded first; the unexported ones it calls while registering read it
// directly, because registering happens inside the once and asking for the
// once again from there would wait on itself.
var (
	registry     = map[string]Suite{}
	registerOnce sync.Once
)

// loaded returns the registry, filling it the first time it is asked for.
func loaded() map[string]Suite {
	registerOnce.Do(registerAll)
	return registry
}

// registerAll registers every suite, in the order of the files that used to
// register them from init functions: the register_ files by name and then
// registry.go. The order is kept because a suite is admitted against the
// campaign as it stands when it arrives, so a refusal names the same suite it
// named before.
func registerAll() {
	registerBalsweep()
	registerBatch()
	registerBbolt()
	registerBigtable()
	registerCodec()
	registerCompetitors()
	registerConsul()
	registerDynamodb()
	registerEtcd()
	registerEvict()
	registerExpiry()
	registerFirestore()
	registerHash()
	registerLayout()
	registerMemcached()
	registerNats()
	registerObserve()
	registerPebble()
	registerRedis()
	registerRedisDel()
	registerRemote()
	registerRmsweep()
	registerStats()
	registerUnsafe()
	registerCore()
}

// Register adds a suite. It panics on a duplicate name, because two suites
// answering to one name would make a decision ambiguous about what was
// actually measured. It also panics on a malformed identifier, build tag or
// match, because each is only ever handed to something that compares strings
// and a misspelt one would fail nowhere: it would quietly match nothing. And
// it panics on a bench time or count other than the budget's, because those
// are the two numbers the whole budget is derived from and a suite that chose
// its own would be a suite the budget does not describe.
//
// It also panics on a suite that does not fit the budget it is joining: one
// whose own projection is over [harness.SuiteBudget], and one whose arrival
// takes the campaign over [harness.TotalBudget]. Both ceilings were documented
// as refusals here and were neither: a scratch registration of twenty thousand
// ordinary cells was accepted at six hours and forty minutes, and the campaign
// total it produced was reported by the budget command and refused by nothing,
// with one package test between it and a run. The registry is where the
// refusal belongs, because the suite that pushes a campaign over the ceiling
// is the one being added and this is the moment it can be named.
//
// The campaign is projected from the suites registered so far, which is what
// makes the refusal name the arriving suite rather than whichever suite the
// map happened to yield last. A suite that cannot yet be projected, a
// composite registered before its members or one whose cell count has not been
// supplied, is left out of that total; the projection tests in this package
// are what hold those, and a total that silently skipped a suite is reported
// by [Campaign.Complete] wherever it is printed.
func Register(s Suite) {
	loaded()
	register(s)
}

// register is [Register] without filling the registry first, for registerAll.
func register(s Suite) {
	if err := s.check(); err != nil {
		panic("suites: " + err.Error())
	}
	if _, exists := registry[s.Name]; exists {
		panic("suites: duplicate suite name " + s.Name)
	}
	registry[s.Name] = s
	if err := admits(s); err != nil {
		delete(registry, s.Name)
		panic("suites: " + err.Error())
	}
}

// admits reports why the budget cannot take the suite just added, reading the
// registry as it now stands.
//
// It runs after the suite is in the map rather than over a copy, because a
// composite's projection is the sum of its members and the campaign's is the
// sum of the suites no composite covers, and both are questions about the
// registry and not about one record. The caller takes the suite back out again
// when this refuses, so that a recovered panic leaves a registry that still
// adds up.
func admits(s Suite) error {
	if p, err := project(s); err == nil && p.OverBudget() {
		return fmt.Errorf("suite %s runs %d cells %d times and projects to %v, over the %v one suite may take; "+
			"run fewer cells, or divide it into suites a campaign can schedule",
			s.Name, p.Cells, s.Count, p.Duration.Round(time.Second), harness.SuiteBudget)
	}
	if s.OnDemand {
		return nil
	}
	c := projectCampaign()
	if c.OverBudget() {
		return fmt.Errorf("registering suite %s takes the campaign to %v, over the %v a campaign may take; "+
			"the ceiling is the owner's, so either this suite runs fewer cells, or a suite already registered does, "+
			"or one of them leaves the campaign and the records that cite it say where it is run from; "+
			"'iqkvs-bench budget' prints every suite against the total",
			s.Name, c.Total.Round(time.Second), harness.TotalBudget)
	}
	return nil
}

// check reports the first thing wrong with a suite's record.
func (s Suite) check() error {
	seen := map[string]bool{}
	for _, id := range s.Provides {
		if !suiteIdentifierOK(id) {
			return errors.New("suite " + s.Name + " implements " + strconv.Quote(id) +
				", which is not written the way the design writes an identifier, such as B-RM-09")
		}
		if seen[id] {
			return errors.New("suite " + s.Name + " implements " + id + " twice")
		}
		seen[id] = true
	}
	for _, tag := range s.BuildTags {
		if !suiteBuildTagOK(tag) {
			return errors.New("suite " + s.Name + " has build tag " + strconv.Quote(tag) +
				", which go test -tags would not accept as one tag")
		}
	}
	if _, err := matchAlternatives(s.Match); err != nil {
		return fmt.Errorf("suite %s has match %q, which go test -bench would refuse: %w", s.Name, s.Match, err)
	}
	if s.BenchTime <= 0 {
		return fmt.Errorf("suite %s has no bench time; every suite registers harness.BenchTime", s.Name)
	}
	if s.BenchTime > harness.BenchTime {
		return fmt.Errorf("suite %s runs its loops for %v, and the budget allows %v at most", s.Name, s.BenchTime, harness.BenchTime)
	}
	if s.Count != harness.Count {
		return fmt.Errorf("suite %s repeats each cell %d times, and the budget says %d", s.Name, s.Count, harness.Count)
	}
	if s.Cells < 0 {
		return fmt.Errorf("suite %s has %d cells", s.Name, s.Cells)
	}
	members := map[string]bool{}
	for _, m := range s.Members {
		if m == s.Name {
			return fmt.Errorf("suite %s is a member of itself", s.Name)
		}
		if members[m] {
			return fmt.Errorf("suite %s lists member %s twice", s.Name, m)
		}
		members[m] = true
	}
	if len(s.Members) > 0 && s.Cells != 0 {
		return fmt.Errorf("suite %s is a composite and states %d cells of its own; a composite's count is the sum of its members'", s.Name, s.Cells)
	}
	if len(s.Members) > 0 && len(s.Shapes) > 0 {
		return fmt.Errorf("suite %s is a composite and shapes %d of its cells; a composite's cost is the sum of its members'", s.Name, len(s.Shapes))
	}
	shaped := 0
	for _, sh := range s.Shapes {
		if sh.Cells <= 0 {
			return fmt.Errorf("suite %s shapes %d cells; a shape describes at least one", s.Name, sh.Cells)
		}
		if sh.Setups < 0 || sh.Setup < 0 || sh.Wait < 0 {
			return fmt.Errorf("suite %s has a shape with a negative setup count, allowance or wait", s.Name)
		}
		if allowed := harness.SetupsBudget(sh.Setups); sh.Setup > allowed {
			return fmt.Errorf("suite %s shapes %d cells at %v a setup, over the %v the guard allows one setup of a cell running %d of them; a cell charged that much is a cell the guard would fail",
				s.Name, sh.Cells, sh.Setup, allowed, max(sh.Setups, 1))
		}
		if e := sh.execution(s.BenchTime); e.OverCellBudget() {
			return fmt.Errorf("suite %s shapes %d cells at %v an execution, over the %v cell budget: %d setup(s) of %v, a %v loop and %v of waiting; "+
				"the ceiling is what the rest of the budget is derived from and a registration does not get to declare its way past it",
				s.Name, sh.Cells, e.Cost(), harness.CellBudget, max(e.Setups, 1), e.Setup, e.Loop, e.Wait)
		}
		shaped += sh.Cells
	}
	if shaped > s.Cells {
		return fmt.Errorf("suite %s shapes %d cells and runs %d; a shape describes cells the suite has", s.Name, shaped, s.Cells)
	}
	// The cells no shape names are charged the guarded execution, so the
	// ceiling is checked over that as well; it holds for every bench time the
	// budget admits, and checking it here is what keeps the statement true if
	// one of the budget's own numbers is ever changed.
	if e := harness.Guarded(s.BenchTime); len(s.Shapes) == 0 || shaped < s.Cells {
		if e.OverCellBudget() {
			return fmt.Errorf("suite %s charges an unshaped cell %v an execution, over the %v cell budget", s.Name, e.Cost(), harness.CellBudget)
		}
	}
	if s.OnDemand && len(s.Provides) > 0 {
		return fmt.Errorf("suite %s is on demand and implements %s; a record citing it would cite a measurement the campaign does not make",
			s.Name, strings.Join(s.Provides, ", "))
	}
	if s.OnDemand && len(s.Criteria) > 0 {
		return fmt.Errorf("suite %s is on demand and informs criterion %s; a campaign that does not run it leaves that decision resting on a measurement nobody takes",
			s.Name, joinInts(s.Criteria))
	}
	if s.Backend != "" && s.OnDemand {
		return fmt.Errorf("suite %s names the %s backend and is on demand; a suite is out of the campaign because nobody asked for it or because its backend is not there, and the two are answered differently by the runner",
			s.Name, s.Backend)
	}
	dialled := map[string]bool{}
	for _, svc := range s.Dials {
		switch {
		case svc == "":
			return fmt.Errorf("suite %s dials a service with no name", s.Name)
		case svc == s.Backend:
			return fmt.Errorf("suite %s names %s as its backend and dials it again; the backend is recorded already and a service recorded twice reads as two servers",
				s.Name, svc)
		case dialled[svc]:
			return fmt.Errorf("suite %s dials %s twice", s.Name, svc)
		}
		dialled[svc] = true
	}
	return nil
}

// Services returns every service of dev/integration/compose.yml this suite's
// cells open, the backend first and the rest in the order the registration
// lists them.
//
// It is here rather than in the runner because the two fields are this
// package's rule and a caller that joined them itself would be free to join
// them differently. The order is stated so that two manifests of one campaign
// read the same way round.
func (s Suite) Services() []string {
	out := make([]string, 0, len(s.Dials)+1)
	if s.Backend != "" {
		out = append(out, s.Backend)
	}
	return append(out, s.Dials...)
}

// joinInts renders a list of criteria for a refusal, because the
// message names which ones rather than how many: the person reading it has to
// decide whether the suite comes back into the campaign or the criteria
// belong to another suite.
func joinInts(ns []int) string {
	parts := make([]string, 0, len(ns))
	for _, n := range ns {
		parts = append(parts, strconv.Itoa(n))
	}
	return strings.Join(parts, ", ")
}

// suiteIdentifierOK reports whether id has the shape the design gives
// its benchmark identifiers: B, a family in capitals, and a number of at least
// two digits, each part separated by a hyphen, with an optional lower-case
// suffix because the design writes B-API-01b. The check exists so that
// B-RM-9 fails at registration rather than matching no citation for ever.
func suiteIdentifierOK(id string) bool {
	rest, ok := strings.CutPrefix(id, "B-")
	if !ok {
		return false
	}
	family, number, ok := strings.Cut(rest, "-")
	if !ok || family == "" || number == "" {
		return false
	}
	for _, r := range family {
		if r < 'A' || r > 'Z' {
			return false
		}
	}
	digits := 0
	for i, r := range number {
		switch {
		case r >= '0' && r <= '9':
			digits++
		case r >= 'a' && r <= 'z' && i == len(number)-1 && digits >= 2:
		default:
			return false
		}
	}
	return digits >= 2
}

// suiteBuildTagOK reports whether tag is one build constraint tag as go test
// -tags accepts it: letters, digits, underscores and dots. Anything else, a
// comma or a leading exclamation mark in particular, would be split or
// rejected by the toolchain and the suite would measure a build other than
// the one its registration names.
func suiteBuildTagOK(tag string) bool {
	if tag == "" {
		return false
	}
	for _, r := range tag {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '.':
		default:
			return false
		}
	}
	return true
}

// Selects reports whether the suite's match would time the cell at path, where
// path is the cell's full name as go test prints it: the benchmark function and
// each sub-benchmark below it, separated by slashes.
//
// It applies go test's own rule rather than one regular expression over the
// whole name. The match is split on the slashes outside brackets and
// parentheses, and on the bars outside them into alternatives; each part is
// matched, unanchored, against the name's part at the same depth; the first
// alternative whose parts all match decides; and a name with fewer parts than
// the match is run only to find its sub-benchmarks and is never timed. The
// cells package counts a suite's cells with this, so that the number it holds
// a registration to is the number go test would time and not the number some
// other reading of the match would give.
func (s Suite) Selects(path string) bool {
	alternatives, err := matchAlternatives(s.Match)
	if err != nil {
		return false
	}
	elems := strings.Split(path, "/")
	for _, alt := range alternatives {
		if matchesEachDepth(alt, elems) {
			return len(elems) >= len(alt)
		}
	}
	return false
}

// matchesEachDepth reports whether every part of the pattern that has a name
// part at its depth matches it. A name shorter than the pattern passes here,
// and [Suite.Selects] is what turns that into "run but not timed".
func matchesEachDepth(pattern []*regexp.Regexp, elems []string) bool {
	for i, re := range pattern {
		if i >= len(elems) {
			break
		}
		if !re.MatchString(elems[i]) {
			return false
		}
	}
	return true
}

// matchAlternatives splits a -bench pattern the way go test does: into
// alternatives on bars and into per-depth parts on slashes, both only outside
// brackets and parentheses and never after a backslash, with each part
// compiled on its own. An unmatched closing bracket is legal, as it is there.
func matchAlternatives(match string) ([][]*regexp.Regexp, error) {
	var alternatives [][]*regexp.Regexp
	var parts []*regexp.Regexp
	brackets, parens := 0, 0
	start := 0
	add := func(end int) error {
		re, err := regexp.Compile(match[start:end])
		if err != nil {
			return err
		}
		parts = append(parts, re)
		return nil
	}
	for i := 0; i < len(match); i++ {
		switch match[i] {
		case '[':
			brackets++
		case ']':
			if brackets--; brackets < 0 {
				brackets = 0
			}
		case '(':
			if brackets == 0 {
				parens++
			}
		case ')':
			if brackets == 0 {
				parens--
			}
		case '\\':
			i++
		case '/':
			if brackets == 0 && parens == 0 {
				if err := add(i); err != nil {
					return nil, err
				}
				start = i + 1
			}
		case '|':
			if brackets == 0 && parens == 0 {
				if err := add(i); err != nil {
					return nil, err
				}
				alternatives = append(alternatives, parts)
				parts = nil
				start = i + 1
			}
		}
	}
	if err := add(len(match)); err != nil {
		return nil, err
	}
	return append(alternatives, parts), nil
}

// Lookup returns the suite with the given name.
func Lookup(name string) (Suite, bool) {
	s, ok := loaded()[name]
	return s, ok
}

// All returns every registered suite, ordered by name.
func All() []Suite {
	loaded()
	return all()
}

// all is [All] without filling the registry first.
func all() []Suite {
	out := make([]Suite, 0, len(registry))
	for _, s := range registry {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Projection is what one suite is expected to cost before it runs.
type Projection struct {
	// Suite is the suite projected.
	Suite Suite
	// Cells is how many cells the suite runs, summed over its members when
	// it is a composite.
	Cells int
	// Duration is [harness.Projected] over those cells at the suite's count
	// and bench time.
	Duration time.Duration
	// SetupCharge is what the projection charged one setup of one cell,
	// averaged over the cells, with each cell's charge taken from the shape
	// that names it and [harness.SetupAllowance] for the cells no shape does.
	// It is the term of the projection that is a claim about the world rather
	// than a choice: every other term is a constant of the budget, and this
	// one says what a preparation costs. The runner compares it with what the
	// guard reported over the suite's own rows, which is what makes an
	// allowance an allowance rather than a number nobody reads back.
	SetupCharge time.Duration
}

// Executions is how many times a cell is executed across the suite: every
// cell, count times. It is what the wall clock is spent on and what a reader
// divides a suite's real duration by to see what one execution cost.
func (p Projection) Executions() int { return p.Cells * p.Suite.Count }

// OverBudget reports whether the projection exceeds [harness.SuiteBudget],
// which is the one condition on which the runner refuses a suite it could
// otherwise run.
func (p Projection) OverBudget() bool { return p.Duration > harness.SuiteBudget }

// Project computes a suite's projection, or says why it cannot: a count that
// has not been supplied, or a composite whose member is unregistered, is
// itself a composite, or has no count of its own.
func Project(s Suite) (Projection, error) {
	loaded()
	return project(s)
}

// project is [Project] without filling the registry first.
func project(s Suite) (Projection, error) {
	if len(s.Members) > 0 {
		return projectComposite(s)
	}
	if s.Cells == 0 {
		return Projection{}, fmt.Errorf("suite %s has no cell count; the registration states it and a test in the cells package holds it true", s.Name)
	}
	// The shapes come first and what they do not account for is charged the
	// guarded execution, so that a suite which shapes nothing is projected
	// exactly as it was before shapes existed.
	shaped, total := 0, time.Duration(0)
	for _, sh := range s.Shapes {
		shaped += sh.Cells
		total += harness.ProjectedAt(sh.Cells, s.Count, sh.execution(s.BenchTime))
	}
	if shaped > s.Cells {
		return Projection{}, fmt.Errorf("suite %s shapes %d cells and runs %d", s.Name, shaped, s.Cells)
	}
	total += harness.Projected(s.Cells-shaped, s.Count, s.BenchTime)
	return Projection{Suite: s, Cells: s.Cells, Duration: total, SetupCharge: setupCharge(s)}, nil
}

// setupCharge returns what the projection charges one setup of one of the
// suite's cells, averaged over the cells.
//
// It is an average because a suite may shape some of its cells and not others,
// and because the projection's claim is about the suite's setups together: it
// multiplies the charge by every execution the suite runs, so a suite whose
// setups average inside it costs what it was admitted for however the cells
// differ from one another. What bounds one setup is the guard, not this.
func setupCharge(s Suite) time.Duration {
	total, shaped := time.Duration(0), 0
	for _, sh := range s.Shapes {
		shaped += sh.Cells
		total += time.Duration(sh.Cells) * sh.execution(s.BenchTime).Setup
	}
	if s.Cells <= 0 {
		return harness.SetupAllowance
	}
	total += time.Duration(s.Cells-shaped) * harness.SetupAllowance
	return total / time.Duration(s.Cells)
}

// projectComposite sums a composite's members, in both cells and duration.
//
// The duration is summed rather than recomputed from the total cell count,
// because a member whose cells cost more than the default says so in its own
// registration and a composite that re-derived the cost from the count would
// throw that away.
func projectComposite(s Suite) (Projection, error) {
	p := Projection{Suite: s}
	for _, name := range s.Members {
		m, ok := registry[name]
		if !ok {
			return Projection{}, fmt.Errorf("suite %s has member %s, which is not registered", s.Name, name)
		}
		if len(m.Members) > 0 {
			return Projection{}, fmt.Errorf("suite %s has member %s, which is itself a composite", s.Name, name)
		}
		mp, err := project(m)
		if err != nil {
			return Projection{}, fmt.Errorf("suite %s cannot be summed: %w", s.Name, err)
		}
		p.Cells += mp.Cells
		p.Duration += mp.Duration
		p.SetupCharge += time.Duration(mp.Cells) * mp.SetupCharge
	}
	switch {
	case p.Cells > 0:
		p.SetupCharge /= time.Duration(p.Cells)
	default:
		p.SetupCharge = harness.SetupAllowance
	}
	return p, nil
}

// CampaignSuites returns the suites a full campaign runs, ordered by name:
// every registered suite that no composite stands in for, that is not on demand
// and that needs no backend. The composite runs its members' cells, so a
// campaign that ran both would run those cells twice and the total would count
// them twice; an on-demand suite is one somebody asks for rather than one the
// ceiling pays for on every run; and a suite that names a backend cannot run
// where there is no container, so the ceiling that pays for the measurements
// this repository can always take does not pay for it.
func CampaignSuites() []Suite {
	loaded()
	return campaignSuites()
}

// campaignSuites is [CampaignSuites] without filling the registry first.
func campaignSuites() []Suite {
	covered := map[string]bool{}
	for _, s := range registry {
		for _, m := range s.Members {
			covered[m] = true
		}
	}
	suites := all()
	out := make([]Suite, 0, len(suites))
	for _, s := range suites {
		if !covered[s.Name] && !s.OnDemand && s.Backend == "" {
			out = append(out, s)
		}
	}
	return out
}

// Campaign is the projection of a full campaign: what every suite it runs is
// expected to cost, and which suites could not be projected at all.
type Campaign struct {
	// Projected lists the suites that could be projected, in name order.
	Projected []Projection
	// Total is the sum over Projected. It is the whole campaign only when
	// Unprojected is empty, and a caller that prints it says so.
	Total time.Duration
	// Unprojected says, for each suite that could not be projected, why, in
	// name order. Each message names its suite.
	Unprojected []error
}

// Complete reports whether every suite of the campaign was projected, which is
// what makes Total the campaign's total rather than a lower bound on it.
func (c Campaign) Complete() bool { return len(c.Unprojected) == 0 }

// OverBudget reports whether the campaign, or what could be projected of it,
// exceeds [harness.TotalBudget]. A lower bound over the budget is over it.
func (c Campaign) OverBudget() bool { return c.Total > harness.TotalBudget }

// ProjectCampaign projects every suite a full campaign runs. It never fails as
// a whole, because the owner reading it wants to see what is known and what is
// missing, not nothing because one suite has no count yet.
func ProjectCampaign() Campaign {
	loaded()
	return projectCampaign()
}

// projectCampaign is [ProjectCampaign] without filling the registry first.
func projectCampaign() Campaign {
	var c Campaign
	for _, s := range campaignSuites() {
		p, err := project(s)
		if err != nil {
			c.Unprojected = append(c.Unprojected, err)
			continue
		}
		c.Projected = append(c.Projected, p)
		c.Total += p.Duration
	}
	return c
}
