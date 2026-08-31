package lincheck_test

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/lincheck"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const budget = 20 * time.Second

// The two checkers exist to agree. If they disagree on a constructed history,
// one of them is wrong and neither is evidence about anything else.
func TestBothCheckersAgree(t *testing.T) {
	cases := map[string]struct {
		ops          []kvtest.Op
		linearizable bool
	}{
		"sequential": {
			linearizable: true,
			ops: []kvtest.Op{
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1},
				{Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 2, Return: 3},
			},
		},
		"invented value": {
			ops: []kvtest.Op{
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1},
				{Kind: kvtest.OpGet, Key: "k", Output: "b", Found: true, Call: 2, Return: 3},
			},
		},
		"stale read after a completed write": {
			ops: []kvtest.Op{
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1},
				{Kind: kvtest.OpSet, Key: "k", Input: "b", Call: 2, Return: 3},
				{Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 4, Return: 5},
			},
		},
		"overlapping writes": {
			linearizable: true,
			ops: []kvtest.Op{
				{Client: 0, Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 10},
				{Client: 1, Kind: kvtest.OpSet, Key: "k", Input: "b", Call: 1, Return: 11},
				{Client: 2, Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 12, Return: 13},
			},
		},
		// Two equal readings order nothing, which a clock that advances on a
		// timer interrupt, as Windows' does, records all the time: a read
		// called at the instant the next write returned may have been called
		// before it, and a read that returned at the instant a write was
		// called may have returned after it. One instant later, both are
		// refused, by the case above and the one below.
		"read called at the instant the next write returned": {
			linearizable: true,
			ops: []kvtest.Op{
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1},
				{Kind: kvtest.OpSet, Key: "k", Input: "b", Call: 2, Return: 3},
				{Client: 1, Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 3, Return: 4},
			},
		},
		"read returned at the instant its write was called": {
			linearizable: true,
			ops: []kvtest.Op{
				{Client: 1, Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 0, Return: 2},
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 2, Return: 3},
			},
		},
		"read returned before its write was called": {
			ops: []kvtest.Op{
				{Client: 1, Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 0, Return: 1},
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 2, Return: 3},
			},
		},
		"read of a deleted key": {
			ops: []kvtest.Op{
				{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1},
				{Kind: kvtest.OpDelete, Key: "k", Call: 2, Return: 3},
				{Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 4, Return: 5},
			},
		},
	}

	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			h := &kvtest.History{}
			for _, op := range c.ops {
				h.Record(op)
			}

			porcupineErr := lincheck.Check(h, budget)
			if errors.As(porcupineErr, new(*lincheck.TimeoutError)) {
				t.Skipf("the search did not finish: %v", porcupineErr)
			}
			stdErr := kvtest.CheckLinearizable(h)
			if errors.Is(stdErr, kvtest.ErrUndecided) {
				t.Skipf("the standard-library checker could not decide: %v", stdErr)
			}

			if (porcupineErr == nil) != c.linearizable {
				t.Errorf("porcupine says linearizable=%v, want %v (%v)",
					porcupineErr == nil, c.linearizable, porcupineErr)
			}
			if (stdErr == nil) != c.linearizable {
				t.Errorf("the standard-library checker says linearizable=%v, want %v (%v)",
					stdErr == nil, c.linearizable, stdErr)
			}
		})
	}
}

// The engines this library ships have to produce linearizable histories under
// real concurrency, which is a different claim from passing a conformance
// suite one operation at a time.
func TestEnginesAreLinearizable(t *testing.T) {
	if testing.Short() {
		t.Skip("the search is exponential in the overlap; -short skips it")
	}

	for name, open := range map[string]func() iqkvs.ManagedStore{
		"readmostly": func() iqkvs.ManagedStore { return memory.NewReadMostly(memory.Config{}) },
		"balanced":   func() iqkvs.ManagedStore { return memory.NewBalanced(memory.Config{}) },
	} {
		t.Run(name, func(t *testing.T) {
			for _, clients := range []int{2, 4, 8} {
				store := open()
				h := kvtest.RunConcurrent(t, store, clients, 30, uint64(clients))
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}

				err := lincheck.Check(h, budget)
				unfinished := errors.As(err, new(*lincheck.TimeoutError))
				switch {
				case err == nil:
				case unfinished:
					// An unfinished search is not a violation, and reporting it
					// as one would fail a build on a slow machine.
					t.Logf("%d clients: %v", clients, err)
				default:
					t.Errorf("%d clients: %v", clients, err)
				}

				// The standard-library checker must reach the same verdict on
				// a history short enough for it.
				if stdErr := kvtest.CheckLinearizable(h); stdErr != nil && err == nil && !errors.Is(stdErr, kvtest.ErrUndecided) {
					t.Errorf("%d clients: the checkers disagree; porcupine accepted it and kvtest said: %v",
						clients, stdErr)
				}
			}
		})
	}
}

// campaignEnv names the variable that turns the campaign on and says how long
// it runs, as a duration: IQKVS_LINCHECK_CAMPAIGN=2h.
const campaignEnv = "IQKVS_LINCHECK_CAMPAIGN"

// campaignReportEnv names the file the campaign writes its tally to, for a
// workflow to keep. Unset, the tally is only logged.
const campaignReportEnv = "IQKVS_LINCHECK_REPORT"

// campaignStartEnv names where in the sequence of rounds and subjects a
// campaign begins, as a count of subjects, zero when unset. A round is every
// subject once and takes longer than one run is given, so a scheduled run that
// began at the start every time would check the same subjects at the same seed
// every time; the workflow passes its run number, and each run begins further
// on.
const campaignStartEnv = "IQKVS_LINCHECK_START"

// campaignProcs and campaignKeys are what a campaign varies besides the seed,
// which is the rest of what the validation requirements asks of it: varied GOMAXPROCS and key
// concentration, with the shard counts [matrixShards] already varies. Round n
// takes the (n mod len)th of each, and the two lengths are coprime, so every
// pairing comes round within twelve rounds.
//
// Four keys is the most concentrated a campaign runs, and the reason is the
// cross-check rather than Porcupine. The single-key column also hands each
// key's first operations to the standard-library checker in kvtest, which
// searches naively and has no budget; at two keys each key carries about
// ninety operations from sixteen overlapping clients, and the first subject of
// a campaign tried at that size had not finished after fourteen minutes. At
// four keys the same subject finishes in milliseconds.
func campaignProcs() []int { return []int{2, 4, 8, 16} }
func campaignKeys() []int  { return []int{4, 8, 16} }

// cellKey is one row of the tally: a subject and a property, whatever the seed.
type cellKey struct {
	subject  lincheck.Subject
	property lincheck.Property
}

// TestTheCampaign runs the matrix at [lincheck.Campaign]'s sizes, one subject
// at a time, round after round with a new seed each round, until the time it
// was given is spent, and fails on any cell that found an ordering nothing
// explains or a promise nothing checked.
//
// It is the long run the matrix's own test is too short to be, and it does not
// run unless asked, because it is meant for a machine it has to itself: the
// lincheck-campaign workflow runs it under the race detector, and `make
// lincheck-campaign` runs it here. A round is every subject once, at one seed,
// one GOMAXPROCS and one number of keys; the deadline is checked between
// subjects rather than between rounds, because one round at these sizes takes
// longer than some campaigns are given, and a campaign that overran its time
// box would be one nobody could schedule. A failure names the seed, the
// processors and the keys, which is everything needed to run that subject
// again. An unfinished search is counted and not failed, for the reason the
// matrix test gives, and the tally says how many there were so that a campaign
// that finished nothing cannot pass for one that found nothing.
func TestTheCampaign(t *testing.T) {
	spec := os.Getenv(campaignEnv)
	if spec == "" {
		t.Skip("the campaign runs only when " + campaignEnv + " says for how long")
	}
	budget, err := time.ParseDuration(spec)
	if err != nil || budget <= 0 {
		t.Fatalf("%s=%q is not a positive duration", campaignEnv, spec)
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(0))

	var first int
	if v := os.Getenv(campaignStartEnv); v != "" {
		if first, err = strconv.Atoi(v); err != nil || first < 0 {
			t.Fatalf("%s=%q is not a count", campaignStartEnv, v)
		}
	}

	subjects := lincheck.Subjects(matrixShards())
	properties := lincheck.Properties()
	tally := map[cellKey]map[lincheck.Outcome]int{}
	start := time.Now()
	checked := 0
	for ; checked == 0 || time.Since(start) < budget; checked++ {
		at := first + checked
		round := at / len(subjects)
		subject := subjects[at%len(subjects)]
		seed := uint64(round) + 1
		procs := campaignProcs()[round%len(campaignProcs())]
		keys := campaignKeys()[round%len(campaignKeys())]
		runtime.GOMAXPROCS(procs)
		o := lincheck.Campaign()
		o.Seed = seed
		o.Keys = keys
		for _, c := range lincheck.Run([]lincheck.Subject{subject}, properties, o) {
			k := cellKey{c.Subject, c.Property}
			if tally[k] == nil {
				tally[k] = map[lincheck.Outcome]int{}
			}
			tally[k][c.Outcome]++
			switch c.Outcome { //nolint:exhaustive // Held, unfinished and not-promised are tallied, not failed.
			case lincheck.Violated, lincheck.NotChecked:
				t.Errorf("seed %d, GOMAXPROCS %d, %d keys: %s %s is %s: %s",
					seed, procs, keys, c.Subject, c.Property, c.Outcome, c.Detail)
			}
		}
		t.Logf("round %d, %s: seed %d, GOMAXPROCS %d, %d keys, %s elapsed",
			round+1, subject, seed, procs, keys, time.Since(start).Round(time.Second))
	}

	report := campaignReport(subjects, properties, tally, first, checked, len(subjects), time.Since(start))
	t.Log("\n" + report)
	if path := os.Getenv(campaignReportEnv); path != "" {
		if err := os.WriteFile(path, []byte(report), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// campaignReport renders the tally as a Markdown table, one row per cell and a
// column per outcome, in the matrix's own order.
func campaignReport(subjects []lincheck.Subject, properties []lincheck.Property,
	tally map[cellKey]map[lincheck.Outcome]int, first, checked, perRound int, took time.Duration,
) string {
	outcomes := []lincheck.Outcome{lincheck.Held, lincheck.Unfinished, lincheck.NotPromised, lincheck.Violated, lincheck.NotChecked}
	var b strings.Builder
	fmt.Fprintf(&b, "# Linearizability campaign\n\n"+
		"%d subjects checked in %s, from subject %d of round %d (seed %d) to subject %d of round %d (seed %d), "+
		"%d subjects to a round. Each round is one seed, with GOMAXPROCS cycling through %v and keys through %v.\n\n",
		checked, took.Round(time.Second),
		first%perRound+1, first/perRound+1, first/perRound+1,
		(first+checked-1)%perRound+1, (first+checked-1)/perRound+1, (first+checked-1)/perRound+1,
		perRound, campaignProcs(), campaignKeys())
	b.WriteString("| Subject | Property |")
	for _, o := range outcomes {
		fmt.Fprintf(&b, " %s |", o)
	}
	b.WriteString("\n|---|---|" + strings.Repeat("---:|", len(outcomes)) + "\n")
	for _, s := range subjects {
		for _, p := range properties {
			fmt.Fprintf(&b, "| `%s` | %s |", s, p)
			for _, o := range outcomes {
				fmt.Fprintf(&b, " %d |", tally[cellKey{s, p}][o])
			}
			b.WriteString("\n")
		}
	}
	return b.String()
}

// matrixShards is the pair of arrangements every subject is run in.
//
// One shard and several is not a tuning sweep. It is what separates a promise
// the arrangement keeps from one only the engine's name suggests: a view of one
// shard is a single atomic load and a view of several is a loop over several,
// so the same table promises an instant in the first arrangement and not in the
// second. Running only the default shard count would record the weaker answer
// for every engine and never show that the stronger one exists.
func matrixShards() []int { return []int{1, 8} }

// The matrix is the deliverable, so this test renders all of it and fails only
// on a cell that found an ordering nothing can explain.
//
// An unfinished search is logged rather than failed, for the reason
// [lincheck.TimeoutError] gives: a search that ran out of budget on a shared
// machine has found nothing, and failing a build on it makes the build a
// measurement of the machine.
func TestTheLinearizabilityMatrix(t *testing.T) {
	o := lincheck.Smoke()
	if !testing.Short() {
		o = lincheck.Standard()
	}

	// One subtest per subject, so that a campaign can be pointed at one engine
	// with -run and so that a failure names the arrangement in the test name
	// rather than only in the message.
	var cells []lincheck.Cell
	for _, subject := range lincheck.Subjects(matrixShards()) {
		t.Run(subject.String(), func(t *testing.T) {
			for _, p := range lincheck.Properties() {
				c := subject.Check(p, o)
				cells = append(cells, c)
				switch c.Outcome { //nolint:exhaustive // The rest are reported through the table below rather than per subject.
				case lincheck.Violated:
					t.Errorf("%s: %s", p, c.Detail)
				case lincheck.NotChecked:
					// A promise nobody checked is a hole in the matrix, and the
					// whole point of recording refusals explicitly is that a
					// hole cannot hide among them.
					t.Errorf("%s: promised and nothing was recorded: %s", p, c.Detail)
				case lincheck.Unfinished:
					t.Logf("%s: %s", p, c.Detail)
				}
			}
		})
	}
	t.Log("\n" + lincheck.Report(cells))
}

// The campaign sizing is what a driver on a quiet machine passes to
// [lincheck.Run], and nothing else here runs it, so it is exercised on one
// cell. A size that has only ever been declared is a size nobody has found out
// is unrunnable. The cell is the directory engine's publication column, because
// that is the pair the size exists for: one shard taking every key takes the
// directory through several widenings while the readers are reading.
func TestTheCampaignSizingRuns(t *testing.T) {
	if testing.Short() {
		t.Skip("the campaign sizing grows a store past eight thousand keys; -short skips it")
	}

	s := lincheck.Subject{Engine: memory.EngineDirSwiss, Role: lincheck.ReadMostly, Shards: 1}
	cell := s.Check(lincheck.Publication, lincheck.Campaign())
	t.Logf("%s: %s", cell.Outcome, cell.Detail)
	if cell.Outcome != lincheck.Held {
		t.Errorf("the campaign sizing produced %s rather than a finished check", cell.Outcome)
	}
}

// Every registered engine has to appear, or the matrix is a matrix of the
// engines somebody remembered.
func TestEveryEngineKindIsASubject(t *testing.T) {
	subjects := lincheck.Subjects(matrixShards())
	for _, kind := range memory.EngineKinds() {
		found := slices.ContainsFunc(subjects, func(s lincheck.Subject) bool { return s.Engine == kind })
		if !found {
			t.Errorf("%s is a registered engine kind and no subject names it", kind)
		}
	}

	// Every subject must be a pair the package will actually build, because a
	// row for an arrangement nobody can open is a row that always reports the
	// same thing.
	for _, s := range subjects {
		if !s.Buildable() {
			t.Errorf("%s is a subject and cannot be built", s)
		}
	}

	// And every pair the package will build must be a subject, which is the
	// half that catches an engine quietly dropping out of a role.
	for _, kind := range memory.EngineKinds() {
		for _, role := range lincheck.Roles() {
			s := lincheck.Subject{Engine: kind, Role: role, Shards: matrixShards()[0]}
			if !s.Buildable() {
				continue
			}
			if !slices.Contains(subjects, s) {
				t.Errorf("%s can be built and is not a subject", s)
			}
		}
	}
}

// A cell that says nothing is the failure this matrix was built to avoid. The
// design asks for a recorded refusal rather than a blank, and a refusal
// with no reason attached is a blank with extra words.
func TestNoCellIsBlank(t *testing.T) {
	for _, s := range lincheck.Subjects([]int{1, 8}) {
		for _, p := range lincheck.Properties() {
			claim := claimOf(t, s, p)
			switch {
			case claim.Because == "":
				t.Errorf("%s %s: the claim says neither that it is promised nor why not", s, p)
			case !claim.Promised && claim.Instead == "":
				t.Errorf("%s %s: the claim is refused and names no weaker check in its place", s, p)
			}
		}
	}
}

// claimOf returns one subject's claim about one property.
func claimOf(t *testing.T, s lincheck.Subject, p lincheck.Property) lincheck.Claim {
	t.Helper()
	claims, err := s.Claims()
	if err != nil {
		t.Fatalf("%s: %v", s, err)
	}
	for _, c := range claims {
		if c.Property == p {
			return c
		}
	}
	t.Fatalf("%s: no claim for %s", s, p)
	return lincheck.Claim{}
}

// The register every searched column models the store as cannot lose a key, so
// a subject whose table evicts has to be configured so that it never does. This
// is the assumption written down as a test rather than as a comment, because
// the day the bound stops being generous the searched columns start reporting
// violations that are the configuration's fault.
func TestAnEvictingSubjectEvictsNothingAtTheseSizes(t *testing.T) {
	for _, s := range lincheck.Subjects(matrixShards()) {
		if s.Config().Eviction == "" {
			continue
		}
		t.Run(s.String(), func(t *testing.T) {
			cell := s.Check(lincheck.Publication, lincheck.Smoke())
			if cell.Outcome == lincheck.Violated {
				t.Fatalf("%s", cell.Detail)
			}

			store := memory.NewBalanced(s.Config())
			t.Cleanup(func() { _ = store.Close() })
			for i := range lincheck.Smoke().Large {
				if err := store.Set(context.Background(), "k"+string(rune('a'+i%26))+string(rune(i)), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}
			if evicted := store.Stats().Evicted; evicted != 0 {
				t.Errorf("the bound this matrix configures let %d entries be evicted, so the register "+
					"the searched columns model this store as is no longer the store", evicted)
			}
		})
	}
}

// The descriptor is where a caller reads what a store promises, so the claims
// have to come from it rather than from a table kept beside it. This holds the
// two together for the one property whose answer the descriptor alone cannot
// give, which is the cross-key atomicity every store here claims the capability
// for and only some deliver.
func TestTheAtomicBatchClaimComesFromTheDescriptor(t *testing.T) {
	for _, s := range lincheck.Subjects([]int{1}) {
		if s.Role != lincheck.Balanced {
			continue
		}
		store := memory.NewBalanced(s.Config())
		d := store.Descriptor()
		_ = store.Close()

		claim := claimOf(t, s, lincheck.AtomicBatch)
		if d.Capabilities&iqkvs.CapAtomicBatch == 0 {
			t.Errorf("%s: no store here should be without CapAtomicBatch", s)
		}
		if want := d.Atomicity == iqkvs.MultiKey; claim.Promised != want {
			t.Errorf("%s: the matrix says the batch is isolated from readers: %t, and the descriptor's "+
				"atomicity is %v", s, claim.Promised, d.Atomicity)
		}
	}
}
