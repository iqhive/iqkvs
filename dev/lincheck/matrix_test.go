package lincheck_test

import (
	"context"
	"slices"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/lincheck"
	"github.com/iqhive/iqkvs/memory"
)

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
