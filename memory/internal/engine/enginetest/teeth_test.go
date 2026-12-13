package enginetest_test

import (
	"errors"
	"math"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
	"github.com/iqhive/iqkvs/memory/internal/mutexmap"
	"github.com/iqhive/iqkvs/memory/internal/rmk"
)

// A contract every table passes proves nothing about the contract, and a
// check that cannot fail is only visible by breaking the table it checks. So
// each case here is a real table with one behaviour broken the way a table
// could break it, and [enginetest.Run] is run against it and required to fail
// with the words the checks that exist for that defect give.
//
// The suite runs in a child process, because a contract failure is a test
// failure and there is no way to expect one in-process. The child is this
// binary, told by the environment which broken table to build. Under a
// coverage run it is given the coverage directory, so what it executes
// counts; kvtest's TestTheSuiteFailsABrokenStore does the same for the store
// contract.
func TestTheSuiteFailsABrokenTable(t *testing.T) {
	if os.Getenv(teethEnv) != "" {
		t.Skip("running as the child")
	}
	args := teethChildArgs(os.Args[1:])

	for _, c := range teethCases() {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			run := "-test.run=^TestTeethChild$"
			if c.only != "" {
				run += "/^(" + c.only + ")$"
			}
			cmd := exec.CommandContext(t.Context(), os.Args[0], append(slices.Clone(args), run)...)
			cmd.Env = append(os.Environ(), teethEnv+"="+c.name)
			if c.inFlight {
				procs := max(runtime.GOMAXPROCS(0), inFlightProcs)
				cmd.Env = append(cmd.Env, "GOMAXPROCS="+strconv.Itoa(procs))
			}
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("the suite passed a table that %s", c.defect)
			}
			for _, want := range c.want {
				if !strings.Contains(string(out), want) {
					t.Errorf("the suite failed a table that %s, but did not say %q:\n%s",
						c.defect, want, tail(string(out), 40))
				}
			}
		})
	}
}

// inherited names the test flags a child is given when the parent has them.
// The coverage directory is how what the child runs is counted, and the
// timeout bounds a child whose parent was stopped before it could wait for
// it. Nothing else the parent was run with is about the child: its selection
// is its own, and a profile or log handed to it would be written over the
// parent's.
var inherited = []string{"gocoverdir", "timeout"}

// teethChildArgs returns the arguments a child is started with, less its
// selection: the flags in [inherited] that the parent has, in either of the
// spellings the flag package accepts and with the value inline or as the next
// argument.
func teethChildArgs(parent []string) []string {
	var args []string
	for i := 0; i < len(parent); i++ {
		a := parent[i]
		if !strings.HasPrefix(a, "-") {
			continue
		}
		name, _, inline := strings.Cut(strings.TrimPrefix(a[1:], "-"), "=")
		name, ok := strings.CutPrefix(name, "test.")
		if !ok || !slices.Contains(inherited, name) {
			continue
		}
		args = append(args, a)
		if !inline && i+1 < len(parent) {
			i++
			args = append(args, parent[i])
		}
	}
	return args
}

func TestTeethChildArgs(t *testing.T) {
	parent := []string{
		"-test.paniconexit0",
		"-test.timeout=10m0s",
		"-test.gocoverdir=/tmp/cover",
		"-test.v=test2json",
		"-test.count=1",
		"-test.failfast",
		"-test.testlogfile=/tmp/testlog.txt",
		"-test.coverprofile=/tmp/cover.out",
		"-test.run=^TestTheSuiteFailsABrokenTable$",
		"-test.shuffle=on",
		"--test.timeout", "5m",
		"-test.gocoverdir", "/tmp/cover2",
	}
	want := []string{
		"-test.timeout=10m0s",
		"-test.gocoverdir=/tmp/cover",
		"--test.timeout", "5m",
		"-test.gocoverdir", "/tmp/cover2",
	}
	if got := teethChildArgs(parent); !slices.Equal(got, want) {
		t.Errorf("a child of a parent run with\n\t%v\nwas given\n\t%v\nwant\n\t%v", parent, got, want)
	}
}

// TestTeethChild is the child: the suite over one broken table.
func TestTeethChild(t *testing.T) {
	name := os.Getenv(teethEnv)
	if name == "" {
		t.Skip("run by TestTheSuiteFailsABrokenTable")
	}
	i := slices.IndexFunc(teethCases(), func(c teethCase) bool { return c.name == name })
	if i < 0 {
		t.Fatalf("no broken table is called %q", name)
	}
	build := teethCases()[i].build
	newTable := func(*testing.T) engine.Engine { return build() }
	if teethCases()[i].snapshots {
		enginetest.RunSnapshotIsOneInstant(t, newTable)
		return
	}
	enginetest.Run(t, newTable)
}

const teethEnv = "IQKVS_ENGINETEST_TEETH"

type teethCase struct {
	name   string
	defect string
	// want is what the suite has to say about the table, every item of it:
	// the words of a check, or the line naming a subtest that failed where
	// two checks share their words.
	want  []string
	build func() engine.Engine
	// only names the checks the child runs, as a pattern for the second
	// element of -test.run, when running the rest would cost time and say
	// nothing about the defect: a table that yields the processor inside
	// every write is slow to put through the concurrent cases under the race
	// detector. Empty runs the whole suite.
	only string
	// inFlight marks a defect that shows only while one goroutine's write is
	// inside the table and another goroutine reads, walks or writes. With a
	// single P the goroutines of a check need not meet there at all: the walks
	// of OrderedRangeIsBytewise can all finish before the scheduler first runs
	// a writer, and the suite then passes the table. So the child is given
	// at least [inFlightProcs] Ps, and no fewer than the parent is running
	// with, whatever GOMAXPROCS it would otherwise inherit. The kernel
	// interleaves the threads that run those Ps even on one processor.
	inFlight bool
	// snapshots runs [enginetest.RunSnapshotIsOneInstant] in place of the
	// suite.
	snapshots bool
}

// inFlightProcs is the GOMAXPROCS a [teethCase.inFlight] child is given at
// the least.
const inFlightProcs = 4

func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// orderedTable is a table with ordered walks and snapshots, which is what a
// broken table is built on when what it breaks is only checked on a table
// that has them.
type orderedTable interface {
	engine.Engine
	engine.Snapshotter
}

// plain is a table with neither, which is the cheaper one to run the suite
// over.
func plain() engine.Engine { return mutexmap.New(mutexmap.Config{Shards: 4}) }

func ordered() orderedTable { return rmk.New(rmk.Config{Shards: 4, Ordered: true}) }

// failed is the line the suite prints for a subtest that failed.
func failed(subtest string) string { return "--- FAIL: TestTeethChild/" + subtest + " " }

var errRefused = errors.New("the table refused the write")

func teethCases() []teethCase {
	return []teethCase{
		{
			name: "GetFindsNothing", defect: "finds nothing it was given",
			want: []string{
				"a written record was not found",
				"revision 0 did not increase past 0",
				`a declined update changed the value to ""`,
				`a failed update changed the value to ""`,
				"the entry was invisible before its expiry",
				"an entry whose deadline had not passed was invisible",
				"at the smallest instant there is, an entry with an ordinary deadline was reported expired",
				"reads back present=false",
				"the entry with no deadline is gone",
				"the sweep removed an entry with no expiry",
				"was not a key ExpireKeys should have removed, and it is gone",
				"was replaced after its old deadline passed and ExpireKeys removed it anyway",
				"an entry with no deadline was removed by a call that should have done nothing",
				"the named removal took",
				"the table is unusable after Clear",
				`"a": "" found=false`,
				`a rejected batch changed a value to ""`,
				`final value ""`,
			},
			build: func() engine.Engine { return getFindsNothing{plain()} },
		},
		{
			name: "GetFindsGhosts", defect: "finds a record under every key it has not got",
			want: []string{
				"an empty table returned a record",
				"the entry survived deletion",
				"the entry was visible at its expiry",
				"an entry whose deadline had passed was visible",
				"reads back present=true",
				"was named and due and is still in the table",
				"found a key that Clear removed",
				"a rejected batch created a key",
			},
			build: func() engine.Engine { return getFindsGhosts{plain()} },
		},
		{
			name: "GetReturnsAnEmptyRecord", defect: "finds what it holds and hands back an empty record",
			want: []string{
				`value ""`,
				"the table assigned revision zero",
				"revision 0 did not increase past 0",
			},
			build: func() engine.Engine { return getReturnsEmpty{plain()} },
		},
		{
			name: "DeleteReportsNothing", defect: "reports nothing about what a deletion removed",
			want: []string{
				"the deletion did not report the previous value",
				"removing an entry the table was holding reported that it had removed nothing",
				"PrevPresent is false for a slot the deletion actually freed: a front end",
				failed("ExpiredEntriesAreAccountedWhereTheyAre/BatchDelete"),
				"position 0 reported PrevPresent=false, want true",
				"the reported stream leaves a count of 1 and Len is 0",
			},
			build: func() engine.Engine { return deleteReportsNothing{plain()} },
		},
		{
			name: "FoundInverted", defect: "tells an update the opposite of whether the entry is there",
			want: []string{
				"an absent key was reported as found",
				`the update saw "first" found=false`,
				"an expired entry was reported as present",
				"an entry the table holds was reported found=false present=true",
				"the deletion did not report the previous value",
				"the callback was told the entry was there",
				failed("ExpiredEntriesAreAccountedWhereTheyAre/Overwrite"),
				failed("ExpiredEntriesAreAccountedWhereTheyAre/BatchOverwrite"),
				failed("ExpiredEntriesAreAccountedWhereTheyAre/AtomicBatchDelete"),
				"PrevFound is true for an entry whose deadline had passed",
				"position 0 was told found=true, want false",
				"the second write to the same key saw",
			},
			build: func() engine.Engine { return foundInverted{plain()} },
		},
		{
			name: "PresentIsFound", defect: "reports the slot as held only when the entry can be seen",
			want: []string{
				"the callback was told the slot was free, so a front end",
				"the callback was told the slot was free for an entry it was about to remove",
				"PrevPresent is false for an entry that was still holding its slot: a front end",
				"PrevPresent is false for a slot the deletion actually freed: a front end",
				failed("ExpiredEntriesAreAccountedWhereTheyAre/BatchOverwrite"),
				failed("ExpiredEntriesAreAccountedWhereTheyAre/AtomicBatchDelete"),
				"position 0 was told present=false, want true",
				"position 0 reported PrevPresent=false, want true",
				"the reported stream leaves a count of",
			},
			build: func() engine.Engine { return presentIsFound{plain()} },
		},
		{
			name: "SwallowsErrors", defect: "carries on when an update refuses",
			want: []string{
				"the error was swallowed",
				"the batch was accepted",
			},
			build: func() engine.Engine { return swallowsErrors{plain()} },
		},
		{
			name: "AppliesARefusal", defect: "applies what an update decided and then reports its error",
			want: []string{
				`a failed update changed the value to "changed"`,
				`a rejected batch changed a value to "changed"`,
			},
			build: func() engine.Engine { return appliesARefusal{plain()} },
		},
		{
			name: "RefusesEveryWrite", defect: "refuses every write",
			want: []string{
				`writing "k": the table refused the write`,
				`updating "k": the table refused the write`,
				failed("BatchAppliesEveryKey"),
				"concurrent operation(s) produced a value that was never written or failed",
				`the parked write of "fenced0" failed: the table refused the write`,
			},
			build: func() engine.Engine { return refusesWrites{plain()} },
		},
		{
			name: "RefusesEveryBatch", defect: "refuses every batch",
			want: []string{
				failed("ExpiredEntriesAreAccountedWhereTheyAre/BatchOverwrite"),
				failed("ExpiredEntriesAreAccountedWhereTheyAre/AtomicBatchDelete"),
				failed("ARepeatedKeyInABatchOccupiesOneSlot/Batch/SetTwice"),
				failed("BatchAppliesEveryKey"),
				failed("BatchSeesItsOwnEarlierWrites"),
				"batch (atomic=false): the table refused the write",
			},
			build: func() engine.Engine { return refusesBatches{ordered()} },
		},
		{
			name: "ReadingDeletes", defect: "removes an expired entry when a read meets it",
			want:  []string{"reading removed the expired entry; Len is 0"},
			build: func() engine.Engine { return readingDeletes{plain()} },
		},
		{
			name: "DeadlinesComparedUnsigned", defect: "compares deadlines as unsigned numbers when it reads",
			want: []string{
				"a walk at -1500 visited [later], and only the entry due at -2000 has expired",
				"a walk at the smallest instant there is visited [due later], and the table is holding all three",
				"at the smallest instant there is, an entry with an ordinary deadline was reported expired",
				"a walk at the smallest instant there is visited 4 entries, and the table holds 7",
			},
			build: func() engine.Engine { return unsignedDeadlines{plain()} },
		},
		{
			name: "SweepDoesNothing", defect: "reclaims nothing and reports nothing pending",
			want: []string{
				"the shards report no pending expiry while the table holds a deadline",
				"of them are due to be there",
				"swept 0 entries, want 1",
				"expired []",
				"the shards report no pending deadline while the table still holds one",
				"a budgeted sweep reclaimed nothing at all",
				"the walk removed 0 of the 20 entries that were due",
				"the sweep reclaimed 0 entries, want 1",
			},
			build: func() engine.Engine { return sweepDoesNothing{plain()} },
		},
		{
			name: "SweepIgnoresTheBudget", defect: "sweeps a whole shard whatever budget it was given",
			want:  []string{"a budget of one reclaimed"},
			build: func() engine.Engine { return sweepIgnoresBudget{plain()} },
		},
		{
			name: "SweepNamesTheEndOfTime", defect: "reports the largest instant there is as the next deadline",
			want: []string{
				"report a pending expiry of 9223372036854775807, later than the deadline",
				"the shards report the next deadline at 9223372036854775807, which is still to come",
				"reported a pending expiry of 9223372036854775807",
			},
			build: func() engine.Engine { return sweepNamesTheEnd{plain()} },
		},
		{
			name: "SweepOvercounts", defect: "reports one more removal than it made",
			want: []string{
				"reclaimed 1 entries with nothing expiring",
				"swept 5 entries, want 1",
			},
			build: func() engine.Engine { return sweepOvercounts{plain()} },
		},
		{
			name: "SweepIsSilent", defect: "does not announce what a sweep removes",
			want:  []string{"expired []"},
			build: func() engine.Engine { return sweepIsSilent{plain()} },
		},
		{
			name: "SweepKeepsTheBytes", defect: "does not give back the bytes of what a sweep removes",
			want: []string{
				"after the sweep reclaimed the entry the table reports 3 bytes of keys and 5 of values",
				"after the named removal, and",
			},
			build: func() engine.Engine { return &sweepKeepsBytes{Engine: plain()} },
		},
		{
			name: "ExpireKeysDoesNothing", defect: "removes nothing it is told to expire",
			want: []string{
				"ExpireKeys reported 0 removals",
				"ExpireKeys announced []",
				`"due" was named and due and is still in the table`,
				"the table holds 5 entries after two of five were expired",
				"ExpireKeys removed 0 entries, want 1",
				"ExpireKeys removed 0 of the 20 entries that were due",
			},
			build: func() engine.Engine { return expireKeysDoesNothing{plain()} },
		},
		{
			name: "ExpireKeysIgnoresDeadlines", defect: "removes every key it is told to expire, due or not",
			want: []string{
				"ExpireKeys reported 4 removals",
				`"not due" was not a key ExpireKeys should have removed, and it is gone`,
				"ExpireKeys removed 2 entries, and none of the three it was given was still due",
				"was replaced after its old deadline passed and ExpireKeys removed it anyway",
				"given a key with no deadline, ExpireKeys removed 1 entries",
				"an entry with no deadline was removed by a call that should have done nothing",
			},
			build: func() engine.Engine { return expireKeysIgnoresDeadlines{plain()} },
		},
		{
			name: "ExpireKeysAnnouncesAnEmptyRecord", defect: "announces an empty record for what it expires",
			want:  []string{`the record announced for "also due" held ""`},
			build: func() engine.Engine { return expireKeysAnnouncesEmpty{plain()} },
		},
		{
			name: "ExpireKeysKeepsTheCount", defect: "counts what ExpireKeys removed as still held",
			want: []string{
				"the table holds 5 entries after two of five were expired",
				"after the entry was expired the table reports",
				"the table holds 2 entries after the expiry, want 1",
				"the table holds 40 entries after the named removal and 20 after the walk",
			},
			build: func() engine.Engine { return &expireKeysKeepsCount{Engine: plain()} },
		},
		{
			name: "RangeIgnoresDeadlines", defect: "walks expired entries as live ones",
			want: []string{
				"a walk at -1500 visited [due later ordinary]",
				"Range visited [a b c expired], want [a b c]",
				"a walk visited 1 entries past the deadline",
			},
			build: func() engine.Engine { return rangeIgnoresDeadlines{plain()} },
		},
		{
			name: "RangeIgnoresStop", defect: "walks on after it is asked to stop",
			want:  []string{"Range visited 10 entries after being asked to stop"},
			build: func() engine.Engine { return rangeIgnoresStop{plain()} },
		},
		{
			name: "RangeSeesNothing", defect: "walks nothing",
			want: []string{
				"a walk at -1500 visited []",
				"a walk at the smallest instant there is visited []",
				"a walk at the smallest instant there is visited 0 entries",
				"the table holds no expiring entry at all",
				"Range visited [], want [a b c]",
				"after the writes the walk was empty, so the order was not checked",
				`after Fence returned, a walk did not show "fenced0"`,
			},
			build: func() engine.Engine { return rangeSeesNothing{ordered()} },
		},
		{
			name: "RangeCarriesNoValue", defect: "hands a walk an empty value",
			want:  []string{`"a" carried value ""`},
			build: func() engine.Engine { return rangeCarriesNoValue{plain()} },
		},
		{
			name: "BytesSummed", defect: "reports the key and value bytes together as keys",
			want: []string{
				"a table holding one entry reports 8 bytes of keys and 0 of values, want 3 and 5",
				"after overwriting, the table reports 15 bytes of keys and 0 of values, want 3 and 12",
				"before the deadline the table reports 8 bytes of keys and 0 of values, want 3 and 5",
			},
			build: func() engine.Engine { return bytesSummed{plain()} },
		},
		{
			name: "BytesCountNothing", defect: "reports no bytes whatever it holds",
			want: []string{
				"a table holding one entry reports 0 bytes of keys and 0 of values, want 3 and 5",
				"writing an entry did not change the byte count, so this cannot check the removal",
			},
			build: func() engine.Engine { return bytesCountNothing{plain()} },
		},
		{
			name: "BytesCountAHeader", defect: "counts sixteen bytes it does not hold",
			want: []string{
				"an empty table reports Len=0 and 16 bytes of keys and 0 of values",
				"after Clear, Len=0 and 16 bytes of keys and 0 of values",
				"the key or its value was counted once per occurrence rather than once",
			},
			build: func() engine.Engine { return bytesCountAHeader{plain()} },
		},
		{
			name: "DeletionKeepsTheBytes", defect: "does not give back the bytes of a deleted entry",
			want: []string{
				"after deleting everything, Len=0 and 3 bytes of keys and 12 of values",
				"after deleting an expired entry the table reports 1 bytes of keys",
				"after a batch deleted an expired entry the table reports 1 bytes of keys",
			},
			build: func() engine.Engine { return &deletionKeepsBytes{Engine: plain()} },
		},
		{
			name: "AccountsWhatItCanSee", defect: "counts its entries and bytes by what an operation can see",
			want: []string{
				"Len = 2 after overwriting an expired entry, want 1: the entry was counted twice",
				"after overwriting an expired entry with a value of the same size the table reports",
				"Len = 1 after deleting an expired entry, want 0",
				"after deleting an expired entry the table reports",
				"Len = 2 after a batch overwrote an expired entry, want 1",
				"after a batch overwrote an expired entry with a value of the same size",
				"Len = 1 after a batch deleted an expired entry, want 0",
				"after a batch deleted an expired entry the table reports",
				"the reported stream leaves a count of 1 and Len is 2",
				"Len = 2 after the batch, want 1",
			},
			build: func() engine.Engine { return newVisibleAccounting(plain()) },
		},
		{
			name: "LenCountsEverythingTwice", defect: "reports twice the entries it holds",
			want: []string{
				failed("LenAndBytes"),
				"the table holds 4 entries after one of its three was removed",
				"the table holds 6 entries after two of five were expired",
				"the table holds 2 entries after the expiry, want 1",
				"of them are due to be there",
				"Len = 2 after the batch, want 1",
			},
			build: func() engine.Engine { return lenTwice{plain()} },
		},
		{
			name: "BytesCountWhatWasLastVisible", defect: "reports its size as what was visible at the last instant it was given",
			want: []string{
				"with the entry past its deadline and no sweep run, the table reports 0 bytes of keys and 0 of values, want 3 and 5",
			},
			build: func() engine.Engine { return &bytesLastVisible{Engine: plain()} },
		},
		{
			name: "ClearDoesNothing", defect: "clears nothing",
			want: []string{
				"after Clear, Len=50",
				`Get("k0") found a key that Clear removed`,
			},
			build: func() engine.Engine { return clearDoesNothing{plain()} },
		},
		{
			name: "ClearLeavesTheWalk", defect: "hides what Clear removed from reads and not from walks",
			want:  []string{"Range yielded 50 entries after Clear"},
			build: func() engine.Engine { return &clearLeavesTheWalk{Engine: plain()} },
		},
		{
			name: "BatchPlannedAgainstTheStart", defect: "tells every position of a batch the state from before it",
			want: []string{
				`the second write to the same key saw "" found=false`,
				"position 1 was told found=false, want true",
				"position 1 was told present=false, want true",
				"position 1 reported PrevPresent=false, want true",
				"the reported stream leaves a count of 2 and Len is 1",
				"position 1 was told present=true, want false",
			},
			build: func() engine.Engine { return batchPlannedAtStart{plain()} },
		},
		{
			name: "BatchReportsOneResultTooMany", defect: "returns one result more than the keys it was given",
			want:  []string{"got 4 results for 3 keys"},
			build: func() engine.Engine { return batchExtraResult{plain()} },
		},
		{
			name: "SnapshotIsLive", defect: "hands out the live table as a snapshot",
			want: []string{
				`the snapshot shows "changed" found=true`,
				"the snapshot shows a key written after it was taken",
				"the snapshot holds 2 entries, want 1",
			},
			build: func() engine.Engine { return snapshotIsLive{ordered()} },
		},
		{
			name: "SnapshotIsSmeared", defect: "reads each part of a snapshot at a different moment",
			want: []string{
				failed("OrderedWrites"),
				failed("AtomicBatches"),
				"snapshots show a state the table was never in",
			},
			build:     func() engine.Engine { return snapshotIsSmeared{ordered()} },
			inFlight:  true,
			snapshots: true,
		},
		{
			name: "SnapshotWalkReversed", defect: "walks a snapshot backwards while claiming order",
			want:  []string{"the snapshot handed back"},
			build: func() engine.Engine { return snapshotWalk{orderedTable: ordered(), reversed: true} },
		},
		{
			name: "SnapshotWalkEmpty", defect: "walks nothing in a snapshot",
			want:  []string{"the snapshot's walk was empty, so its order was not checked"},
			build: func() engine.Engine { return snapshotWalk{orderedTable: ordered()} },
		},
		{
			name: "ClaimsAnOrderItDoesNotKeep", defect: "claims ordered walks and keeps no order",
			want:  []string{"after the writes the walk handed back"},
			build: func() engine.Engine { return claimsOrder{plain()} },
		},
		{
			name: "OrderBreaksUnderWrites", defect: "walks out of order while a write is in flight",
			want:     []string{"a walk under concurrent writes handed back"},
			build:    func() engine.Engine { return newInFlight(ordered(), inFlightDisorder) },
			only:     "OrderedRangeIsBytewise",
			inFlight: true,
		},
		{
			name: "WalkGivesUpUnderWrites", defect: "ends a walk when a write is in flight",
			want:     []string{"of the 64 keys no writer touched, so its order was not checked"},
			build:    func() engine.Engine { return newInFlight(ordered(), inFlightGivesUp) },
			only:     "OrderedRangeIsBytewise",
			inFlight: true,
		},
		{
			name: "WritesCollide", defect: "refuses a write that meets another one in flight",
			want: []string{
				"concurrent operation(s) produced a value that was never written or failed",
				"concurrent write(s) failed",
			},
			build:    func() engine.Engine { return newInFlight(ordered(), inFlightCollides) },
			only:     "ConcurrentReadsAndWrites|OrderedRangeIsBytewise",
			inFlight: true,
		},
		{
			name: "TornReads", defect: "hands a read a half-written value while a write is in flight",
			// The writers in the case this is for never fail against this
			// table, so its message is the readers'. That case holds some of
			// its writes inside the table until a read has begun, so it meets
			// this table's defect whether or not the scheduler would have, and
			// does not lean on the pause the table makes in its writes. It used
			// to, and on macOS it once passed this table: there the pause lasts
			// about the microsecond it asks for, where on Linux a writer whose
			// processor has nothing else to run sleeps a whole millisecond,
			// because the runtime's poller waits in milliseconds.
			want:     []string{"concurrent operation(s) produced a value that was never written or failed"},
			build:    func() engine.Engine { return newInFlight(plain(), inFlightTears) },
			only:     "ConcurrentReadsAndWrites",
			inFlight: true,
		},
		{
			name: "FenceReturnsAtOnce", defect: "fences nothing",
			want:  []string{`Fence returned while the write of "fenced`, `" was still inside`},
			build: func() engine.Engine { return fenceReturns{plain()} },
		},
	}
}

// getFindsNothing answers every read with a miss.
type getFindsNothing struct{ engine.Engine }

func (getFindsNothing) Get(uint64, string, int64) (engine.Record, bool) {
	return engine.Record{}, false
}

// getFindsGhosts answers a read of a key it has not got with a record.
type getFindsGhosts struct{ engine.Engine }

func (g getFindsGhosts) Get(h uint64, key string, now int64) (engine.Record, bool) {
	if r, ok := g.Engine.Get(h, key, now); ok {
		return r, true
	}
	return engine.Record{Val: "ghost", Ver: 1}, true
}

// getReturnsEmpty answers a read of a key it holds with an empty record.
type getReturnsEmpty struct{ engine.Engine }

func (g getReturnsEmpty) Get(h uint64, key string, now int64) (engine.Record, bool) {
	_, ok := g.Engine.Get(h, key, now)
	return engine.Record{}, ok
}

// deleteReportsNothing leaves the result of every deletion empty but for its
// action.
type deleteReportsNothing struct{ engine.Engine }

func forgetDeletion(res engine.Result) engine.Result {
	if res.Action == engine.ActionDelete {
		return engine.Result{Action: engine.ActionDelete}
	}
	return res
}

func (d deleteReportsNothing) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	res, err := d.Engine.Update(h, key, now, fn)
	return forgetDeletion(res), err
}

func (d deleteReportsNothing) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	res, err := d.Engine.UpdateMany(hs, keys, now, fn, atomicBatch)
	for i := range res {
		res[i] = forgetDeletion(res[i])
	}
	return res, err
}

// foundInverted tells an update the opposite of whether the entry can be
// seen, and reports the opposite back.
type foundInverted struct{ engine.Engine }

func (f foundInverted) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	res, err := f.Engine.Update(h, key, now, func(cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
		return fn(cur, !found, present)
	})
	res.PrevFound = !res.PrevFound
	return res, err
}

func (f foundInverted) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	res, err := f.Engine.UpdateMany(hs, keys, now, func(i int, cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
		return fn(i, cur, !found, present)
	}, atomicBatch)
	for i := range res {
		res[i].PrevFound = !res[i].PrevFound
	}
	return res, err
}

// presentIsFound reports a slot as held only when its entry can be seen.
type presentIsFound struct{ engine.Engine }

func (p presentIsFound) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	res, err := p.Engine.Update(h, key, now, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		return fn(cur, found, found)
	})
	res.PrevPresent = res.PrevFound
	return res, err
}

func (p presentIsFound) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	res, err := p.Engine.UpdateMany(hs, keys, now, func(i int, cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		return fn(i, cur, found, found)
	}, atomicBatch)
	for i := range res {
		res[i].PrevPresent = res[i].PrevFound
	}
	return res, err
}

// swallowsErrors turns an update's refusal into a decision to change
// nothing, and reports no error.
type swallowsErrors struct{ engine.Engine }

func (s swallowsErrors) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	return s.Engine.Update(h, key, now, func(cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
		next, action, err := fn(cur, found, present)
		if err != nil {
			return cur, engine.ActionNone, nil
		}
		return next, action, nil
	})
}

func (s swallowsErrors) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	return s.Engine.UpdateMany(hs, keys, now, func(i int, cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
		next, action, err := fn(i, cur, found, present)
		if err != nil {
			return cur, engine.ActionNone, nil
		}
		return next, action, nil
	}, atomicBatch)
}

// appliesARefusal applies what an update decided and then reports the error
// it decided it with. A refused position of a batch is applied as a write.
type appliesARefusal struct{ engine.Engine }

func (a appliesARefusal) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	var refusal error
	res, err := a.Engine.Update(h, key, now, func(cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
		next, action, err := fn(cur, found, present)
		refusal = err
		return next, action, nil
	})
	if err == nil {
		err = refusal
	}
	return res, err
}

func (a appliesARefusal) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	var refusal error
	res, err := a.Engine.UpdateMany(hs, keys, now, func(i int, cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
		next, action, err := fn(i, cur, found, present)
		if err != nil {
			refusal = err
		}
		return next, action, nil
	}, atomicBatch)
	if err == nil {
		err = refusal
	}
	return res, err
}

// refusesWrites refuses every single write once it has asked the update what
// it would have done, and every batch outright.
type refusesWrites struct{ engine.Engine }

func (refusesWrites) Update(_ uint64, _ string, _ int64, fn engine.UpdateFunc) (engine.Result, error) {
	_, _, _ = fn(engine.Record{}, false, false)
	return engine.Result{}, errRefused
}

func (refusesWrites) UpdateMany([]uint64, []string, int64, engine.BatchFunc, bool) ([]engine.Result, error) {
	return nil, errRefused
}

// refusesBatches refuses every batch and takes single writes.
type refusesBatches struct{ orderedTable }

func (refusesBatches) UpdateMany([]uint64, []string, int64, engine.BatchFunc, bool) ([]engine.Result, error) {
	return nil, errRefused
}

// readingDeletes removes an expired entry when a read meets it.
type readingDeletes struct{ engine.Engine }

func (r readingDeletes) Get(h uint64, key string, now int64) (engine.Record, bool) {
	if rec, ok := r.Engine.Get(h, key, now); ok {
		return rec, true
	}
	if _, held := r.Engine.Get(h, key, math.MinInt64); held {
		_, _ = r.Update(h, key, now, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionDelete, nil
		})
	}
	return engine.Record{}, false
}

// unsignedDeadlines decides what a read can see by comparing the instant and
// the deadline as unsigned numbers.
type unsignedDeadlines struct{ engine.Engine }

func unsignedExpired(r engine.Record, now int64) bool {
	return r.Exp != 0 && uint64(now) >= uint64(r.Exp)
}

func (u unsignedDeadlines) Get(h uint64, key string, now int64) (engine.Record, bool) {
	r, ok := u.Engine.Get(h, key, math.MinInt64)
	if !ok || unsignedExpired(r, now) {
		return engine.Record{}, false
	}
	return r, true
}

func (u unsignedDeadlines) Range(now int64, fn func(string, engine.Record) bool) {
	u.Engine.Range(math.MinInt64, func(key string, r engine.Record) bool {
		if unsignedExpired(r, now) {
			return true
		}
		return fn(key, r)
	})
}

// sweepDoesNothing reclaims nothing and reports nothing pending.
type sweepDoesNothing struct{ engine.Engine }

func (sweepDoesNothing) SweepShard(int, int64, int, func(string, engine.Record)) (int, int64) {
	return 0, 0
}

// sweepIgnoresBudget sweeps as though every budget were a large one.
type sweepIgnoresBudget struct{ engine.Engine }

func (s sweepIgnoresBudget) SweepShard(shard int, now int64, _ int, onExpire func(string, engine.Record)) (int, int64) {
	return s.Engine.SweepShard(shard, now, 1<<20, onExpire)
}

// sweepNamesTheEnd reports the largest instant there is as every shard's next
// deadline.
type sweepNamesTheEnd struct{ engine.Engine }

func (s sweepNamesTheEnd) SweepShard(shard int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	n, _ := s.Engine.SweepShard(shard, now, budget, onExpire)
	return n, math.MaxInt64
}

// sweepOvercounts reports one removal more than every sweep made.
type sweepOvercounts struct{ engine.Engine }

func (s sweepOvercounts) SweepShard(shard int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	n, next := s.Engine.SweepShard(shard, now, budget, onExpire)
	return n + 1, next
}

// sweepIsSilent does not tell a sweep's caller what it removed.
type sweepIsSilent struct{ engine.Engine }

func (s sweepIsSilent) SweepShard(shard int, now int64, budget int, _ func(string, engine.Record)) (int, int64) {
	return s.Engine.SweepShard(shard, now, budget, nil)
}

// sweepKeepsBytes goes on counting the bytes of what a sweep removed.
type sweepKeepsBytes struct {
	engine.Engine
	keys, values atomic.Int64
}

func (s *sweepKeepsBytes) SweepShard(shard int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	return s.Engine.SweepShard(shard, now, budget, func(key string, r engine.Record) {
		s.keys.Add(int64(len(key)))
		s.values.Add(int64(len(r.Val)))
		if onExpire != nil {
			onExpire(key, r)
		}
	})
}

func (s *sweepKeepsBytes) Bytes() (int64, int64) {
	k, v := s.Engine.Bytes()
	return k + s.keys.Load(), v + s.values.Load()
}

// expireKeysDoesNothing removes nothing it is told to expire.
type expireKeysDoesNothing struct{ engine.Engine }

func (expireKeysDoesNothing) ExpireKeys(int, int64, []string, func(string, engine.Record)) int {
	return 0
}

// expireKeysIgnoresDeadlines removes every key it is told to expire that it
// holds, without looking at the deadline.
type expireKeysIgnoresDeadlines struct{ engine.Engine }

func (x expireKeysIgnoresDeadlines) ExpireKeys(_ int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	removed := 0
	for _, key := range keys {
		res, err := x.Update(x.Hash(key), key, now, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionDelete, nil
		})
		if err != nil || !res.PrevPresent {
			continue
		}
		removed++
		if onExpire != nil {
			onExpire(key, res.Prev)
		}
	}
	return removed
}

// expireKeysAnnouncesEmpty tells the caller of ExpireKeys an empty record for
// every entry it removed.
type expireKeysAnnouncesEmpty struct{ engine.Engine }

func (x expireKeysAnnouncesEmpty) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	return x.Engine.ExpireKeys(shard, now, keys, func(key string, _ engine.Record) {
		if onExpire != nil {
			onExpire(key, engine.Record{})
		}
	})
}

// expireKeysKeepsCount goes on counting the entries ExpireKeys removed, and
// their bytes.
type expireKeysKeepsCount struct {
	engine.Engine
	entries, keys, values atomic.Int64
}

func (x *expireKeysKeepsCount) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	return x.Engine.ExpireKeys(shard, now, keys, func(key string, r engine.Record) {
		x.entries.Add(1)
		x.keys.Add(int64(len(key)))
		x.values.Add(int64(len(r.Val)))
		if onExpire != nil {
			onExpire(key, r)
		}
	})
}

func (x *expireKeysKeepsCount) Len() int64 { return x.Engine.Len() + x.entries.Load() }

func (x *expireKeysKeepsCount) Bytes() (int64, int64) {
	k, v := x.Engine.Bytes()
	return k + x.keys.Load(), v + x.values.Load()
}

// rangeIgnoresDeadlines walks every entry it holds, expired or not.
type rangeIgnoresDeadlines struct{ engine.Engine }

func (r rangeIgnoresDeadlines) Range(_ int64, fn func(string, engine.Record) bool) {
	r.Engine.Range(math.MinInt64, fn)
}

// rangeIgnoresStop walks every entry whatever the walker answers.
type rangeIgnoresStop struct{ engine.Engine }

func (r rangeIgnoresStop) Range(now int64, fn func(string, engine.Record) bool) {
	r.Engine.Range(now, func(key string, rec engine.Record) bool {
		fn(key, rec)
		return true
	})
}

// rangeSeesNothing walks nothing.
type rangeSeesNothing struct{ orderedTable }

func (rangeSeesNothing) Range(int64, func(string, engine.Record) bool) {}

// rangeCarriesNoValue hands a walk every entry with its value left out.
type rangeCarriesNoValue struct{ engine.Engine }

func (r rangeCarriesNoValue) Range(now int64, fn func(string, engine.Record) bool) {
	r.Engine.Range(now, func(key string, rec engine.Record) bool {
		rec.Val = ""
		return fn(key, rec)
	})
}

// bytesSummed reports every byte it holds as a byte of a key.
type bytesSummed struct{ engine.Engine }

func (b bytesSummed) Bytes() (int64, int64) { return enginetest.TotalBytes(b.Engine), 0 }

// bytesCountNothing reports no bytes at all.
type bytesCountNothing struct{ engine.Engine }

func (bytesCountNothing) Bytes() (int64, int64) { return 0, 0 }

// bytesCountAHeader reports sixteen bytes of keys more than it holds.
type bytesCountAHeader struct{ engine.Engine }

func (b bytesCountAHeader) Bytes() (int64, int64) {
	k, v := b.Engine.Bytes()
	return k + 16, v
}

// deletionKeepsBytes goes on counting the bytes of every entry a write
// deleted: the key's, and the value's when the entry could be seen.
type deletionKeepsBytes struct {
	engine.Engine
	keys, values atomic.Int64
}

func (d *deletionKeepsBytes) keep(key string, res engine.Result) {
	if res.Action == engine.ActionDelete && res.PrevPresent {
		d.keys.Add(int64(len(key)))
		d.values.Add(int64(len(res.Prev.Val)))
	}
}

func (d *deletionKeepsBytes) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	res, err := d.Engine.Update(h, key, now, fn)
	if err == nil {
		d.keep(key, res)
	}
	return res, err
}

func (d *deletionKeepsBytes) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	res, err := d.Engine.UpdateMany(hs, keys, now, fn, atomicBatch)
	for i := range res {
		d.keep(keys[i], res[i])
	}
	return res, err
}

func (d *deletionKeepsBytes) Bytes() (int64, int64) {
	k, v := d.Engine.Bytes()
	return k + d.keys.Load(), v + d.values.Load()
}

// visibleAccounting keeps its own count of entries and bytes, and moves it by
// what each write could see rather than by what the slot held. It is the
// defect [engine.Result.PrevPresent] exists for.
type visibleAccounting struct {
	engine.Engine
	mu                    sync.Mutex
	entries, keys, values int64
}

func newVisibleAccounting(e engine.Engine) *visibleAccounting { return &visibleAccounting{Engine: e} }

func (v *visibleAccounting) account(key string, res engine.Result) {
	v.mu.Lock()
	defer v.mu.Unlock()
	switch {
	case res.Action == engine.ActionSet && res.PrevFound:
		v.values += int64(len(res.Next.Val) - len(res.Prev.Val))
	case res.Action == engine.ActionSet:
		v.entries++
		v.keys += int64(len(key))
		v.values += int64(len(res.Next.Val))
	case res.Action == engine.ActionDelete && res.PrevFound:
		v.entries--
		v.keys -= int64(len(key))
		v.values -= int64(len(res.Prev.Val))
	}
}

func (v *visibleAccounting) reclaimed(onExpire func(string, engine.Record)) func(string, engine.Record) {
	return func(key string, r engine.Record) {
		v.mu.Lock()
		v.entries--
		v.keys -= int64(len(key))
		v.values -= int64(len(r.Val))
		v.mu.Unlock()
		if onExpire != nil {
			onExpire(key, r)
		}
	}
}

func (v *visibleAccounting) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	res, err := v.Engine.Update(h, key, now, fn)
	if err == nil {
		v.account(key, res)
	}
	return res, err
}

func (v *visibleAccounting) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	res, err := v.Engine.UpdateMany(hs, keys, now, fn, atomicBatch)
	for i := range res {
		v.account(keys[i], res[i])
	}
	return res, err
}

func (v *visibleAccounting) SweepShard(shard int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	return v.Engine.SweepShard(shard, now, budget, v.reclaimed(onExpire))
}

func (v *visibleAccounting) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	return v.Engine.ExpireKeys(shard, now, keys, v.reclaimed(onExpire))
}

func (v *visibleAccounting) Clear() {
	v.Engine.Clear()
	v.mu.Lock()
	v.entries, v.keys, v.values = 0, 0, 0
	v.mu.Unlock()
}

func (v *visibleAccounting) Len() int64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.entries
}

func (v *visibleAccounting) Bytes() (int64, int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.keys, v.values
}

// lenTwice reports twice the entries it holds.
type lenTwice struct{ engine.Engine }

func (l lenTwice) Len() int64 { return 2 * l.Engine.Len() }

// bytesLastVisible reports as its size the bytes that were visible at the
// last instant a Get, Update or Range named.
type bytesLastVisible struct {
	engine.Engine
	now atomic.Int64
}

func (b *bytesLastVisible) Get(h uint64, key string, now int64) (engine.Record, bool) {
	b.now.Store(now)
	return b.Engine.Get(h, key, now)
}

func (b *bytesLastVisible) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	b.now.Store(now)
	return b.Engine.Update(h, key, now, fn)
}

func (b *bytesLastVisible) Range(now int64, fn func(string, engine.Record) bool) {
	b.now.Store(now)
	b.Engine.Range(now, fn)
}

func (b *bytesLastVisible) Bytes() (keys, values int64) {
	b.Engine.Range(b.now.Load(), func(key string, r engine.Record) bool {
		keys += int64(len(key))
		values += int64(len(r.Val))
		return true
	})
	return keys, values
}

// clearDoesNothing clears nothing.
type clearDoesNothing struct{ engine.Engine }

func (clearDoesNothing) Clear() {}

// clearLeavesTheWalk hides what Clear removed from reads and from the counts,
// and not from walks.
type clearLeavesTheWalk struct {
	engine.Engine
	hidden                map[string]bool
	entries, keys, values int64
}

func (c *clearLeavesTheWalk) Clear() {
	c.hidden = map[string]bool{}
	c.entries, c.keys, c.values = 0, 0, 0
	c.Range(math.MinInt64, func(key string, r engine.Record) bool {
		c.hidden[key] = true
		c.entries++
		c.keys += int64(len(key))
		c.values += int64(len(r.Val))
		return true
	})
}

func (c *clearLeavesTheWalk) Get(h uint64, key string, now int64) (engine.Record, bool) {
	if c.hidden[key] {
		return engine.Record{}, false
	}
	return c.Engine.Get(h, key, now)
}

func (c *clearLeavesTheWalk) Len() int64 { return c.Engine.Len() - c.entries }

func (c *clearLeavesTheWalk) Bytes() (int64, int64) {
	k, v := c.Engine.Bytes()
	return k - c.keys, v - c.values
}

// batchPlannedAtStart tells every position of a batch that names a key again
// what the first position naming it was told, and reports that back.
type batchPlannedAtStart struct{ engine.Engine }

func (b batchPlannedAtStart) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	type state struct {
		cur            engine.Record
		found, present bool
	}
	first := map[string]state{}
	res, err := b.Engine.UpdateMany(hs, keys, now, func(i int, cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
		s, seen := first[keys[i]]
		if !seen {
			s = state{cur, found, present}
			first[keys[i]] = s
		}
		return fn(i, s.cur, s.found, s.present)
	}, atomicBatch)
	for i := range res {
		s := first[keys[i]]
		res[i].PrevFound, res[i].PrevPresent = s.found, s.present
	}
	return res, err
}

// batchExtraResult returns one result more than the keys it was given.
type batchExtraResult struct{ engine.Engine }

func (b batchExtraResult) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	res, err := b.Engine.UpdateMany(hs, keys, now, fn, atomicBatch)
	if err != nil {
		return res, err
	}
	return append(res, engine.Result{}), nil
}

// snapshotIsLive hands out a view of the live table as a snapshot.
type snapshotIsLive struct{ orderedTable }

func (s snapshotIsLive) Snapshot() engine.Snapshot { return liveView{s.orderedTable} }

type liveView struct{ engine.Engine }

func (liveView) Release() {}

// snapshotIsSmeared answers each read of a snapshot from a later moment than
// the read before it.
type snapshotIsSmeared struct{ orderedTable }

func (s snapshotIsSmeared) Snapshot() engine.Snapshot {
	return smearedView{liveView{s.orderedTable}}
}

type smearedView struct{ liveView }

func (v smearedView) Get(h uint64, key string, now int64) (engine.Record, bool) {
	r, ok := v.liveView.Get(h, key, now)
	// Long enough for a writer to finish a round between two reads, so that
	// the case does not depend on a race landing.
	time.Sleep(10 * time.Microsecond)
	return r, ok
}

// snapshotWalk walks a snapshot backwards when reversed, and walks nothing in
// it otherwise.
type snapshotWalk struct {
	orderedTable
	reversed bool
}

func (s snapshotWalk) Snapshot() engine.Snapshot {
	return brokenWalk{Snapshot: s.orderedTable.Snapshot(), reversed: s.reversed}
}

type brokenWalk struct {
	engine.Snapshot
	reversed bool
}

func (b brokenWalk) Range(now int64, fn func(string, engine.Record) bool) {
	if !b.reversed {
		return
	}
	type entry struct {
		key string
		r   engine.Record
	}
	var all []entry
	b.Snapshot.Range(now, func(key string, r engine.Record) bool {
		all = append(all, entry{key, r})
		return true
	})
	for _, e := range slices.Backward(all) {
		if !fn(e.key, e.r) {
			return
		}
	}
}

// claimsOrder claims ordered walks for a table that keeps no order.
type claimsOrder struct{ engine.Engine }

func (c claimsOrder) Traits() engine.Traits {
	tr := c.Engine.Traits()
	tr.Ordered = true
	return tr
}

// inFlightDefect is what an [inFlight] table gets wrong while a write is
// inside it.
type inFlightDefect int

const (
	// inFlightDisorder walks the second key it has before the first.
	inFlightDisorder inFlightDefect = iota
	// inFlightGivesUp ends a walk after its first key.
	inFlightGivesUp
	// inFlightCollides refuses a write that begins while another is inside.
	inFlightCollides
	// inFlightTears hands a read that meets a write a value whose last byte
	// has been overwritten with NUL.
	inFlightTears
)

// inFlight is a table that gets one thing wrong while a write is inside it.
//
// A check sees that only if its read, walk or write runs while another
// goroutine's write is inside, and whether that happens is the scheduler's
// choice: where the Ps outnumber the processors, a writer's thread can make
// every one of its writes in a single time slice while the readers' threads
// wait, and a write that only yields its P is handed it straight back. So
// until the table has got its one thing wrong in front of a caller, each
// write sleeps for [inFlightPause] after it is made and before it leaves.
// That parks the writer, and its thread too when its P has nothing else to
// run, so the goroutines that are to meet the write run, on the writer's P or
// on the processor its thread gave up. After that the writes do not wait: the
// check has what it needs. Nothing here makes a check meet a write when there
// is a single P and the goroutine that is to meet it never yields, as a walk
// does not, which is why the cases built on this table are marked
// [teethCase.inFlight].
type inFlight struct {
	engine.Engine
	defect  inFlightDefect
	writing atomic.Int64
	// shown is set once the table has got its one thing wrong in front of a
	// caller.
	shown atomic.Bool
	mu    sync.Mutex
}

// inFlightPause is how long a write of an [inFlight] table sleeps before it
// leaves, until the table has shown its defect.
const inFlightPause = time.Microsecond

func newInFlight(e engine.Engine, d inFlightDefect) *inFlight { return &inFlight{Engine: e, defect: d} }

func (f *inFlight) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	if f.defect == inFlightCollides {
		if !f.mu.TryLock() {
			f.shown.Store(true)
			return engine.Result{}, errRefused
		}
		defer f.mu.Unlock()
	}
	f.writing.Add(1)
	defer f.writing.Add(-1)
	res, err := f.Engine.Update(h, key, now, fn)
	if !f.shown.Load() {
		time.Sleep(inFlightPause)
	}
	return res, err
}

// Get tears a read that began or ended while a write was inside. A read that
// began during a write has met it as surely as one that ended during it, and
// it is the only meeting a check can arrange for every table: it can hold a
// write inside until a read has begun, but it cannot hold it until a read has
// finished, because a table whose reads take the lock the write is holding
// would never let the read finish.
func (f *inFlight) Get(h uint64, key string, now int64) (engine.Record, bool) {
	began := f.writing.Load() > 0
	r, ok := f.Engine.Get(h, key, now)
	if ok && f.defect == inFlightTears && (began || f.writing.Load() > 0) && r.Val != "" {
		r.Val = r.Val[:len(r.Val)-1] + "\x00"
		f.shown.Store(true)
	}
	return r, ok
}

func (f *inFlight) Range(now int64, fn func(string, engine.Record) bool) {
	if f.writing.Load() == 0 {
		f.Engine.Range(now, fn)
		return
	}
	switch f.defect {
	case inFlightDisorder:
		var held []string
		var records []engine.Record
		f.Engine.Range(now, func(key string, r engine.Record) bool {
			held, records = append(held, key), append(records, r)
			return true
		})
		if len(held) >= 2 {
			held[0], held[1] = held[1], held[0]
			records[0], records[1] = records[1], records[0]
			f.shown.Store(true)
		}
		for i := range held {
			if !fn(held[i], records[i]) {
				return
			}
		}
	case inFlightGivesUp:
		handed := false
		f.Engine.Range(now, func(key string, r engine.Record) bool {
			if handed {
				f.shown.Store(true)
				return false
			}
			handed = true
			return fn(key, r)
		})
	default:
		f.Engine.Range(now, fn)
	}
}

// fenceReturns returns from Fence without entering anything.
type fenceReturns struct{ engine.Engine }

func (fenceReturns) Fence() {}
