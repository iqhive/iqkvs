package kvtest_test

import (
	"context"
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/stringutil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"iter"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A suite that passes every store proves nothing, and a check that cannot
// fail is only visible by breaking the store it checks. So each case here is
// the reference model with one behaviour broken the way a real driver could
// break it, and the suite is run against it and required to fail, with the
// message the check that exists for that defect gives.
//
// The suite runs in a child process, because a conformance failure is a test
// failure and there is no way to expect one in-process. The child is this
// binary, told by the environment which broken store to build; under a
// coverage run it inherits the coverage directory, so what it executes counts.
func TestTheSuiteFailsABrokenStore(t *testing.T) {
	if os.Getenv(teethEnv) != "" {
		t.Skip("running as the child")
	}
	args := teethChildArgs(os.Args[1:])

	for _, c := range teethCases() {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cmd := exec.CommandContext(testutil.CleanupContext(t), os.Args[0], args...)
			cmd.Env = append(os.Environ(), teethEnv+"="+c.name)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("the suite passed a store that %s", c.defect)
			}
			if !strings.Contains(string(out), c.want) {
				t.Errorf("the suite failed a store that %s, but not with %q:\n%s", c.defect, c.want, tail(string(out), 30))
			}
		})
	}
}

// notInherited names the test flags a child is not given, whatever the parent
// was run with.
//
// Each child runs while the parent is still running, and as many of them run
// at once as -parallel allows. Three of the parent's files are open for the
// whole of its run: the test log the go command reads to decide whether the
// package's result can be cached, the CPU profile and the execution trace. A
// child handed one of them would create it again, truncating what the parent
// had written, and write its own over it. The coverage, memory, block and
// mutex profiles are written by the parent as it exits, after its children
// have, so a child handed one would only write a file the parent then
// replaces; they are here so that no child does that work for nothing.
//
// The rest are about what the child runs. Its selection is set below, so the
// parent's -run and -skip are not its selection. It runs one test, so there is
// nothing to shuffle. And it has to run every check rather than stop at the
// first failure: the case says which check must fail, and under -failfast a
// check that runs earlier and fails for the same broken behaviour ends the
// child before the named one reports.
//
// Coverage counters reach the parent through the coverage directory, which
// the child does inherit.
var notInherited = []string{
	"coverprofile", "testlogfile", "cpuprofile", "trace",
	"memprofile", "blockprofile", "mutexprofile",
	"run", "skip", "shuffle", "failfast",
}

// teethChildArgs returns the arguments a child is started with: the parent's,
// less the flags in [notInherited], and with the child's own selection.
//
// A flag is matched by its name, with one dash or two as the flag package
// accepts, and a flag whose value was given as the next argument takes that
// argument with it. Only failfast among those dropped is a boolean, and a
// boolean never takes the next argument.
func teethChildArgs(parent []string) []string {
	var args []string
	for i := 0; i < len(parent); i++ {
		name, inline := testFlag(parent[i])
		if !slices.Contains(notInherited, name) {
			args = append(args, parent[i])
			continue
		}
		if !inline && name != "failfast" {
			i++
		}
	}
	return append(args, "-test.run=^TestTeethChild$")
}

// testFlag returns the name of the test flag a is, without its "test." prefix,
// and whether a carries the flag's value after an equals sign. The name is
// empty when a is not a test flag.
func testFlag(a string) (name string, inline bool) {
	if !strings.HasPrefix(a, "-") {
		return "", false
	}
	name, _, inline = strings.Cut(strings.TrimPrefix(a[1:], "-"), "=")
	name, ok := strings.CutPrefix(name, "test.")
	if !ok {
		return "", false
	}
	return name, inline
}

// TestTeethChildArgs holds the child to what [notInherited] says. A child that
// inherited -failfast failed the IncrementOffByOne case with the wrong message
// on every run, and one that inherited the test log truncated the parent's, so
// the go command never cached this package's result.
func TestTeethChildArgs(t *testing.T) {
	parent := []string{
		"-test.paniconexit0",
		"-test.timeout=10m0s",
		"-test.gocoverdir=/tmp/cover",
		"-test.v=true",
		"-test.count=1",
		"-test.failfast=true",
		"-test.testlogfile=/tmp/testlog.txt",
		"-test.cpuprofile=/tmp/cpu.out",
		"-test.trace=/tmp/trace.out",
		"-test.memprofile=/tmp/mem.out",
		"-test.memprofilerate=1",
		"-test.blockprofile=/tmp/block.out",
		"-test.mutexprofile=/tmp/mutex.out",
		"-test.coverprofile=/tmp/cover.out",
		"-test.run=^TestTheSuiteFailsABrokenStore$",
		"-test.skip=Nothing",
		"-test.shuffle=on",
		// The spellings a person running the binary by hand may use.
		"--test.failfast",
		"-test.cpuprofile", "/tmp/cpu2.out",
		"--test.trace", "/tmp/trace2.out",
		"-test.short",
	}
	want := []string{
		"-test.paniconexit0",
		"-test.timeout=10m0s",
		"-test.gocoverdir=/tmp/cover",
		"-test.v=true",
		"-test.count=1",
		"-test.memprofilerate=1",
		"-test.short",
		"-test.run=^TestTeethChild$",
	}
	if got := teethChildArgs(parent); !slices.Equal(got, want) {
		t.Errorf("a child of a parent run with\n\t%v\nwas given\n\t%v\nwant\n\t%v", parent, got, want)
	}
}

// TestTeethChild is the child: the suite over one broken store.
func TestTeethChild(t *testing.T) {
	name := os.Getenv(teethEnv)
	if name == "" {
		t.Skip("run by TestTheSuiteFailsABrokenStore")
	}
	i := slices.IndexFunc(teethCases(), func(c teethCase) bool { return c.name == name })
	if i < 0 {
		t.Fatalf("no broken store is called %q", name)
	}
	c := teethCases()[i]
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return c.build(kvtest.NewModel(clock))
	}, kvtest.WithClock(clock))
}

const teethEnv = "IQKVS_KVTEST_TEETH"

type teethCase struct {
	name   string
	defect string
	want   string
	build  func(*kvtest.Model) iqkvs.Store
}

func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// broken is the model with whatever a case overrides.
type broken struct{ *kvtest.Model }

func teethCases() []teethCase {
	return []teethCase{
		{
			name: "ExpiryIgnored", defect: "keeps an expiring write forever",
			want:  "the value survived its expiry",
			build: func(m *kvtest.Model) iqkvs.Store { return ttlIgnored{broken{m}} },
		},
		{
			name: "ZeroExpiryAccepted", defect: "accepts an expiry of zero",
			want:  "SetTTL with a zero duration returned",
			build: func(m *kvtest.Model) iqkvs.Store { return zeroTTL{broken{m}} },
		},
		{
			name: "TouchDoesNothing", defect: "reports a touch it did not make",
			want:  "the key expired despite being touched",
			build: func(m *kvtest.Model) iqkvs.Store { return touchNoop{broken{m}} },
		},
		{
			name: "PersistDoesNothing", defect: "reports a persist it did not make",
			want:  "a persisted key expired anyway",
			build: func(m *kvtest.Model) iqkvs.Store { return persistNoop{broken{m}} },
		},
		{
			name: "MissIsAnError", defect: "reports a miss as an error",
			want:  "reading an absent key returned an error",
			build: func(m *kvtest.Model) iqkvs.Store { return missError{broken{m}} },
		},
		{
			name: "ExistsAlwaysFalse", defect: "says nothing exists",
			want:  "a present key: exists=false",
			build: func(m *kvtest.Model) iqkvs.Store { return existsFalse{broken{m}} },
		},
		{
			name: "CreateOverwrites", defect: "creates over a key that is there",
			want:  "creating an existing key succeeded",
			build: func(m *kvtest.Model) iqkvs.Store { return createOverwrites{broken{m}} },
		},
		{
			name: "IncrementOffByOne", defect: "adds one too many",
			want:  "after three increments of one",
			build: func(m *kvtest.Model) iqkvs.Store { return incrementOff{broken{m}} },
		},
		{
			name: "GetManyDropsTheLast", defect: "leaves the last key out of a batch read",
			want:  "got 3 results for 4 keys",
			build: func(m *kvtest.Model) iqkvs.Store { return getManyDrops{broken{m}} },
		},
		{
			name: "DeleteDoesNothing", defect: "reports a delete it did not make",
			want:  "the key survived deletion",
			build: func(m *kvtest.Model) iqkvs.Store { return deleteNoop{broken{m}} },
		},
		{
			name: "SwapForgetsThePrevious", defect: "returns no previous value from a swap",
			want:  "previous value:",
			build: func(m *kvtest.Model) iqkvs.Store { return swapForgets{broken{m}} },
		},
		{
			name: "UnorderedAnswersARange", defect: "publishes no order and answers a range anyway",
			want:  "a store without ordered scans answered a range",
			build: func(m *kvtest.Model) iqkvs.Store { return unordered{broken{m}} },
		},
		{
			name: "UnorderedScanAnswersARange", defect: "publishes no order and refuses a range through Keys alone",
			want:  "a store without ordered scans answered a range through Scan",
			build: func(m *kvtest.Model) iqkvs.Store { return unorderedKeysAlone{unordered{broken{m}}} },
		},
		{
			name: "UnorderedScanAnswersAReverseWalk", defect: "publishes no order and refuses a reverse walk through Keys alone",
			want:  "a store without ordered scans answered a reverse scan through Scan",
			build: func(m *kvtest.Model) iqkvs.Store { return unorderedKeysAlone{unordered{broken{m}}} },
		},
		{
			name: "IteratorRefusesARangeLate", defect: "publishes no order and refuses a range from its iterator's Err alone",
			want:  "NewIterator created an iterator for a range",
			build: func(m *kvtest.Model) iqkvs.Store { return unorderedLateIterator{unordered{broken{m}}} },
		},
		{
			name: "IteratorRefusesAReverseWalkLate", defect: "publishes no order and refuses a reverse walk from its iterator's Err alone",
			want:  "NewIterator created an iterator for a reverse walk",
			build: func(m *kvtest.Model) iqkvs.Store { return unorderedLateIterator{unordered{broken{m}}} },
		},
		{
			name: "RefusesAWalkBeforeItIsClosed", defect: "refuses a range it does not offer as unsupported after Close",
			want:  "a closed store asked for a range, which its descriptor does not offer, answered through Keys",
			build: func(m *kvtest.Model) iqkvs.Store { return unorderedRefusesFirst{unordered{broken{m}}} },
		},
		{
			name: "ConsistentWalkAnswered", defect: "publishes no consistent scan and answers a consistent walk",
			want:  "does not offer a consistent walk answered one through Keys",
			build: func(m *kvtest.Model) iqkvs.Store { return noConsistentScan{broken{m}} },
		},
		{
			name: "CursorIgnored", defect: "publishes no resumable enumeration and begins again from a cursor",
			want:  "does not offer a resumed walk answered one through Scan",
			build: func(m *kvtest.Model) iqkvs.Store { return cursorIgnored{broken{m}} },
		},
		{
			name: "IteratorTakesACursor", defect: "publishes no resumable enumeration and begins again from a cursor through NewIterator alone",
			want:  "NewIterator created an iterator for a resumed walk",
			build: func(m *kvtest.Model) iqkvs.Store { return iteratorIgnoresCursor{broken{m}} },
		},
		{
			name: "IteratorRefusesACursorWrongly", defect: "publishes no resumable enumeration and refuses a cursor through NewIterator as an invalid argument",
			want:  "NewIterator refused a resumed walk, which the descriptor does not offer, with " + errWrongRefusal.Error(),
			build: func(m *kvtest.Model) iqkvs.Store { return iteratorRefusesWrongly{broken{m}} },
		},
		{
			name: "SequenceRefusesACursorWrongly", defect: "publishes no resumable enumeration and refuses a cursor through Keys and Scan as an invalid argument",
			want:  "does not offer a resumed walk answered one through Keys with 0 keys and " + errWrongRefusal.Error(),
			build: func(m *kvtest.Model) iqkvs.Store { return sequenceRefusesWrongly{broken{m}} },
		},
		{
			name: "RangeIgnored", defect: "ignores a range's bounds",
			want:  "the range through Keys yielded",
			build: func(m *kvtest.Model) iqkvs.Store { return rangeIgnored{broken{m}} },
		},
		{
			name: "LimitCountedBeforeRange", defect: "counts a range's limit from the start of the keyspace",
			want:  "the first 2 keys of the range through Keys",
			build: func(m *kvtest.Model) iqkvs.Store { return limitBeforeRange{broken{m}} },
		},
		{
			name: "ScanLimitCountedBeforeRange", defect: "counts a range's limit from the start of the keyspace in Scan alone",
			want:  "the first 2 keys of the range through Scan",
			build: func(m *kvtest.Model) iqkvs.Store { return scanLimitBeforeRange{broken{m}} },
		},
		{
			name: "IteratorLimitCountedBeforeRange", defect: "counts a range's limit from the start of the keyspace in NewIterator alone",
			want:  "the first 2 keys of the range through NewIterator",
			build: func(m *kvtest.Model) iqkvs.Store { return iteratorLimitBeforeRange{broken{m}} },
		},
		{
			name: "PrefixIgnored", defect: "ignores a scan's prefix",
			want:  "which is outside the prefix",
			build: func(m *kvtest.Model) iqkvs.Store { return prefixIgnored{broken{m}} },
		},
		{
			name: "LimitIgnored", defect: "ignores a scan's limit",
			want:  "a scan limited to 2 yielded",
			build: func(m *kvtest.Model) iqkvs.Store { return limitIgnored{broken{m}} },
		},
		{
			name: "SwapIgnoresTheVersion", defect: "swaps whatever version it is given",
			want:  "a stale version was accepted",
			build: func(m *kvtest.Model) iqkvs.Store { return casIgnores{broken{m}} },
		},
		{
			name: "ReplaceCreates", defect: "replaces a key that is not there",
			want:  "replacing an absent key succeeded",
			build: func(m *kvtest.Model) iqkvs.Store { return replaceCreates{broken{m}} },
		},
		{
			name: "ExpiryNeverReported", defect: "reports every key as persistent",
			want:  "an expiring key reported persistent",
			build: func(m *kvtest.Model) iqkvs.Store { return expirationLies{broken{m}} },
		},
		{
			name: "WatchDropsDeletes", defect: "never announces a deletion",
			want:  "no deletion event arrived",
			build: func(m *kvtest.Model) iqkvs.Store { return watchDropsDeletes{broken{m}} },
		},
		{
			name: "AbsentKeyReturnsAValue", defect: "returns an empty value beside a miss",
			want:  "an absent key returned a value",
			build: func(m *kvtest.Model) iqkvs.Store { return absentValue{broken{m}} },
		},
		{
			name: "VersionNeverChanges", defect: "gives a key one version for ever",
			want:  "the version did not change when the value did",
			build: func(m *kvtest.Model) iqkvs.Store { return versionFixed{broken{m}} },
		},
		{
			name: "ExpiresEarly", defect: "expires a key at a quarter of its expiry",
			want:  "the value disappeared halfway through its expiry",
			build: func(m *kvtest.Model) iqkvs.Store { return expiresEarly{broken{m}} },
		},
		{
			name: "WatchLosesTheValue", defect: "announces a write without the value it wrote",
			want:  "the event carried",
			build: func(m *kvtest.Model) iqkvs.Store { return watchNoValue{broken{m}} },
		},
		{
			name: "ClearDoesNothing", defect: "reports a clear it did not make",
			want:  "survived Clear",
			build: func(m *kvtest.Model) iqkvs.Store { return clearNoop{broken{m}} },
		},
	}
}

type ttlIgnored struct{ broken }

func (s ttlIgnored) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := iqkvs.ValidateTTL(ttl); err != nil {
		return err
	}
	return s.Set(ctx, key, value)
}

type zeroTTL struct{ broken }

func (s zeroTTL) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return s.Set(ctx, key, value)
	}
	return s.Model.SetTTL(ctx, key, value, ttl)
}

type touchNoop struct{ broken }

func (s touchNoop) Touch(ctx context.Context, key string, _ time.Duration) (bool, error) {
	return s.Exists(ctx, key)
}

type persistNoop struct{ broken }

func (s persistNoop) Persist(ctx context.Context, key string) (bool, error) {
	return s.Exists(ctx, key)
}

type missError struct{ broken }

func (s missError) Get(ctx context.Context, key string) ([]byte, bool, error) {
	v, found, err := s.Model.Get(ctx, key)
	if err == nil && !found {
		return nil, false, iqkvs.ErrNotFound
	}
	return v, found, err
}

type existsFalse struct{ broken }

func (existsFalse) Exists(context.Context, string) (bool, error) { return false, nil }

type createOverwrites struct{ broken }

func (s createOverwrites) Create(ctx context.Context, key string, value []byte, _ iqkvs.WriteOptions) (bool, error) {
	return true, s.Set(ctx, key, value)
}

type incrementOff struct{ broken }

func (s incrementOff) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	return s.Model.Increment(ctx, key, delta+1, ttl)
}

type getManyDrops struct{ broken }

func (s getManyDrops) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if len(keys) > 1 {
		keys = keys[:len(keys)-1]
	}
	return s.Model.GetMany(ctx, keys, dst)
}

type deleteNoop struct{ broken }

func (deleteNoop) Delete(context.Context, string) error { return nil }

type swapForgets struct{ broken }

func (s swapForgets) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	_, _, err := s.Model.Swap(ctx, key, value, o)
	return nil, false, err
}

type clearNoop struct{ broken }

func (clearNoop) Clear(context.Context) error { return nil }

type unordered struct{ broken }

func (s unordered) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Capabilities &^= iqkvs.CapOrderedScan
	d.Scan.Ordered = false
	d.Ordering = iqkvs.Unordered
	return d
}

// unorderedKeysAlone publishes no order and refuses a range and a reverse walk
// through Keys, and answers both through Scan and NewIterator.
type unorderedKeysAlone struct{ unordered }

func (s unorderedKeysAlone) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	if o.Start != "" || o.End != "" || o.Direction == iqkvs.Reverse {
		return iqkvs.KeyScanError(iqkvs.ErrUnsupported)
	}
	return s.Model.Keys(ctx, o)
}

// unorderedLateIterator publishes no order and refuses a range and a reverse
// walk through Keys and Scan, and builds its iterator on its Scan, so that
// NewIterator refuses them only from the iterator's Err.
type unorderedLateIterator struct{ unordered }

// asksForAnOrder reports whether o is a range or a reverse walk.
func asksForAnOrder(o iqkvs.ScanOptions) bool {
	return o.Start != "" || o.End != "" || o.Direction == iqkvs.Reverse
}

func (s unorderedLateIterator) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	if asksForAnOrder(o) {
		return iqkvs.KeyScanError(iqkvs.ErrUnsupported)
	}
	return s.Model.Keys(ctx, o)
}

func (s unorderedLateIterator) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	if asksForAnOrder(o) {
		return iqkvs.ScanError(iqkvs.ErrUnsupported)
	}
	return s.Model.Scan(ctx, o)
}

func (s unorderedLateIterator) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return iqkvs.IterSeq(s.Scan(ctx, o)), nil
}

// unorderedRefusesFirst publishes no order and refuses a range and a reverse
// walk through Keys, Scan and NewIterator, from NewIterator itself, before it
// asks whether it is closed, so that a closed store says unsupported.
type unorderedRefusesFirst struct{ unordered }

func (s unorderedRefusesFirst) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	if asksForAnOrder(o) {
		return iqkvs.KeyScanError(iqkvs.ErrUnsupported)
	}
	return s.Model.Keys(ctx, o)
}

func (s unorderedRefusesFirst) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	if asksForAnOrder(o) {
		return iqkvs.ScanError(iqkvs.ErrUnsupported)
	}
	return s.Model.Scan(ctx, o)
}

func (s unorderedRefusesFirst) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if asksForAnOrder(o) {
		return nil, iqkvs.ErrUnsupported
	}
	return s.Model.NewIterator(ctx, o)
}

// noConsistentScan publishes no consistent scan and answers a consistent walk
// anyway, as the model's walk always observes one point in time.
type noConsistentScan struct{ broken }

func (s noConsistentScan) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Capabilities &^= iqkvs.CapConsistentScan
	delete(d.Support, iqkvs.CapConsistentScan)
	d.Scan.Snapshot = false
	return d
}

// withoutCursor is o with its cursor dropped, which is a walk begun again from
// the start.
func withoutCursor(o iqkvs.ScanOptions) iqkvs.ScanOptions {
	o.Cursor = ""
	return o
}

// cursorIgnored begins every walk again from the start whatever cursor it is
// given, through each of its three ways into an enumeration, which is what the
// model did before it refused one.
type cursorIgnored struct{ broken }

func (s cursorIgnored) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return s.Model.Keys(ctx, withoutCursor(o))
}

func (s cursorIgnored) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return s.Model.Scan(ctx, withoutCursor(o))
}

func (s cursorIgnored) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	return s.Model.NewIterator(ctx, withoutCursor(o))
}

// iteratorIgnoresCursor refuses a cursor through Keys and Scan and begins
// again from the start through NewIterator.
type iteratorIgnoresCursor struct{ broken }

func (s iteratorIgnoresCursor) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	return s.Model.NewIterator(ctx, withoutCursor(o))
}

// errWrongRefusal is the error the stores below refuse a walk with in place of
// the model's refusal: an invalid argument, where the walk is well formed and
// the descriptor says the store does not offer it, which is what unsupported
// means.
var errWrongRefusal = &iqkvs.OpError{
	Operation: iqkvs.OpScan, Driver: "teeth", Kind: iqkvs.KindInvalid,
	Retry: iqkvs.RetryNever, Err: iqkvs.ErrInvalidArgument,
}

// refusedWrongly is err, with the model's refusal of a walk as unsupported
// replaced by [errWrongRefusal]. Whatever the model reports first, a closed
// store or an invalid option, is left as it is.
func refusedWrongly(err error) error {
	if errors.Is(err, iqkvs.ErrUnsupported) {
		return errWrongRefusal
	}
	return err
}

// iteratorRefusesWrongly refuses the walks the model refuses, which today are
// those with a cursor, through Keys and Scan as unsupported, as the model does,
// and through NewIterator, when the iterator is created, as an invalid
// argument.
type iteratorRefusesWrongly struct{ broken }

func (s iteratorRefusesWrongly) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	it, err := s.Model.NewIterator(ctx, o)
	return it, refusedWrongly(err)
}

// sequenceRefusesWrongly refuses the walks the model refuses, which today are
// those with a cursor, through Keys and Scan as an invalid argument, and
// through NewIterator as unsupported, as the model does.
type sequenceRefusesWrongly struct{ broken }

func (s sequenceRefusesWrongly) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		for key, err := range s.Model.Keys(ctx, o) {
			if !yield(key, refusedWrongly(err)) {
				return
			}
		}
	}
}

func (s sequenceRefusesWrongly) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		for entry, err := range s.Model.Scan(ctx, o) {
			if !yield(entry, refusedWrongly(err)) {
				return
			}
		}
	}
}

type rangeIgnored struct{ broken }

func (s rangeIgnored) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	o.Start, o.End = "", ""
	return s.Model.Keys(ctx, o)
}

// limitFirst walks the first Limit entries of the whole keyspace and then
// keeps those inside o's range, which is the limit counted against keys the
// caller never asked for.
func limitFirst[E any](o iqkvs.ScanOptions, walk func(iqkvs.ScanOptions) iter.Seq2[E, error],
	key func(E) string,
) iter.Seq2[E, error] {
	start, end := o.Start, o.End
	o.Start, o.End = "", ""
	inner := walk(o)
	return func(yield func(E, error) bool) {
		for e, err := range inner {
			if err == nil && (start != "" && key(e) < start || end != "" && key(e) >= end) {
				continue
			}
			if !yield(e, err) {
				return
			}
		}
	}
}

// limitBeforeRange counts a range's limit from the start of the keyspace in
// Keys, and answers Scan and NewIterator correctly.
type limitBeforeRange struct{ broken }

func (s limitBeforeRange) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return limitFirst(o, func(o iqkvs.ScanOptions) iter.Seq2[string, error] { return s.Model.Keys(ctx, o) },
		func(key string) string { return key })
}

// scanLimitBeforeRange counts it in Scan alone. The model's NewIterator walks
// the model's own Scan, so the iterator is still correct.
type scanLimitBeforeRange struct{ broken }

func (s scanLimitBeforeRange) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return limitFirst(o, func(o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] { return s.Model.Scan(ctx, o) },
		func(e iqkvs.ScanEntry) string { return e.Key })
}

// iteratorLimitBeforeRange counts it in NewIterator alone.
type iteratorLimitBeforeRange struct{ broken }

func (s iteratorLimitBeforeRange) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return iqkvs.IterSeq(scanLimitBeforeRange(s).Scan(ctx, o)), nil
}

type prefixIgnored struct{ broken }

func (s prefixIgnored) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	o.Prefix = ""
	return s.Model.Scan(ctx, o)
}

type limitIgnored struct{ broken }

func (s limitIgnored) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	if o.Limit > 0 {
		o.Limit, o.Unbounded = 0, true
	}
	return s.Model.Scan(ctx, o)
}

type casIgnores struct{ broken }

func (s casIgnores) CompareAndSwap(ctx context.Context, key string, _ iqkvs.Version, value []byte,
	o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	if err := s.Set(ctx, key, value); err != nil {
		return false, iqkvs.Version{}, err
	}
	vv, _, err := s.GetVersioned(ctx, key)
	return err == nil, vv.Version, err
}

type replaceCreates struct{ broken }

func (s replaceCreates) Replace(ctx context.Context, key string, value []byte, _ iqkvs.WriteOptions) (bool, error) {
	return true, s.Set(ctx, key, value)
}

type expirationLies struct{ broken }

func (s expirationLies) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	info, err := s.Model.Expiration(ctx, key)
	if err == nil && info.State == iqkvs.ExpirationScheduled {
		info = iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}
	}
	return info, err
}

type watchDropsDeletes struct{ broken }

func (s watchDropsDeletes) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	inner := s.Model.Watch(ctx, o)
	return func(yield func(iqkvs.Event, error) bool) {
		for e, err := range inner {
			if err == nil && e.Type == iqkvs.EventDelete {
				continue
			}
			if !yield(e, err) {
				return
			}
		}
	}
}

type absentValue struct{ broken }

func (s absentValue) Get(ctx context.Context, key string) ([]byte, bool, error) {
	v, found, err := s.Model.Get(ctx, key)
	if err == nil && !found {
		return []byte{}, false, nil
	}
	return v, found, err
}

type versionFixed struct{ broken }

func (s versionFixed) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	vv, found, err := s.Model.GetVersioned(ctx, key)
	if found {
		vv.Version = iqkvs.Version{Driver: "kvtest", Token: []byte("fixed")}
	}
	return vv, found, err
}

type expiresEarly struct{ broken }

func (s expiresEarly) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if ttl >= 4 {
		ttl /= 4
	}
	return s.Model.SetTTL(ctx, key, value, ttl)
}

type watchNoValue struct{ broken }

func (s watchNoValue) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	inner := s.Model.Watch(ctx, o)
	return func(yield func(iqkvs.Event, error) bool) {
		for e, err := range inner {
			if err == nil && e.Type == iqkvs.EventPut {
				e.Value = nil
			}
			if !yield(e, err) {
				return
			}
		}
	}
}

// [TestTheSuiteFailsABrokenStore] requires the suite to fail each broken store
// with the message the check for its defect gives, anywhere in the output.
// That shows the check can fail. It does not show which case failed, and it
// does not show that the suite reports a defect where it happens rather than
// where it is later noticed: a case that dropped the error a write returned
// would still fail a store whose writes fail, one line later, because the
// value it wrote is not there, and "the value was not found" is not what the
// driver's author needs to read.
//
// So each case here names the cases of the suite that must fail over its
// store and what each must say, and the child's output is read case by case.
// Where a check reports an error the store returned, the case requires that
// error's own text, which is how the suite is held to reporting the cause.
//
// The child runs only the groups a case names, in one era, because that is
// what is under test and every other group over a broken store costs time and
// decides nothing.
func TestTheSuiteFailsEachDefectWhereItIsChecked(t *testing.T) {
	if os.Getenv(namedTeethEnv) != "" {
		t.Skip("running as the child")
	}
	for _, c := range namedTeethCases() {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			run := "^TestNamedTeethChild$/^" + namedTeethEra + "$/^(" + strings.Join(c.groups, "|") + ")$"
			requireFailures(t, namedTeethEnv, c.name, run, "the suite", "a store that "+c.defect,
				"TestNamedTeethChild/"+namedTeethEra+"/", c.fails)
		})
	}
}

// TestNamedTeethChild is the child: the suite over one of the stores below.
func TestNamedTeethChild(t *testing.T) {
	name := os.Getenv(namedTeethEnv)
	if name == "" {
		t.Skip("run by TestTheSuiteFailsEachDefectWhereItIsChecked")
	}
	cases := namedTeethCases()
	i := slices.IndexFunc(cases, func(c namedTeethCase) bool { return c.name == name })
	if i < 0 {
		t.Fatalf("no broken store is called %q", name)
	}
	c := cases[i]
	clock := kvtest.NewClock()
	opts := []kvtest.Option{kvtest.WithClock(clock)}
	if c.options != nil {
		opts = append(opts, c.options(clock)...)
	}
	kvtest.Conformance(t, func(testing.TB) iqkvs.Store {
		return c.build(kvtest.NewModel(clock))
	}, opts...)
}

const (
	namedTeethEnv = "IQKVS_KVTEST_NAMED_TEETH"
	// namedTeethEra is the one era a child runs. Every case here is about what
	// a check says rather than about the instant the clock starts at.
	namedTeethEra = "AfterTheEpoch"
)

// namedTeethCase is one broken store and the failures the suite must report
// over it.
type namedTeethCase struct {
	name   string
	defect string
	// groups are the suite's top-level groups the child runs, by name.
	groups []string
	build  func(*kvtest.Model) iqkvs.Store
	// options are any the run needs beyond the clock.
	options func(*kvtest.Clock) []kvtest.Option
	fails   []failure
}

// failure is a test that must fail, named below the prefix it is read under,
// or empty for the test the prefix names, and text its failure must contain.
type failure struct {
	test string
	says string
}

// requireFailures runs this binary as a child selecting run, with env naming
// the case, and requires every failure in fails to be reported under prefix,
// which ends in a slash. who is what the child runs, the suite or the report,
// and what is what it runs over, for the messages. It returns what each
// failed test said, by the test's full name.
func requireFailures(t *testing.T, env, name, run, who, what, prefix string, fails []failure) map[string]string {
	t.Helper()
	// Later than the selection teethChildArgs gives, so these are the ones the
	// flag package keeps. The child is never verbose, because the failures are
	// read from the summary a quiet run prints, where each failure's messages
	// sit indented under its name.
	args := append(teethChildArgs(os.Args[1:]), "-test.run="+run, "-test.v=false")
	cmd := exec.CommandContext(testutil.CleanupContext(t), os.Args[0], args...)
	cmd.Env = append(os.Environ(), env+"="+name)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("%s passed %s", who, what)
	}
	failed := failuresIn(string(out))
	for _, f := range fails {
		said, ok := failed[strings.TrimSuffix(prefix+f.test, "/")]
		switch {
		case !ok:
			t.Errorf("%s did not fail %s over %s:\n%s", who, f.test, what, tail(string(out), 40))
		case !strings.Contains(said, f.says):
			t.Errorf("%s failed %s over %s, but not with %q; it said:\n%s", who, f.test, what, f.says, said)
		}
	}
	return failed
}

// failuresIn reads a quiet test run's output into what each failed test said,
// by the test's full name.
//
// A quiet run prints each failed test as a "--- FAIL: name (time)" line, and
// under it, indented further, what the test itself logged, a multi-line
// message continuing further indented still. A failed subtest is another such
// line, which ends its parent's messages. A message the parent logs after a
// failed subtest is printed back at the parent's indent, after the subtest's
// messages; it is read as no test's, neither the subtest's nor the parent's.
func failuresIn(out string) map[string]string {
	said := map[string]string{}
	current, depth := "", 0
	for line := range stringutil.SplitSeq(out, "\n") {
		trimmed := strings.TrimLeft(line, " \t")
		indent := len(line) - len(trimmed)
		if rest, ok := strings.CutPrefix(trimmed, "--- FAIL: "); ok {
			current, _, _ = strings.Cut(rest, " ")
			depth = indent
			said[current] += ""
			continue
		}
		if current == "" || indent <= depth || strings.HasPrefix(trimmed, "--- ") {
			current = ""
			continue
		}
		said[current] += trimmed + "\n"
	}
	return said
}

// TestFailuresInReadsAQuietRun holds the reader above to the shape a quiet
// run prints, which the cases above cannot check for themselves: a reader
// that attributed nothing would fail them all, and one that attributed a
// subtest's message to its parent would pass a case whose named test said
// nothing. So would one that read a message its parent logged after the
// subtest failed as the subtest's, which is the shape DriverReport prints when it
// logs the report after its items have failed. After a failed direct subtest
// that message sits at the indent of the subtest's own "--- FAIL" line, so the
// run below has one there as well as one after a deeper subtest.
func TestFailuresInReadsAQuietRun(t *testing.T) {
	out := strings.Join([]string{
		"--- FAIL: TestX (0.01s)",
		"    x_test.go:10: the parent's own message",
		"    --- FAIL: TestX/Era (0.00s)",
		"        --- FAIL: TestX/Era/Group (0.00s)",
		"            --- FAIL: TestX/Era/Group/Case (0.00s)",
		"                case.go:12: the first line",
		"                    and its continuation",
		"                case.go:14: a second message",
		"            --- FAIL: TestX/Era/Group/Other (0.00s)",
		"                case.go:20: another",
		"    x_test.go:30: the parent's message after its subtests",
		"    --- FAIL: TestX/Direct (0.00s)",
		"        direct.go:5: a direct subtest's message",
		"    x_test.go:40: the parent's message after a direct subtest",
		"FAIL",
		"exit status 1",
	}, "\n")
	got := failuresIn(out)
	want := map[string]string{
		"TestX":                 "x_test.go:10: the parent's own message\n",
		"TestX/Era":             "",
		"TestX/Era/Group":       "",
		"TestX/Era/Group/Case":  "case.go:12: the first line\nand its continuation\ncase.go:14: a second message\n",
		"TestX/Era/Group/Other": "case.go:20: another\n",
		"TestX/Direct":          "direct.go:5: a direct subtest's message\n",
	}
	if len(got) != len(want) {
		t.Errorf("read %d failed tests, want %d: %q", len(got), len(want), got)
	}
	for name, w := range want {
		if g, ok := got[name]; !ok || g != w {
			t.Errorf("%s said %q (read: %v), want %q", name, g, ok, w)
		}
	}
}

// sayAll is the failure of each of tests, all saying says.
func sayAll(says string, tests ...string) []failure {
	out := make([]failure, len(tests))
	for i, test := range tests {
		out[i] = failure{test: test, says: says}
	}
	return out
}

// storeOf builds a case's store from a constructor that takes the embedded
// model, which is how most of the broken stores are made.
func storeOf[S iqkvs.Store](wrap func(broken) S) func(*kvtest.Model) iqkvs.Store {
	return func(m *kvtest.Model) iqkvs.Store { return wrap(broken{m}) }
}

func namedTeethCases() []namedTeethCase {
	every := []string{
		"Core", "Context", "Ownership", "Close", "TTL", "Exists", "Conditional", "Version", "ValueCAS", "Counter",
		"Swap", "Batch", "AtomicBatch", "Scan", "ScanAtARevision", "Size", "Clear", "View", "Txn", "Image",
		"PrefixDelete", "PrefixLen", "Flush", "Watch", "NegativeExpiry", "DeclaredDefaultExpiry",
	}
	write, read := errWriteRefused.Error(), errReadRefused.Error()
	withHourDefault := func(*kvtest.Clock) []kvtest.Option { return []kvtest.Option{kvtest.WithDefaultExpiry(time.Hour)} }
	boundedBy := func(mode boundMode) func(*kvtest.Clock) []kvtest.Option {
		return func(clock *kvtest.Clock) []kvtest.Option {
			return []kvtest.Option{kvtest.WithBoundedStore(func(_ testing.TB, maxEntries int64) iqkvs.Store {
				return newBounded(kvtest.NewModel(clock), maxEntries, mode)
			})}
		}
	}

	return []namedTeethCase{
		{
			name: "WritesFail", defect: "refuses every write through its interfaces with an error of its own",
			groups: every, options: withHourDefault,
			build: storeOf(func(b broken) writesFail { return writesFail{b} }),
			fails: append(sayAll(write,
				"Core/WriteThenRead", "Core/Overwrite", "Core/EmptyValueIsNotAMiss", "Core/NilValueIsStorable",
				"Core/KeysAreDistinct", "Core/LargeValue", "Ownership/StoreCopiesTheWrittenSlice",
				"Ownership/CallerOwnsTheReturnedSlice", "TTL/ValueExpires", "TTL/ExpiryNeverArrivesEarly",
				"TTL/PersistentWriteClearsAnExpiry", "TTL/ExpiryReplacesTheValueAndTheExpiry",
				"TTL/ExpirationReporting", "Exists", "Conditional/Create", "Conditional/PreserveTTL",
				"Version/VersionsChangeWithTheValue", "Version/CompareAndSwap", "Version/ForeignVersionIsRejected",
				"Version/CompareAndDelete", "Version/RevisionsIncrease", "ValueCAS", "Counter/StartsAtZero",
				"Counter/ReturnsThePostAddValue", "Counter/Decrements", "Counter/StoredAsDecimalText",
				"Counter/NonIntegerIsAnErrorNotAReset", "Counter/ExpiryAppliesOnlyOnCreation", "Swap",
				"Batch/GetManyAlignsWithItsInput", "Batch/SetManyAndDeleteMany", "AtomicBatch",
				"Scan/PrefixAndLimit", "Scan/LimitIsRespected", "Scan/KeysDoesNotRequireValues",
				"Scan/EarlyBreakIsSafe", "Scan/RangeBounds", "Scan/Ordered", "Scan/RefusesAWalkItDoesNotOffer",
				"Scan/Iterator", "Size", "Clear", "View", "Txn/CommitsEverythingOrNothing", "Txn/ReadsItsOwnWrites",
				"Txn/DeleteWithin", "Image", "PrefixDelete", "PrefixLen", "Flush",
				"Watch/DeliversDeletions", "Watch/SlowSubscriberNeverBlocksAWriter",
				"DeclaredDefaultExpiry/Set", "DeclaredDefaultExpiry/SetMany", "DeclaredDefaultExpiry/AtomicSetMany",
				"DeclaredDefaultExpiry/Create", "DeclaredDefaultExpiry/CompareAndSwap", "DeclaredDefaultExpiry/Swap",
				"DeclaredDefaultExpiry/TxnSet", "DeclaredDefaultExpiry/Increment"),
				failure{"Core/DeleteIsIdempotent", "deleting an absent key returned an error: " + write},
				failure{"Context/CancelledBeforeStart", "a cancelled context produced " + write},
				failure{"Context/Deadline", "an expired deadline produced " + write},
				failure{"TTL/ZeroIsRejected", "SetTTL with a zero duration returned " + write},
				failure{"TTL/Touch", "touching an absent key: found=false err=" + write},
				failure{"TTL/Persist", "persisting an absent key: found=false err=" + write},
				failure{"TTL/GetAndTouch", "an absent key: found=false err=" + write},
				failure{"Conditional/Replace", "a false condition returned an error: " + write},
				failure{"ScanAtARevision/AnEnumerationDoesNotSeeALaterWrite", "populating: " + write},
				failure{"Watch/DeliversChanges", "writing the subscription probe: " + write},
				failure{"Watch/AnEmptyValueIsPresentRatherThanAbsent", "writing the subscription probe: " + write},
				failure{"Watch/PrefixFilter", "writing the subscription probe: " + write},
				failure{"NegativeExpiry", "SetTTL with a negative expiry: " + write},
				failure{"NegativeExpiry", "Increment with a negative expiry: " + write},
				failure{"Close/OperationsAfterCloseReportItClearly", "a write to a closed store returned " + write},
			),
		},
		{
			name: "ReadsFail", defect: "refuses its reads with an error of its own",
			groups: every, options: withHourDefault,
			build: storeOf(func(b broken) readsFail { return readsFail{b} }),
			// Not every case that reads is here. A check that reads a key only to
			// confirm what a write did, and ignores the read's error, reports what
			// it saw, and over this store what it saw is nothing.
			fails: append(sayAll(read,
				"Core/WriteThenRead", "Core/Overwrite", "Core/EmptyValueIsNotAMiss", "Core/NilValueIsStorable",
				"Core/KeysAreDistinct", "Core/LargeValue", "Ownership/StoreCopiesTheWrittenSlice",
				"TTL/PersistentWriteClearsAnExpiry", "TTL/ExpiryReplacesTheValueAndTheExpiry",
				"TTL/ExpirationReporting", "Version/CompareAndSwap", "Version/CompareAndDelete",
				"Batch/GetManyAlignsWithItsInput", "Batch/GetManyAppendsToTheProvidedBuffer", "Batch/EmptyBatch",
				"Batch/SetManyAndDeleteMany", "Scan/PrefixAndLimit", "Scan/LimitIsRespected",
				"Scan/KeysDoesNotRequireValues", "Scan/Ordered", "Size", "View", "Image", "PrefixDelete", "PrefixLen",
				"NegativeExpiry", "DeclaredDefaultExpiry/Set", "DeclaredDefaultExpiry/SetMany",
				"DeclaredDefaultExpiry/AtomicSetMany", "DeclaredDefaultExpiry/Create",
				"DeclaredDefaultExpiry/CompareAndSwap", "DeclaredDefaultExpiry/Swap", "DeclaredDefaultExpiry/TxnSet",
				"DeclaredDefaultExpiry/Increment"),
				failure{"Core/MissIsNotAnError", "reading an absent key returned an error: " + read},
				failure{"Core/DeleteIsIdempotent", "the key survived deletion: found=false err=" + read},
				failure{"Ownership/CallerOwnsTheReturnedSlice", "found=false err=" + read},
				failure{"TTL/ValueExpires", "the value was gone before its expiry: found=false err=" + read},
				failure{"TTL/ExpiryNeverArrivesEarly", "the value disappeared halfway through its expiry: found=false err=" + read},
				failure{"TTL/Touch", "the key expired despite being touched: found=false err=" + read},
				failure{"TTL/Persist", "a persisted key expired anyway: found=false err=" + read},
				failure{"TTL/GetAndTouch", "an absent key: found=false err=" + read},
				failure{"Exists", "an absent key: exists=false err=" + read},
				failure{"Conditional/PreserveTTL", "PreserveTTL did not keep the original expiry: found=false err=" + read},
				failure{"Version/VersionsChangeWithTheValue", "an absent key: found=false err=" + read},
				failure{"Version/RevisionsIncrease", "an absent key: found=false err=" + read},
				failure{"ValueCAS", "the refused swap created the key: found=false err=" + read},
				failure{"Counter/StoredAsDecimalText", "found=false err=" + read},
				failure{"Counter/ExpiryAppliesOnlyOnCreation", "the counter's expiry was refreshed by a later increment: found=false err=" + read},
				failure{"Scan/BoundedByDefault", "a scan with no limit returned " + read},
				failure{"Scan/EarlyBreakIsSafe", "the store is unusable after an abandoned scan: " + read},
				failure{"Scan/RangeBounds", "a range over an ordered store failed through Keys: " + read},
				failure{"Scan/RangeBounds", "a limited range over an ordered store failed through NewIterator: " + read},
				failure{"Scan/RefusesAWalkItDoesNotOffer", "answered one through Keys with 0 keys and " + read},
				failure{"Scan/SaysItIsClosedBeforeItRefusesAWalk", "answered through Scan with 0 keys and " + read},
				failure{"Scan/Iterator", "an unbounded iterator was created: " + read},
				failure{"ScanAtARevision/AnEnumerationDoesNotSeeALaterWrite", "enumerating: " + read},
				failure{"Flush", `"a" after Flush: value="" found=false err=` + read},
				failure{"Close/OperationsAfterCloseReportItClearly", "a read from a closed store returned " + read},
			),
		},
		{
			name: "ErrorsLoseTheirCause", defect: "reports its errors as text that wraps nothing",
			groups: []string{"Context", "Close", "TTL", "Counter", "Version", "Scan", "View", "Txn", "NegativeExpiry"},
			build:  storeOf(func(b broken) losesTheCause { return losesTheCause{b} }),
			fails: []failure{
				{"Context/CancelledBeforeStart", "a cancelled context produced teeth: context canceled, which does not wrap context.Canceled"},
				{"Context/Deadline", "an expired deadline produced teeth: context deadline exceeded"},
				{"Close/OperationsAfterCloseReportItClearly", "which does not wrap ErrClosed"},
				{"Close/OperationsAfterCloseReportItClearly", "a read from a closed store returned teeth:"},
				{"TTL/ZeroIsRejected", "want ErrInvalidTTL"},
				{"Counter/NonIntegerIsAnErrorNotAReset", "want ErrNotAnInteger"},
				{"Counter/Overflow", "want ErrOverflow"},
				{"Version/ForeignVersionIsRejected", "want ErrInvalidVersion or a refusal"},
				{"Scan/BoundedByDefault", "want an argument error"},
				{"Scan/RefusesAWalkItDoesNotOffer", "answered one through Keys with 0 keys and teeth:"},
				{"Scan/SaysItIsClosedBeforeItRefusesAWalk", "answered through NewIterator with 0 keys and teeth:"},
				{"Scan/Iterator", "an unbounded iterator was created: teeth:"},
				{"View", "View returned teeth: from the callback, want the callback's own error"},
				{"Txn/CommitsEverythingOrNothing", "Txn returned teeth: deliberate, want the function's own error"},
				{"NegativeExpiry", "Create with a negative expiry: teeth:"},
				{"NegativeExpiry", "Replace with a negative expiry: teeth:"},
				{"NegativeExpiry", "CompareAndSwapValue with a negative expiry: teeth:"},
				{"NegativeExpiry", "Touch with a negative expiry: teeth:"},
				{"NegativeExpiry", "GetAndTouch with a negative expiry: teeth:"},
			},
		},
		{
			name: "PhantomHit", defect: "reports a key nobody wrote as found",
			groups: []string{"Core"},
			build:  storeOf(func(b broken) phantomHit { return phantomHit{b} }),
			fails:  []failure{{"Core/MissIsNotAnError", "an absent key was reported as found"}},
		},
		{
			name: "DropsWrites", defect: "acknowledges every Set and keeps none",
			groups: []string{"Core", "Ownership"},
			build:  storeOf(func(b broken) dropsWrites { return dropsWrites{b} }),
			fails: []failure{
				{"Core/WriteThenRead", "a value written and read back was not found"},
				{"Core/EmptyValueIsNotAMiss", "a stored empty value was reported as absent"},
				{"Ownership/CallerOwnsTheReturnedSlice", "found=false err=<nil>"},
			},
		},
		{
			name: "KeepsTheFirstValue", defect: "keeps the first value Set to a key and acknowledges every later Set",
			groups: []string{"Core", "TTL"},
			build:  storeOf(func(b broken) keepsTheFirst { return keepsTheFirst{b} }),
			fails: []failure{
				{"Core/Overwrite", `read back "first" after overwriting`},
				{"TTL/PersistentWriteClearsAnExpiry", "a persistent write did not clear the earlier expiry"},
			},
		},
		{
			name: "EmptyValueIsDeleted", defect: "drops a value of no bytes",
			groups: []string{"Core", "ValueCAS"},
			build:  storeOf(func(b broken) emptyIsDeleted { return emptyIsDeleted{b} }),
			fails: []failure{
				{"Core/EmptyValueIsNotAMiss", "a stored empty value was reported as absent"},
				{"ValueCAS", "a stored value of no bytes did not match an old value of no bytes"},
			},
		},
		{
			name: "EmptyValueIsMarked", defect: "reads a value of no bytes back as a marker byte",
			groups: []string{"Core"},
			build:  storeOf(func(b broken) emptyIsMarked { return emptyIsMarked{b} }),
			fails: []failure{
				{"Core/EmptyValueIsNotAMiss", `an empty value read back as "\x00"`},
				{"Core/NilValueIsStorable", `a nil value read back as "\x00"`},
			},
		},
		{
			name: "DeleteOfAbsentFails", defect: "reports deleting a key that is not there as an error",
			groups: []string{"Core"},
			build:  storeOf(func(b broken) deleteOfAbsentFails { return deleteOfAbsentFails{b} }),
			fails: []failure{
				{"Core/DeleteIsIdempotent", "deleting an absent key returned an error: iqkvs: key not found"},
				{"Core/DeleteIsIdempotent", "deleting again returned an error: iqkvs: key not found"},
			},
		},
		{
			name: "SeparatorsFolded", defect: "stores keys differing only in their separator as one key",
			groups: []string{"Core"},
			build:  storeOf(func(b broken) foldsSeparators { return foldsSeparators{b} }),
			fails:  []failure{{"Core/KeysAreDistinct", "keys are being confused with one another"}},
		},
		{
			name: "ValuesTruncated", defect: "keeps only half of the value limit it publishes of a value written with Set",
			groups: []string{"Core"},
			build:  storeOf(func(b broken) truncatesValues { return truncatesValues{b} }),
			// The case writes the published limit rather than its usual 64KiB,
			// so the size in the message is the limit.
			fails: []failure{{"Core/LargeValue", "a 8192-byte value came back changed (4096 bytes)"}},
		},
		{
			name: "WritesWhenCancelled", defect: "makes a write whose context was cancelled before it began",
			groups: []string{"Context"},
			build:  storeOf(func(b broken) writesWhenCancelled { return writesWhenCancelled{b} }),
			fails:  []failure{{"Context/CancelledBeforeStart", "an operation with a cancelled context was performed anyway"}},
		},
		{
			name: "KeepsTheCallersSlice", defect: "keeps the caller's slice rather than a copy",
			groups: []string{"Ownership"},
			build: storeOf(func(b broken) keepsTheCallersSlice {
				return keepsTheCallersSlice{broken: b, kept: map[string][]byte{}}
			}),
			fails: []failure{{"Ownership/StoreCopiesTheWrittenSlice", "after the caller reused their buffer"}},
		},
		{
			name: "HandsOutItsOwnSlice", defect: "returns the slice it holds rather than a copy",
			groups: []string{"Ownership"},
			build: storeOf(func(b broken) handsOutItsOwnSlice {
				return handsOutItsOwnSlice{broken: b, held: map[string][]byte{}}
			}),
			fails: []failure{{"Ownership/CallerOwnsTheReturnedSlice", "after the caller modified an earlier result"}},
		},
		{
			name: "CloseFails", defect: "fails every Close",
			groups: []string{"Core", "Close"},
			build:  storeOf(func(b broken) closeFails { return closeFails{b} }),
			fails: []failure{
				{"Core/WriteThenRead", "closing the store: teeth: the connection could not be released"},
				{"Close/IdempotentAndConcurrencySafe", "the first Close returned teeth: the connection could not be released"},
				{"Close/OperationsAfterCloseReportItClearly", "teeth: the connection could not be released"},
			},
		},
		{
			name: "SecondCloseFails", defect: "fails a Close after the first",
			groups: []string{"Close"},
			build: storeOf(func(b broken) secondCloseFails {
				return secondCloseFails{broken: b, closes: new(atomic.Int32)}
			}),
			fails: []failure{{"Close/IdempotentAndConcurrencySafe", "the second Close returned teeth: the pool is already closed"}},
		},
		{
			name: "ServesAfterClose", defect: "reports Close as done and goes on serving",
			groups: []string{"Close", "Scan"},
			build:  storeOf(func(b broken) servesAfterClose { return servesAfterClose{b} }),
			fails: []failure{
				{"Close/OperationsAfterCloseReportItClearly", "a write to a closed store succeeded"},
				{"Scan/SaysItIsClosedBeforeItRefusesAWalk", "answered through Keys with 0 keys and iqkvs: kvtest: scan: unsupported"},
			},
		},
		{
			name: "DeclaresWhatItLacks", defect: "advertises capabilities it has no method for",
			groups: []string{"TTL", "Counter", "Watch"},
			build:  func(m *kvtest.Model) iqkvs.Store { return coreOnly{m} },
			fails: []failure{
				{"TTL", "the descriptor advertises ttl but the store implements no method for it"},
				{"Counter", "the descriptor advertises counter but the store implements no method for it"},
				{"Watch", "the descriptor advertises watch but the store implements no method for it"},
			},
		},
		{
			name: "ImplementsWhatItDoesNotDeclare", defect: "implements Swap and leaves it out of its descriptor",
			groups: []string{"Swap"},
			build:  storeOf(func(b broken) swapUndeclared { return swapUndeclared{b} }),
			fails:  []failure{{"Swap", "the store implements swap but the descriptor does not advertise it"}},
		},
		{
			name: "ExpiryKept", defect: "keeps a key's expiry when an expiring write gives it a longer one",
			groups: []string{"TTL"},
			build:  storeOf(func(b broken) expiryKept { return expiryKept{b} }),
			fails:  []failure{{"TTL/ExpiryReplacesTheValueAndTheExpiry", "the second write's longer expiry was not applied"}},
		},
		{
			name: "AbsentHasNoExpiry", defect: "reports a key that is not there as persistent",
			groups: []string{"TTL"},
			build:  storeOf(func(b broken) absentHasNoExpiry { return absentHasNoExpiry{b} }),
			fails:  []failure{{"TTL/ExpirationReporting", "an absent key reported persistent"}},
		},
		{
			name: "PersistentHasAnExpiry", defect: "reports a key that never expires as expiring",
			groups: []string{"TTL"},
			build:  storeOf(func(b broken) persistentHasAnExpiry { return persistentHasAnExpiry{b} }),
			fails:  []failure{{"TTL/ExpirationReporting", "a key without an expiry reported scheduled"}},
		},
		{
			name: "RemainingInTheWrongUnit", defect: "reports the time left a thousand times too long",
			groups: []string{"TTL"},
			build:  storeOf(func(b broken) remainingInTheWrongUnit { return remainingInTheWrongUnit{b} }),
			fails:  []failure{{"TTL/ExpirationReporting", "Remaining = 16h40m0s for an expiry of 1m0s"}},
		},
		{
			name: "GetAndTouchReturnsNothing", defect: "touches a key and hands back no value",
			groups: []string{"TTL"},
			build:  storeOf(func(b broken) getAndTouchNoValue { return getAndTouchNoValue{b} }),
			fails:  []failure{{"TTL/GetAndTouch", `read back ""`}},
		},
		{
			name: "DefaultExpiryNotGiven", defect: "declares a default expiry and gives a plain write none",
			groups: []string{"TTL", "DeclaredDefaultExpiry"}, options: withHourDefault,
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: append(sayAll("reported persistent, so this path stores the entry for ever",
				"DeclaredDefaultExpiry/Set", "DeclaredDefaultExpiry/SetMany", "DeclaredDefaultExpiry/AtomicSetMany",
				"DeclaredDefaultExpiry/Create", "DeclaredDefaultExpiry/CompareAndSwap", "DeclaredDefaultExpiry/Swap",
				"DeclaredDefaultExpiry/TxnSet", "DeclaredDefaultExpiry/Increment"),
				failure{"TTL/ExpirationReporting", "a plain write to a store declaring a default expiry of 1h0m0s reported persistent"},
			),
		},
		{
			name: "DefaultExpiryShort", defect: "declares a default expiry of an hour and gives a plain write thirteen minutes",
			groups: []string{"TTL", "DeclaredDefaultExpiry"}, options: withHourDefault,
			build: storeOf(func(b broken) defaultExpiryShort { return defaultExpiryShort{b} }),
			// Only Set gives the short expiry; every other path gives none, which
			// the case above holds them to.
			fails: []failure{
				{"TTL/ExpirationReporting", "a plain write to a store declaring a default expiry of 1h0m0s is due to expire in 13m0s"},
				{"DeclaredDefaultExpiry/Set", "a write naming no expiry to a store declaring a default of 1h0m0s expires in 13m0s"},
			},
		},
		{
			name: "CreateDoesNothing", defect: "reports every create as not made",
			groups: []string{"Conditional"},
			build:  storeOf(func(b broken) createDoesNothing { return createDoesNothing{b} }),
			fails:  []failure{{"Conditional/Create", "creating an absent key did not happen"}},
		},
		{
			name: "ConditionIsAnError", defect: "reports a create over an existing key as an error",
			groups: []string{"Conditional"},
			build:  storeOf(func(b broken) conditionIsAnError { return conditionIsAnError{b} }),
			fails:  []failure{{"Conditional/Create", "a false condition returned an error: teeth: precondition failed"}},
		},
		{
			name: "ReplaceNeverReplaces", defect: "reports every replace as not made",
			groups: []string{"Conditional"},
			build:  storeOf(func(b broken) replaceNeverReplaces { return replaceNeverReplaces{b} }),
			fails:  []failure{{"Conditional/Replace", "replaced=false err=<nil>"}},
		},
		{
			name: "ZeroVersion", defect: "reads every key at the zero version",
			groups: []string{"Version"},
			build:  storeOf(func(b broken) zeroVersion { return zeroVersion{b} }),
			fails: []failure{{
				"Version/VersionsChangeWithTheValue",
				"an existing key reported the zero version, which must never denote an existing key",
			}},
		},
		{
			name: "SwapReturnsTheZeroVersion", defect: "reports the zero version for a swap it made",
			groups: []string{"Version"},
			build:  storeOf(func(b broken) swapReturnsZeroVersion { return swapReturnsZeroVersion{b} }),
			fails:  []failure{{"Version/CompareAndSwap", "a successful swap returned the zero version"}},
		},
		{
			name: "StaleVersionIsAnError", defect: "reports a swap against a stale version as an error",
			groups: []string{"Version"},
			build:  storeOf(func(b broken) staleVersionIsAnError { return staleVersionIsAnError{b} }),
			fails:  []failure{{"Version/CompareAndSwap", "a stale version returned an error: teeth: precondition failed"}},
		},
		{
			name: "DeleteIgnoresTheVersion", defect: "deletes whatever version it is given",
			groups: []string{"Version"},
			build:  storeOf(func(b broken) deleteIgnoresTheVersion { return deleteIgnoresTheVersion{b} }),
			fails:  []failure{{"Version/CompareAndDelete", "a stale version deleted the key"}},
		},
		{
			name: "DeleteNeverDeletes", defect: "refuses every conditional delete",
			groups: []string{"Version"},
			build:  storeOf(func(b broken) deleteNeverDeletes { return deleteNeverDeletes{b} }),
			fails:  []failure{{"Version/CompareAndDelete", "the current version did not delete the key"}},
		},
		{
			name: "RevisionsRepeat", defect: "reports the same revision for every write",
			groups: []string{"Version"},
			build:  storeOf(func(b broken) revisionsRepeat { return revisionsRepeat{b} }),
			fails:  []failure{{"Version/RevisionsIncrease", "revision 1 did not increase past 1"}},
		},
		{
			name: "EmptyOldMatchesAbsent", defect: "reads an old value of no bytes as a request for the key to be absent",
			groups: []string{"ValueCAS"},
			build:  storeOf(func(b broken) emptyOldMatchesAbsent { return emptyOldMatchesAbsent{b} }),
			fails: []failure{
				{"ValueCAS", "an absent key matched an old value of no bytes"},
				{"ValueCAS", "the refused swap created the key: found=true err=<nil>"},
			},
		},
		{
			name: "ValueSwapIgnoresTheOld", defect: "swaps whatever the key holds",
			groups: []string{"ValueCAS"},
			build:  storeOf(func(b broken) valueSwapIgnoresTheOld { return valueSwapIgnoresTheOld{b} }),
			fails:  []failure{{"ValueCAS", "a mismatched old value was accepted"}},
		},
		{
			name: "ValueSwapNeverSwaps", defect: "refuses a swap against the value the key holds",
			groups: []string{"ValueCAS"},
			build:  storeOf(func(b broken) valueSwapNeverSwaps { return valueSwapNeverSwaps{b} }),
			fails:  []failure{{"ValueCAS", "swapped=false err=<nil>"}},
		},
		{
			name: "IncrementReturnsTheOld", defect: "returns a counter as it was before the addition",
			groups: []string{"Counter"},
			build:  storeOf(func(b broken) incrementReturnsTheOld { return incrementReturnsTheOld{b} }),
			fails: []failure{
				{"Counter/StartsAtZero", "incrementing an absent key by 5 returned 0"},
				{"Counter/ReturnsThePostAddValue", "Increment returned zero after adding one"},
			},
		},
		{
			name: "NonIntegerIsReset", defect: "starts a counter again over a value that is not a number",
			groups: []string{"Counter"},
			build:  storeOf(func(b broken) nonIntegerIsReset { return nonIntegerIsReset{b} }),
			fails: []failure{
				{"Counter/NonIntegerIsAnErrorNotAReset", "incrementing a non-integer returned <nil>, want ErrNotAnInteger"},
				{"Counter/NonIntegerIsAnErrorNotAReset", `the value became "1" after a refused increment`},
			},
		},
		{
			name: "OverflowWraps", defect: "lets a counter wrap around past the 64-bit maximum",
			groups: []string{"Counter"},
			build:  storeOf(func(b broken) overflowWraps { return overflowWraps{b} }),
			fails:  []failure{{"Counter/Overflow", "overflowing returned <nil>, want ErrOverflow"}},
		},
		{
			name: "SwapInventsAPrevious", defect: "reports an empty previous value for a key that was not there",
			groups: []string{"Swap"},
			build:  storeOf(func(b broken) swapInventsAPrevious { return swapInventsAPrevious{b} }),
			fails:  []failure{{"Swap", "swapping an absent key reported a previous value"}},
		},
		{
			name: "GetManySorted", defect: "answers a batch in key order rather than in the order asked",
			groups: []string{"Batch"},
			build:  storeOf(func(b broken) getManySorted { return getManySorted{b} }),
			fails: []failure{
				{"Batch/GetManyAlignsWithItsInput", `result 1 is for "a", want "missing"`},
				{"Batch/GetManyAlignsWithItsInput", "a missing key was reported as found"},
			},
		},
		{
			name: "GetManyWithoutValues", defect: "answers a batch with no values",
			groups: []string{"Batch"},
			build:  storeOf(func(b broken) getManyNoValues { return getManyNoValues{b} }),
			fails:  []failure{{"Batch/GetManyAlignsWithItsInput", "result 0: {Key:a Value:[] Found:true"}},
		},
		{
			name: "GetManyAnswersADuplicateOnce", defect: "answers a key asked for twice in one batch only once",
			groups: []string{"Batch"},
			build:  storeOf(func(b broken) getManyAnswersOnce { return getManyAnswersOnce{b} }),
			fails:  []failure{{"Batch/GetManyAlignsWithItsInput", "a duplicated key was dropped"}},
		},
		{
			name: "GetManyIgnoresTheBuffer", defect: "answers a batch into a slice of its own",
			groups: []string{"Batch"},
			build:  storeOf(func(b broken) getManyOwnBuffer { return getManyOwnBuffer{b} }),
			fails:  []failure{{"Batch/GetManyAppendsToTheProvidedBuffer", "the provided buffer was not used"}},
		},
		{
			name: "SetManyDropsTheLast", defect: "writes every item of a batch of two or more but the last",
			groups: []string{"Batch"},
			build:  storeOf(func(b broken) setManyDropsTheLast { return setManyDropsTheLast{b} }),
			fails:  []failure{{"Batch/SetManyAndDeleteMany", `"b": "" found=false`}},
		},
		{
			name: "DeleteManyDoesNothing", defect: "reports a batch delete it did not make",
			groups: []string{"Batch"},
			build:  storeOf(func(b broken) deleteManyDoesNothing { return deleteManyDoesNothing{b} }),
			fails:  []failure{{"Batch/SetManyAndDeleteMany", `"a" survived DeleteMany`}},
		},
		{
			name: "AtomicDeleteDoesNothing", defect: "reports an indivisible batch delete it did not make",
			groups: []string{"AtomicBatch"},
			build:  storeOf(func(b broken) atomicDeleteDoesNothing { return atomicDeleteDoesNothing{b} }),
			fails:  []failure{{"AtomicBatch", `"a" survived`}},
		},
		{
			name: "AtomicBatchSkipsTheInvalid", defect: "writes the valid part of an indivisible batch and reports success",
			groups: []string{"AtomicBatch"},
			build:  storeOf(func(b broken) atomicSkipsTheInvalid { return atomicSkipsTheInvalid{b} }),
			fails:  []failure{{"AtomicBatch", "a batch containing an invalid item was accepted"}},
		},
		{
			name: "ScanWithoutValues", defect: "yields no values through Scan and its iterator",
			groups: []string{"Scan"},
			build:  storeOf(func(b broken) scanWithoutValues { return scanWithoutValues{b} }),
			fails: []failure{
				{"Scan/PrefixAndLimit", `entry "a:1" carried value ""`},
				{"Scan/RangeBounds", "the range through Scan carried a value other than the one written for 3 keys"},
				{"Scan/RangeBounds", "the limited range through NewIterator carried a value other than the one written for 2 keys"},
			},
		},
		{
			name: "KeysYieldNothing", defect: "answers every walk through Keys with nothing",
			groups: []string{"Scan"},
			build:  storeOf(func(b broken) keysYieldNothing { return keysYieldNothing{b} }),
			fails: []failure{
				{"Scan/KeysDoesNotRequireValues", "Keys yielded nothing over a populated store"},
				{"Scan/RangeBounds", "the range through Keys yielded 0 keys, want the range's 3 in order"},
			},
		},
		{
			name: "KeysReversed", defect: "walks backwards through Keys and publishes a bytewise order",
			groups: []string{"Scan"},
			build:  storeOf(func(b broken) keysReversed { return keysReversed{b} }),
			fails: []failure{
				{"Scan/Ordered", "the store declares ordered scans but returned [b:2 b:1 a:3 a:2 a:1]"},
				{"Scan/RangeBounds", "the range through Keys yielded 3 keys, want the range's 3 in order; they differ from position 0"},
			},
		},
		{
			name: "IteratorYieldsNothing", defect: "creates iterators that end at once",
			groups: []string{"Scan"},
			build:  storeOf(func(b broken) iteratorYieldsNothing { return iteratorYieldsNothing{b} }),
			fails: []failure{
				{"Scan/Iterator", "the iterator yielded nothing over a populated store"},
				{"Scan/RefusesAWalkItDoesNotOffer", "NewIterator created an iterator for a resumed walk"},
			},
		},
		{
			name: "IteratorCloseFails", defect: "creates iterators whose Close fails",
			groups: []string{"Scan"},
			build:  storeOf(func(b broken) iteratorCloseFails { return iteratorCloseFails{b} }),
			fails:  []failure{{"Scan/Iterator", "Close after a completed iteration returned teeth: the cursor could not be released"}},
		},
		{
			name: "ScanIsLive", defect: "reads each entry of an enumeration when it yields it and says it reads at one point in time",
			groups: []string{"ScanAtARevision"},
			build:  storeOf(func(b broken) scanIsLive { return scanIsLive{b} }),
			fails: []failure{
				{"ScanAtARevision/AnEnumerationDoesNotSeeALaterWrite", `the enumeration yielded "k09" with the value "after"`},
				{"ScanAtARevision/AnEnumerationDoesNotSeeALaterWrite", "the enumeration yielded a key created after it began"},
				{"ScanAtARevision/AnEnumerationDoesNotSeeALaterWrite", "the enumeration yielded 11 entries, want the 10"},
			},
		},
		{
			name: "LenCountsNothing", defect: "claims an exact count and counts nothing",
			groups: []string{"Size"},
			build:  storeOf(func(b broken) lenCountsNothing { return lenCountsNothing{b} }),
			fails:  []failure{{"Size", "Len went from 0 to 0 after three writes, and claims to be exact"}},
		},
		{
			name: "BytesFails", defect: "fails to count its bytes",
			groups: []string{"Size"},
			build:  storeOf(func(b broken) bytesFails { return bytesFails{b} }),
			fails:  []failure{{"Size", "Bytes returned " + read}},
		},
		{
			name: "ClearCloses", defect: "clears itself by closing",
			groups: []string{"Clear"},
			build:  storeOf(func(b broken) clearCloses { return clearCloses{b} }),
			fails:  []failure{{"Clear", "writing after Clear returned iqkvs: kvtest: set: closed"}},
		},
		{
			name: "ViewCallsBackOnAMiss", defect: "calls a view's callback for a key that is not there",
			groups: []string{"View"},
			build:  storeOf(func(b broken) viewCallsBackOnAMiss { return viewCallsBackOnAMiss{b} }),
			fails:  []failure{{"View", "View on an absent key: found=false called=true"}},
		},
		{
			name: "ViewSeesNothing", defect: "calls a view's callback with no bytes",
			groups: []string{"View"},
			build:  storeOf(func(b broken) viewSeesNothing { return viewSeesNothing{b} }),
			fails:  []failure{{"View", `View saw "" found=true`}},
		},
		{
			name: "TxnAppliesAsItGoes", defect: "makes each write of a transaction as it is asked for",
			groups: []string{"Txn"},
			build:  storeOf(func(b broken) txnAppliesAsItGoes { return txnAppliesAsItGoes{b} }),
			fails:  []failure{{"Txn/CommitsEverythingOrNothing", "a failed transaction left a write behind"}},
		},
		{
			name: "TxnReadsTheStore", defect: "reads the store inside a transaction rather than the transaction's writes",
			groups: []string{"Txn"},
			build:  storeOf(func(b broken) txnReadsTheStore { return txnReadsTheStore{b} }),
			fails: []failure{
				{"Txn/ReadsItsOwnWrites", `a transaction could not read its own write: "" found=false`},
				{"Txn/DeleteWithin", "the key was still visible after being deleted in the transaction"},
			},
		},
		{
			name: "TxnDropsDeletes", defect: "ignores a delete made inside a transaction",
			groups: []string{"Txn"},
			build:  storeOf(func(b broken) txnDropsDeletes { return txnDropsDeletes{b} }),
			fails:  []failure{{"Txn/DeleteWithin", "the deletion was not committed"}},
		},
		{
			name: "ImageWritesNothing", defect: "reports an image saved and writes nothing",
			groups: []string{"Image"},
			build:  storeOf(func(b broken) imageWritesNothing { return imageWritesNothing{b} }),
			fails:  []failure{{"Image", "SaveImage wrote nothing"}},
		},
		{
			name: "ImageNotLoaded", defect: "reports every image loaded and loads none",
			groups: []string{"Image"},
			build:  storeOf(func(b broken) imageNotLoaded { return imageNotLoaded{b} }),
			fails: []failure{
				{"Image", `"a" came back as "" found=false`},
				{"Image/CorruptImageLeavesTheStoreAlone", "a corrupt image was accepted"},
			},
		},
		{
			name: "ImageClearsFirst", defect: "clears itself before reading an image it may refuse",
			groups: []string{"Image"},
			build:  storeOf(func(b broken) imageClearsFirst { return imageClearsFirst{b} }),
			fails:  []failure{{"Image/CorruptImageLeavesTheStoreAlone", `a failed load changed the store: "" found=false`}},
		},
		{
			name: "PrefixAsAString", defect: "matches a prefix without its separator",
			groups: []string{"PrefixDelete", "PrefixLen"},
			build:  storeOf(func(b broken) prefixAsAString { return prefixAsAString{b} }),
			fails: []failure{
				{"PrefixDelete", `after deleting the prefix "p/", "pp" present = false, want true`},
				{"PrefixLen", `LenPrefix("p/") = 3, and two keys have it`},
			},
		},
		{
			name: "PrefixOfNothingFails", defect: "reports a prefix no key has as an error",
			groups: []string{"PrefixDelete", "PrefixLen"},
			build:  storeOf(func(b broken) prefixOfNothingFails { return prefixOfNothingFails{b} }),
			fails: []failure{
				{"PrefixDelete", "deleting a prefix no key has: iqkvs: key not found"},
				{"PrefixLen", "counting a prefix no key has: iqkvs: key not found"},
			},
		},
		{
			name: "DeletePrefixFails", defect: "refuses every prefix delete",
			groups: []string{"PrefixDelete", "PrefixLen"},
			build:  storeOf(func(b broken) deletePrefixFails { return deletePrefixFails{b} }),
			fails:  sayAll(write, "PrefixDelete", "PrefixLen"),
		},
		{
			name: "FlushFails", defect: "refuses every flush",
			groups: []string{"Flush"},
			build:  storeOf(func(b broken) flushFails { return flushFails{b} }),
			fails:  []failure{{"Flush", write}},
		},
		{
			name: "FlushCloses", defect: "flushes by closing",
			groups: []string{"Flush"},
			build:  storeOf(func(b broken) flushCloses { return flushCloses{b} }),
			fails: []failure{
				{"Flush", "writing after Flush returned iqkvs: kvtest: set: closed"},
				{"Flush", "a second Flush returned iqkvs: kvtest: flush: closed"},
			},
		},
		{
			name: "IndivisibleBatchOverTheLimit", defect: "publishes a batch limit and carries out an indivisible batch over it whole",
			groups: []string{"BatchLimit"},
			build:  storeOf(func(b broken) batchLimit { return batchLimit{b} }),
			fails:  []failure{{"BatchLimit", "an indivisible batch of 9 over a published limit of 8: <nil>"}},
		},
		{
			name: "BatchLimitNotKept", defect: "carries out part of a SetMany or a GetMany over its published limit, reporting success, and all of an indivisible batch over it",
			groups: []string{"BatchLimit"},
			build:  storeOf(func(b broken) batchLimitNotKept { return batchLimitNotKept{batchLimit{b}} }),
			fails: []failure{
				{"BatchLimit", `a batch of 9 over a published limit of 8 was accepted and "limit-8" is not there`},
				{"BatchLimit", "a read of 9 keys over a published limit of 8 returned 8 results, so part of the batch was dropped"},
				{"BatchLimit", "an indivisible batch of 9 over a published limit of 8: <nil>"},
			},
		},
		{
			name: "BatchLimitWrongError", defect: "refuses a SetMany at its published limit, and a SetMany, a GetMany or an AtomicSetMany over it, with an error of its own",
			groups: []string{"BatchLimit"},
			build:  storeOf(func(b broken) batchLimitWrongError { return batchLimitWrongError{batchLimit{b}} }),
			fails: []failure{
				{"BatchLimit", "a batch of exactly the published limit of 8 was refused: " + write},
				{"BatchLimit", "a batch over the published limit of 8 failed with something other than a refusal: " + write},
				{"BatchLimit", "a read over the published limit of 8 failed with something other than a refusal: " + read},
				{"BatchLimit", "an indivisible batch of 9 over a published limit of 8: " + write},
			},
		},
		{
			name: "WatchFails", defect: "ends every subscription with an error before it delivers anything",
			groups: []string{"Watch"},
			build:  storeOf(func(b broken) watchFails { return watchFails{b} }),
			fails: sayAll("the subscription failed before it delivered anything: "+errWatchRefused.Error(),
				"Watch/DeliversChanges", "Watch/AnEmptyValueIsPresentRatherThanAbsent", "Watch/DeliversDeletions",
				"Watch/PrefixFilter"),
		},
		{
			name: "WatchFailsAtTheFirstChange", defect: "ends a subscription with an error at its first real change",
			groups: []string{"Watch"},
			build:  storeOf(func(b broken) watchFailsAtTheFirstChange { return watchFailsAtTheFirstChange{b} }),
			fails: append(sayAll("the subscription failed before an event arrived: "+errWatchRefused.Error(),
				"Watch/DeliversChanges", "Watch/AnEmptyValueIsPresentRatherThanAbsent", "Watch/PrefixFilter"),
				failure{"Watch/DeliversDeletions", "the subscription failed before a deletion arrived: " + errWatchRefused.Error()},
			),
		},
		{
			name: "WatchEndsAtTheFirstChange", defect: "ends a subscription without an error at its first real change",
			groups: []string{"Watch"},
			build:  storeOf(func(b broken) watchEndsAtTheFirstChange { return watchEndsAtTheFirstChange{b} }),
			fails: append(sayAll("the subscription ended before an event arrived",
				"Watch/DeliversChanges", "Watch/AnEmptyValueIsPresentRatherThanAbsent", "Watch/PrefixFilter"),
				failure{"Watch/DeliversDeletions", "the subscription ended before a deletion arrived"},
			),
		},
		{
			name: "WatchCallsEverythingADelete", defect: "announces every change as a deletion",
			groups: []string{"Watch"},
			build:  storeOf(func(b broken) watchCallsEverythingADelete { return watchCallsEverythingADelete{b} }),
			fails: sayAll("the first event was delete, want a put",
				"Watch/DeliversChanges", "Watch/AnEmptyValueIsPresentRatherThanAbsent"),
		},
		{
			name: "WatchIgnoresThePrefix", defect: "delivers every change whatever prefix was asked for",
			groups: []string{"Watch"},
			build:  storeOf(func(b broken) watchIgnoresThePrefix { return watchIgnoresThePrefix{b} }),
			fails:  []failure{{"Watch/PrefixFilter", `the filter let through "ignored:1"`}},
		},
		{
			name: "BoundIgnored", defect: "publishes an entry bound and admits everything",
			groups: []string{"MaxEntries"}, options: boundedBy(boundIgnored),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: append(sayAll("created an entry in a store already holding its bound of 128",
				"MaxEntries/EveryDoor/Set", "MaxEntries/EveryDoor/Create", "MaxEntries/EveryDoor/Swap",
				"MaxEntries/EveryDoor/Increment", "MaxEntries/EveryDoor/SetMany", "MaxEntries/EveryDoor/AtomicSetMany"),
				failure{"MaxEntries/Refuses", "the write past the bound returned <nil>, want ErrCapacity"},
				failure{"MaxEntries/Refuses", "the store holds 129 entries against a published bound of 128"},
				failure{"MaxEntries/Refuses", "the store holds 129 entries after being offered one more than its bound of 128"},
				failure{"MaxEntries/RacingWriters", "with writers racing each other the store settled at 4096 entries against a published bound of 128"},
			),
		},
		{
			name: "BoundOnSetOnly", defect: "keeps its entry bound on Set and nowhere else",
			groups: []string{"MaxEntries"}, options: boundedBy(boundOnSetOnly),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: sayAll("created an entry in a store already holding its bound of 128",
				"MaxEntries/EveryDoor/Create", "MaxEntries/EveryDoor/Swap", "MaxEntries/EveryDoor/Increment",
				"MaxEntries/EveryDoor/SetMany", "MaxEntries/EveryDoor/AtomicSetMany"),
		},
		{
			name: "BoundWrongError", defect: "refuses a write past its bound with an error of its own",
			groups: []string{"MaxEntries"}, options: boundedBy(boundWrongError),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: []failure{
				{"MaxEntries/Refuses", "the write past the bound returned " + write + ", want ErrCapacity"},
				{"MaxEntries/EveryDoor/Set", "Set returned " + write + " past the bound, want ErrCapacity"},
			},
		},
		{
			name: "BoundOneShort", defect: "refuses a write when it holds one entry fewer than its bound",
			groups: []string{"MaxEntries"}, options: boundedBy(boundOneShort),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: []failure{
				{"MaxEntries/Refuses", "filling the store to its bound of 128 failed at entry 127: iqkvs: capacity exceeded"},
				{"MaxEntries/EveryDoor/Set", "filling the store to its bound failed at entry 127: iqkvs: capacity exceeded"},
				{"MaxEntries/RacingWriters", "with writers racing each other the store was holding 127 entries and then took 0 more before refusing, want 1"},
				{"MaxEntries/RacingWriters", "with writers racing each other the store settled at 127 entries after being filled, want its bound of 128"},
			},
		},
		{
			name: "BoundByEvicting", defect: "says it does not evict and keeps its bound by evicting",
			groups: []string{"MaxEntries"}, options: boundedBy(boundByEvicting),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: []failure{
				{"MaxEntries/Refuses", "the write past the bound returned <nil>, want ErrCapacity"},
				{"MaxEntries/Refuses", "the first entry is gone, so the store discarded rather than refused"},
			},
		},
		{
			name: "OverwritesFail", defect: "refuses a Set or SetTTL to a key that is already there",
			groups: []string{"Core", "TTL", "Version", "ValueCAS"},
			build:  storeOf(func(b broken) overwritesFail { return overwritesFail{b} }),
			fails: sayAll(write, "Core/Overwrite", "TTL/PersistentWriteClearsAnExpiry",
				"TTL/ExpiryReplacesTheValueAndTheExpiry", "Version/VersionsChangeWithTheValue",
				"Version/CompareAndDelete", "ValueCAS"),
		},
		{
			name: "DeletesFail", defect: "refuses every Delete of a key that is there",
			groups: []string{"Core", "Exists"},
			build:  storeOf(func(b broken) deletesFail { return deletesFail{b} }),
			fails:  sayAll(write, "Core/DeleteIsIdempotent", "Exists"),
		},
		{
			name: "LenPrefixIsStale", defect: "counts a prefix once and gives that count from then on",
			groups: []string{"PrefixLen"},
			build: storeOf(func(b broken) lenPrefixStale {
				return lenPrefixStale{broken: b, counted: map[string]int64{}}
			}),
			fails: []failure{{"PrefixLen", "after deleting the prefix, LenPrefix = 2"}},
		},
		{
			name: "LenPrefixIsNegative", defect: "claims no exact count and answers a prefix count with -2",
			groups: []string{"PrefixLen"},
			build:  storeOf(func(b broken) lenPrefixNegative { return lenPrefixNegative{lenPrefixUnknown{b}} }),
			fails: []failure{{
				"PrefixLen",
				`LenPrefix("p/") = -2, which is neither a count nor the -1 that says the count is unknown`,
			}},
		},
		{
			name: "BoundCountsOverwrites", defect: "refuses an overwrite once it holds its bound",
			groups: []string{"MaxEntries"}, options: boundedBy(boundCountsOverwrites),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: []failure{{
				"MaxEntries/Refuses",
				"overwriting an entry the store already holds, at the bound, returned iqkvs: capacity exceeded",
			}},
		},
		{
			name: "BoundNeverFreesAPlace", defect: "never gives out a place a delete freed",
			groups: []string{"MaxEntries"}, options: boundedBy(boundNeverFreesAPlace),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: []failure{{"MaxEntries/Refuses", "writing after a delete freed a place returned iqkvs: capacity exceeded"}},
		},
		{
			name: "EvictingStoreRefuses", defect: "says it may evict and keeps its bound by refusing",
			groups: []string{"MaxEntries"}, options: boundedBy(boundEvictsAndRefuses),
			build: storeOf(func(b broken) mayEvict { return mayEvict{b} }),
			fails: []failure{
				{"MaxEntries/Refuses", "a store that says it may evict refused a write with iqkvs: capacity exceeded"},
				{"MaxEntries/RacingWriters", "with writers racing each other a store that may evict refused every one of the 512 keys"},
			},
		},
	}
}
