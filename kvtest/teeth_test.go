package kvtest_test

import (
	"context"
	"errors"
	"iter"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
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
