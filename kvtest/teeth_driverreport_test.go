package kvtest_test

import (
	"context"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// The driver report's checks are held the way the suite's are in
// [TestTheSuiteFailsEachDefectWhereItIsChecked]: each case is a store broken
// in one way, or a subject the report must refuse, the report is run over it
// in a child restricted to the checks the case is about, and each check named
// must fail with the message the defect should produce. Where a check reports
// the step that changed something, a case may also name messages that must
// not appear, so that a defect in one step is never laid at another's door.
// Every driver's report passes, so a check that could not fail would go
// unnoticed without cases like these.
func TestTheReportFailsEachDefectWhereItIsChecked(t *testing.T) {
	if os.Getenv(notesGTeethEnv) != "" {
		t.Skip("running as the child")
	}
	for _, c := range notesGTeethCases() {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			run := "^TestDriverReportTeethChild$"
			if c.run != "" {
				run += "/" + c.run
			}
			what := "a store that " + c.defect
			if c.subject != nil {
				what = "a subject that " + c.defect
			}
			failed := requireFailures(t, notesGTeethEnv, c.name, run, "the report", what, "TestDriverReportTeethChild/", c.fails)
			for _, f := range c.notSaid {
				if said := failed["TestDriverReportTeethChild/"+f.test]; strings.Contains(said, f.says) {
					t.Errorf("the report said %q in %s over %s, which is not where the defect is; it said:\n%s",
						f.says, f.test, what, said)
				}
			}
		})
	}
}

// TestDriverReportTeethChild is the child: the report over one of the subjects
// below.
func TestDriverReportTeethChild(t *testing.T) {
	name := os.Getenv(notesGTeethEnv)
	if name == "" {
		t.Skip("run by TestTheReportFailsEachDefectWhereItIsChecked")
	}
	cases := notesGTeethCases()
	i := slices.IndexFunc(cases, func(c notesGTeethCase) bool { return c.name == name })
	if i < 0 {
		t.Fatalf("no subject is called %q", name)
	}
	c := cases[i]
	clock := kvtest.NewClock()
	s := kvtest.Subject{
		Name: "kvtest",
		Tier: kvtest.TierUnstated,
		Factory: func(testing.TB) iqkvs.Store {
			return c.build(kvtest.NewModel(clock))
		},
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
	}
	if c.subject != nil {
		c.subject(t, &s)
	}
	kvtest.DriverReport(t, s)
}

const notesGTeethEnv = "IQKVS_KVTEST_NOTESG_TEETH"

// notesGTeethCase is one broken subject and the failures the report must
// give over it.
type notesGTeethCase struct {
	name   string
	defect string
	// run is the selection below the child, "" for every check.
	run   string
	build func(*kvtest.Model) iqkvs.Store
	// subject changes the subject the child builds, where the defect is in
	// the subject rather than in the store.
	subject func(tb testing.TB, s *kvtest.Subject)
	fails   []failure
	// notSaid are messages the report must not give over this store, each
	// under the test it names.
	notSaid []failure
}

func notesGTeethCases() []notesGTeethCase {
	write, read := errWriteRefused.Error(), errReadRefused.Error()
	const (
		afterWrite = "the descriptor changed after a write: Limits changed"
		afterPing  = "Ping changed the descriptor, which section 4 forbids: Limits changed"
		afterClose = "the descriptor changed after Close, so something in it depends on a live backend: Limits changed"
	)
	following := func(steps followed) func(*kvtest.Model) iqkvs.Store {
		return storeOf(func(b broken) followsTheBackend {
			return followsTheBackend{broken: b, served: new(atomic.Int64), steps: steps}
		})
	}
	changingOnCall := func(n int64) func(*kvtest.Model) iqkvs.Store {
		return storeOf(func(b broken) changesOnCall { return changesOnCall{b, new(atomic.Int64), n} })
	}
	byItself := []failure{{"Item06/DescriptorIsConstantAndPerformsNoIO", "two calls to Descriptor disagreed: Limits changed"}}
	notAStep := []failure{
		{"Item06/DescriptorIsConstantAndPerformsNoIO", afterWrite},
		{"Item06/DescriptorIsConstantAndPerformsNoIO", afterPing},
		{"Item06/DescriptorIsConstantAndPerformsNoIO", afterClose},
	}
	return []notesGTeethCase{
		{
			name:   "IgnoresItsContext",
			defect: "reads, writes, deletes and enumerates through Get, Set, Delete, Scan and Keys whatever its context says",
			run:    "^Item02$",
			build:  storeOf(func(b broken) ignoresItsContext { return ignoresItsContext{b} }),
			fails: []failure{
				{"Item02/Cancellation/Get", "the operation succeeded with a context that was cancelled before the call"},
				{"Item02/Cancellation/Set", "the operation succeeded with a context that was cancelled before the call"},
				{"Item02/Cancellation/Scan", "the enumeration yielded 1 entries although its context was cancelled before it started"},
				{"Item02/Cancellation/Keys", "the enumeration yielded 1 entries although its context was cancelled before it started"},
				{"Item02/Deadline/Delete", "the operation succeeded with a deadline that had already passed"},
				{"Item02/Deadline/Scan", "the enumeration yielded 1 entries although its deadline had passed"},
				{"Item02/CancelledBeforeStartSendsNothing", "a write whose context was cancelled before the call was performed anyway"},
				{"Item02/CancelledBeforeStartSendsNothing", "a delete whose context was cancelled before the call was performed anyway"},
			},
		},
		{
			name: "ContextErrorsLoseTheirCause", defect: "reports its errors as text that wraps nothing",
			run:   "^Item02$",
			build: storeOf(func(b broken) losesTheCause { return losesTheCause{b} }),
			fails: []failure{
				{"Item02/Cancellation/Get", "the operation failed with teeth: context canceled, which does not wrap context.Canceled"},
				{"Item02/Cancellation/Scan", "the cancelled enumeration failed with teeth: context canceled, which does not wrap context.Canceled"},
				{"Item02/Deadline/Set", "the operation failed with teeth: context deadline exceeded, which does not wrap context.DeadlineExceeded"},
				{"Item02/Deadline/Keys", "the enumeration failed with teeth: context deadline exceeded, which does not wrap context.DeadlineExceeded"},
			},
		},
		{
			name: "CloseFails", defect: "fails every Close",
			run:   "^Item03$",
			build: storeOf(func(b broken) closeFails { return closeFails{b} }),
			fails: []failure{
				{"Item03/CloseTwice", "the first Close failed: teeth: the connection could not be released"},
				{"Item03/CloseConcurrently", "concurrent Close number 0 returned teeth: the connection could not be released"},
				{"Item03/CloseWithOperationsInFlight", "Close with operations in flight returned teeth: the connection could not be released"},
			},
		},
		{
			name: "SecondCloseFails", defect: "fails a Close after the first",
			run: "^Item03$/^CloseTwice$",
			build: storeOf(func(b broken) secondCloseFails {
				return secondCloseFails{broken: b, closes: new(atomic.Int32)}
			}),
			fails: []failure{{"Item03/CloseTwice", "the second Close returned teeth: the pool is already closed, so Close is not idempotent"}},
		},
		{
			name: "MissIsAnError", defect: "reports a miss as an error",
			run:   "^Item05$/^MissIsNeverAnOpError$",
			build: storeOf(func(b broken) readsFail { return readsFail{b} }),
			fails: []failure{{"Item05/MissIsNeverAnOpError", "reading an absent key failed with " + read + "; a miss is not an error"}},
		},
		{
			name: "AbsentKeysArePresent", defect: "reports a key nobody wrote as present, through Get and through Exists",
			run:   "^Item05$/^MissIsNeverAnOpError$",
			build: storeOf(func(b broken) absentIsPresent { return absentIsPresent{phantomHit{b}} }),
			fails: []failure{
				{"Item05/MissIsNeverAnOpError", "an absent key was reported as present"},
				{"Item05/MissIsNeverAnOpError", "Exists reported an absent key as present"},
			},
		},
		{
			name: "ExistsFailsOnAMiss", defect: "reports asking whether an absent key exists as an error",
			run:   "^Item05$/^MissIsNeverAnOpError$",
			build: storeOf(func(b broken) existsFailsOnAMiss { return existsFailsOnAMiss{b} }),
			fails: []failure{{"Item05/MissIsNeverAnOpError", "Exists on an absent key failed with iqkvs: key not found; a miss is not an error"}},
		},
		{
			name: "CounterWritesFail", defect: "refuses every write through its interfaces",
			run:   "^Item05$/^CounterEncodingIsWhatTheDescriptorSays$",
			build: storeOf(func(b broken) writesFail { return writesFail{b} }),
			fails: []failure{{"Item05/CounterEncodingIsWhatTheDescriptorSays", "incrementing an absent counter: " + write}},
		},
		{
			name: "IncrementReturnsTheOld", defect: "returns a counter as it was before the addition",
			run:   "^Item05$/^CounterEncodingIsWhatTheDescriptorSays$",
			build: storeOf(func(b broken) incrementReturnsTheOld { return incrementReturnsTheOld{b} }),
			fails: []failure{{"Item05/CounterEncodingIsWhatTheDescriptorSays", "incrementing an absent counter by seven gave 0"}},
		},
		{
			name: "CounterStoredAsBinary", defect: "stores a counter as eight bytes and declares decimal text",
			run:   "^Item05$/^CounterEncodingIsWhatTheDescriptorSays$",
			build: storeOf(func(b broken) counterStoredAsBinary { return counterStoredAsBinary{b} }),
			fails: []failure{{
				"Item05/CounterEncodingIsWhatTheDescriptorSays",
				`the counter is stored as "\x00\x00\x00\x00\x00\x00\x00\a" and the descriptor declares the portable decimal encoding, which is "7"`,
			}},
		},
		{
			name: "NonIntegerIsReset", defect: "starts a counter again over a value that is not a number",
			run:   "^Item05$/^CounterEncodingIsWhatTheDescriptorSays$",
			build: storeOf(func(b broken) nonIntegerIsReset { return nonIntegerIsReset{b} }),
			fails: []failure{{
				"Item05/CounterEncodingIsWhatTheDescriptorSays",
				"incrementing a value that is not a number gave <nil> rather than ErrNotAnInteger",
			}},
		},
		{
			name: "OverflowWraps", defect: "lets a counter wrap around past the 64-bit maximum",
			run:   "^Item05$/^CounterEncodingIsWhatTheDescriptorSays$",
			build: storeOf(func(b broken) overflowWraps { return overflowWraps{b} }),
			fails: []failure{
				{"Item05/CounterEncodingIsWhatTheDescriptorSays", "incrementing past the end of the range gave <nil> rather than ErrOverflow"},
				{"Item05/CounterEncodingIsWhatTheDescriptorSays", `an overflow changed the stored value to "-9223372036854775808"`},
			},
		},
		{
			name: "ErrorsQuoteWhatTheyAreAbout", defect: "quotes the key and the value in its errors",
			run:   "^Item05$/^ErrorsCarryNoKeyOrValue$",
			build: storeOf(func(b broken) quotesItsInput { return quotesItsInput{b} }),
			fails: []failure{
				{"Item05/ErrorsCarryNoKeyOrValue", "an error message contains the key, where this reads <the key>"},
				{"Item05/ErrorsCarryNoKeyOrValue", "an error message contains the value, where this reads <the value>"},
			},
		},
		{
			name: "DescriptorChanges", defect: "names a different driver on every call to Descriptor",
			run:   "^Item06$/^DescriptorIsConstantAndPerformsNoIO$",
			build: storeOf(func(b broken) changingDescriptor { return changingDescriptor{b, new(atomic.Int64)} }),
			fails: []failure{{"Item06/DescriptorIsConstantAndPerformsNoIO", "two calls to Descriptor disagreed: Driver changed"}},
		},
		{
			name: "DescriptorFollowsTheBackend", defect: "changes its descriptor after a write, a Ping and a Close",
			run:   "^Item06$/^DescriptorIsConstantAndPerformsNoIO$",
			build: following(followsSet | followsPing | followsClose),
			fails: []failure{
				{"Item06/DescriptorIsConstantAndPerformsNoIO", afterWrite},
				{"Item06/DescriptorIsConstantAndPerformsNoIO", afterPing},
				{"Item06/DescriptorIsConstantAndPerformsNoIO", afterClose},
			},
		},
		{
			name: "DescriptorFollowsItsWrites", defect: "changes its descriptor after a write and after nothing else",
			run:   "^Item06$/^DescriptorIsConstantAndPerformsNoIO$",
			build: following(followsSet),
			fails: []failure{{"Item06/DescriptorIsConstantAndPerformsNoIO", afterWrite}},
			notSaid: []failure{
				{"Item06/DescriptorIsConstantAndPerformsNoIO", afterPing},
				{"Item06/DescriptorIsConstantAndPerformsNoIO", afterClose},
			},
		},
		{
			name: "DescriptorFollowsItsPings", defect: "changes its descriptor after a Ping and after nothing else",
			run:   "^Item06$/^DescriptorIsConstantAndPerformsNoIO$",
			build: following(followsPing),
			fails: []failure{{"Item06/DescriptorIsConstantAndPerformsNoIO", afterPing}},
			notSaid: []failure{
				{"Item06/DescriptorIsConstantAndPerformsNoIO", afterWrite},
				{"Item06/DescriptorIsConstantAndPerformsNoIO", afterClose},
			},
		},
		{
			name: "DescriptorSettlesAfterItsFirstCall", defect: "changes its descriptor between the first and second call and never again",
			run:     "^Item06$/^DescriptorIsConstantAndPerformsNoIO$",
			build:   storeOf(func(b broken) settlesOnce { return settlesOnce{b, new(atomic.Bool)} }),
			fails:   byItself,
			notSaid: notAStep,
		},
		// Item 6 reads the descriptor for the third, fifth and seventh time
		// with nothing done since the read before: just before the write, the
		// Ping and the Close.
		{
			name: "DescriptorChangesOnItsThirdCall", defect: "changes its descriptor on its third call to Descriptor and never again",
			run:   "^Item06$/^DescriptorIsConstantAndPerformsNoIO$",
			build: changingOnCall(3), fails: byItself, notSaid: notAStep,
		},
		{
			name: "DescriptorChangesOnItsFifthCall", defect: "changes its descriptor on its fifth call to Descriptor and never again",
			run:   "^Item06$/^DescriptorIsConstantAndPerformsNoIO$",
			build: changingOnCall(5), fails: byItself, notSaid: notAStep,
		},
		{
			name: "DescriptorChangesOnItsSeventhCall", defect: "changes its descriptor on its seventh call to Descriptor and never again",
			run:   "^Item06$/^DescriptorIsConstantAndPerformsNoIO$",
			build: changingOnCall(7), fails: byItself, notSaid: notAStep,
		},
		{
			name: "LimitsNotEnforced", defect: "publishes a key and a value limit and enforces neither",
			run:   "^Item07$",
			build: storeOf(func(b broken) limitsNotEnforced { return limitsNotEnforced{b} }),
			fails: []failure{
				{"Item07/PublishedLimitsAreEnforced", "a key one byte beyond the published limit gave <nil> rather than ErrKeyTooLarge"},
				{"Item07/PublishedLimitsAreEnforced", "a value one byte beyond the published limit gave <nil> rather than ErrValueTooLarge"},
			},
		},
		{
			name: "LimitRefusalsAreRetryable", defect: "refuses an oversized key or value as worth sending again",
			run:   "^Item07$",
			build: storeOf(func(b broken) retryableLimits { return retryableLimits{limitsNotEnforced{b}} }),
			fails: []failure{
				{"Item07/PublishedLimitsAreEnforced", "the refusal of an oversized key is marked retryable"},
				{"Item07/PublishedLimitsAreEnforced", "the refusal of an oversized value is marked retryable"},
			},
		},
		{
			name: "SubjectNamesAnotherDriver", defect: "is about a driver other than the one its store says it is",
			run:   "^Item06$/^DescriptorIsComplete$",
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			subject: func(_ testing.TB, s *kvtest.Subject) {
				s.Name = "another"
			},
			fails: []failure{{"", `the subject is about "another" and the store says it is "kvtest"`}},
		},
		{
			name: "EvidenceForNoItem", defect: "offers evidence for an item the driver report does not have",
			run:   "^Item06$/^DescriptorIsComplete$",
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			subject: func(_ testing.TB, s *kvtest.Subject) {
				s.Evidence = []kvtest.Evidence{{Item: 99, By: "a test that does not exist", Passed: true}}
			},
			fails: []failure{{"", "evidence names item 99, which the driver report does not have"}},
		},
		{
			name: "EvidenceThatFailed", defect: "offers evidence that did not pass",
			run:   "^Item06$/^DescriptorIsComplete$",
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			subject: func(_ testing.TB, s *kvtest.Subject) {
				s.Evidence = []kvtest.Evidence{{Item: 9, By: "TestSomething", Passed: false, Note: "run by hand"}}
			},
			fails: []failure{
				{"", "TestSomething (run by hand)"},
				{"", "the driver report has a failing item, so this driver is not done"},
			},
		},
		{
			name: "ReportPathUnwritable", defect: "asks for its report beneath a file, where no directory can be made",
			run:   "^Item06$/^DescriptorIsComplete$",
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			subject: func(tb testing.TB, s *kvtest.Subject) {
				file := filepath.Join(tb.TempDir(), "a-file")
				if err := os.WriteFile(file, nil, 0o600); err != nil {
					tb.Fatal(err)
				}
				s.ReportPath = filepath.Join(file, "report.txt")
			},
			fails: []failure{{"", "writing the report to "}},
		},
		{
			name: "NoFactory", defect: "gives the report no way to build a store",
			run:   "^Item06$/^DescriptorIsComplete$",
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			subject: func(_ testing.TB, s *kvtest.Subject) {
				s.Factory = nil
			},
			fails: []failure{{"", "the driver report needs a factory, because most of its checks need a store"}},
		},
	}
}

// ignoresItsContext reads, writes, deletes and enumerates through Get, Set,
// Delete, Scan and Keys whatever its context says, the way a driver that never
// passes the caller's context to its client does, and writes one entry of its
// own before it reads or enumerates, so that an enumeration has something to
// yield.
type ignoresItsContext struct{ broken }

func (s ignoresItsContext) seed() {
	_ = s.Model.Set(context.Background(), "seeded", []byte("v"))
}

func (s ignoresItsContext) Get(ctx context.Context, key string) ([]byte, bool, error) {
	s.seed()
	return s.Model.Get(context.WithoutCancel(ctx), key)
}

func (s ignoresItsContext) Set(ctx context.Context, key string, value []byte) error {
	return s.Model.Set(context.WithoutCancel(ctx), key, value)
}

func (s ignoresItsContext) Delete(ctx context.Context, key string) error {
	return s.Model.Delete(context.WithoutCancel(ctx), key)
}

func (s ignoresItsContext) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	s.seed()
	return s.Model.Scan(context.WithoutCancel(ctx), o)
}

func (s ignoresItsContext) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	s.seed()
	return s.Model.Keys(context.WithoutCancel(ctx), o)
}

// absentIsPresent reports a key nobody wrote as present through Exists too.
type absentIsPresent struct{ phantomHit }

func (s absentIsPresent) Exists(ctx context.Context, _ string) (bool, error) { return true, ctx.Err() }

// existsFailsOnAMiss reports asking whether an absent key exists as an error.
type existsFailsOnAMiss struct{ broken }

func (s existsFailsOnAMiss) Exists(ctx context.Context, key string) (bool, error) {
	found, err := s.Model.Exists(ctx, key)
	if err == nil && !found {
		return false, iqkvs.ErrNotFound
	}
	return found, err
}

// counterStoredAsBinary reads the report's counters back as the eight bytes of
// a big-endian integer, the way a store whose backend keeps counters natively
// in binary does, while its descriptor declares decimal text.
type counterStoredAsBinary struct{ broken }

func (s counterStoredAsBinary) Get(ctx context.Context, key string) ([]byte, bool, error) {
	v, found, err := s.Model.Get(ctx, key)
	if !found || !strings.HasPrefix(key, "driver-report/counter") {
		return v, found, err
	}
	var n int64
	if _, serr := fmt.Sscan(string(v), &n); serr != nil {
		return v, found, err
	}
	out := make([]byte, 8)
	for i := range out {
		out[7-i] = byte(n >> (8 * i))
	}
	return out, found, err
}

// quotesItsInput puts the key, and for a write the value, into the text of
// every error its Set and Get return, which the error-classification contract says an error must never
// carry.
type quotesItsInput struct{ broken }

func (s quotesItsInput) Set(ctx context.Context, key string, value []byte) error {
	if err := s.Model.Set(ctx, key, value); err != nil {
		return fmt.Errorf("teeth: writing %q to %q: %w", value, key, err)
	}
	return nil
}

func (s quotesItsInput) Get(ctx context.Context, key string) ([]byte, bool, error) {
	v, found, err := s.Model.Get(ctx, key)
	if err != nil {
		return nil, false, fmt.Errorf("teeth: reading %q: %w", key, err)
	}
	return v, found, nil
}

// changingDescriptor names a different driver on every call to Descriptor.
type changingDescriptor struct {
	broken
	calls *atomic.Int64
}

func (s changingDescriptor) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Driver = fmt.Sprintf("kvtest-%d", s.calls.Add(1))
	return d
}

// settlesOnce publishes an entry limit on its first call to Descriptor and
// none on every call after it.
type settlesOnce struct {
	broken
	called *atomic.Bool
}

func (s settlesOnce) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	if !s.called.Swap(true) {
		d.Limits.MaxEntries = 1 << 20
	}
	return d
}

// changesOnCall publishes no entry limit on its first from-1 calls to
// Descriptor and one on every call after them, whatever else is done to it.
type changesOnCall struct {
	broken
	calls *atomic.Int64
	from  int64
}

func (s changesOnCall) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	if s.calls.Add(1) >= s.from {
		d.Limits.MaxEntries = 1 << 20
	}
	return d
}

// followsTheBackend publishes an entry limit that grows by one with every Set,
// Ping and Close it serves of those steps names, so that its descriptor
// changes with each, the way a store that re-reads its limits from the backend
// does.
type followsTheBackend struct {
	broken
	served *atomic.Int64
	steps  followed
}

// followed is which of Set, Ping and Close change a followsTheBackend's
// descriptor.
type followed uint8

const (
	followsSet followed = 1 << iota
	followsPing
	followsClose
)

func (s followsTheBackend) serve(step followed) {
	if s.steps&step != 0 {
		s.served.Add(1)
	}
}

func (s followsTheBackend) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Limits.MaxEntries = 1<<20 + s.served.Load()
	return d
}

func (s followsTheBackend) Set(ctx context.Context, key string, value []byte) error {
	s.serve(followsSet)
	return s.Model.Set(ctx, key, value)
}

func (s followsTheBackend) Ping(ctx context.Context) error {
	s.serve(followsPing)
	return s.Model.Ping(ctx)
}

func (s followsTheBackend) Close() error {
	s.serve(followsClose)
	return s.Model.Close()
}

// limitsNotEnforced publishes a sixteen-byte key limit and a sixty-four-byte
// value limit and enforces neither.
type limitsNotEnforced struct{ broken }

func (s limitsNotEnforced) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Limits.MaxKeyBytes, d.Limits.MaxValueBytes = 16, 64
	return d
}

// retryableLimits refuses, through Set, a key or a value over the limits it
// publishes, and marks each refusal as one to send again after a pause; its
// other writes are the model's.
type retryableLimits struct{ limitsNotEnforced }

func (s retryableLimits) Set(ctx context.Context, key string, value []byte) error {
	d := s.Descriptor()
	var refused error
	switch {
	case len(key) > d.Limits.MaxKeyBytes:
		refused = iqkvs.ErrKeyTooLarge
	case len(value) > d.Limits.MaxValueBytes:
		refused = iqkvs.ErrValueTooLarge
	default:
		return s.Model.Set(ctx, key, value)
	}
	return &iqkvs.OpError{
		Operation: iqkvs.OpSet, Driver: "kvtest", Kind: iqkvs.KindInvalid,
		Retry: iqkvs.RetryBackoff, Err: refused,
	}
}
