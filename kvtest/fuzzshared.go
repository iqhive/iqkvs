package kvtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// NamedFactory is one store a differential run drives, with the name its
// failures are reported under.
type NamedFactory struct {
	// Name is how this store appears in a failure, which is the only way a
	// reader of a differential failure knows which store was wrong.
	Name string
	// New builds the store. The clock is the run's, so that a program which
	// advances time advances it for every store in the run.
	New func(tb testing.TB, clock ClockControl) iqkvs.Store

	// IgnoresTheClock says that this store keeps time itself and cannot be
	// driven by the run's clock, which is true of every store whose expiry is
	// kept by a server on the other side of a socket.
	//
	// One such arm changes the whole run rather than only itself: the program
	// is one program, so an expiry the model applies when the clock advances
	// and the store does not is a divergence the harness created. The run
	// therefore stops asking every arm for expiries and stops advancing time,
	// and what it still compares is everything that does not depend on when.
	// Saying so here, per arm, is what lets a reader of a failure know which
	// comparisons the run was making.
	IgnoresTheClock bool
}

// FuzzDifferential runs one program against several stores at once.
//
// the validation requirements asks for this target across the engines, the fake, the file
// driver and the remote drivers, and it is shared rather than per driver
// because the question it asks is not about any one of them: it is whether two
// stores answer the same program the same way.
//
// Two things make the comparison mean something, and both were missing from the
// first version of this. The program is decoded once and the same decoded steps
// are given to every arm, restricted to the operations every arm can perform,
// because a program interpreted per store gives two stores different work and
// the difference that follows looks exactly like a defect. And the arms are
// compared with each other in every pair rather than each against the first,
// because a divergence between the second and the third is a divergence.
func FuzzDifferential(f *testing.F, stores ...NamedFactory) {
	if len(stores) < 2 {
		f.Fatal("a differential run needs at least two stores, or it is an ordinary model check")
	}
	for _, seed := range differentialSeeds() {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, program []byte) {
		type arm struct {
			name     string
			store    iqkvs.Store
			clock    *Clock
			model    *Model
			contract Contract
		}

		arms := make([]arm, 0, len(stores))
		opened := make([]iqkvs.Store, 0, len(stores))
		for _, s := range stores {
			// One clock per arm, shared by that arm's store and its model, so
			// that advancing time moves the store and the oracle it is held to
			// together.
			clock := NewClock()
			store := s.New(t, clock)
			defer closeStore(t, store)
			model := NewModel(clock)
			defer func() { _ = model.Close() }()
			arms = append(arms, arm{
				name:     s.Name,
				store:    store,
				clock:    clock,
				model:    model,
				contract: ContractOf(iqkvs.Inspect(store)),
			})
			opened = append(opened, store)
		}

		support := supportedByEveryStore(opened)
		for _, s := range stores {
			if s.IgnoresTheClock {
				// Expiry is not compared at all in such a run, rather than
				// compared and forgiven: a store keeping its own time and a
				// model keeping the run's disagree about when a key goes, and
				// a comparison whose failures are permitted is one somebody
				// eventually deletes.
				support.ttl = false
				support.clockDriven = false
			}
		}
		steps := decodeDifferentialProgram(program)

		for _, a := range arms {
			// Each arm is driven against its own model as well, because the
			// model localises a divergence to the store that caused it and the
			// cross comparison says only that two of them differ.
			t.Run(a.name, func(t *testing.T) {
				runDifferentialProgram(t, steps, a.store, a.model, a.clock, support)
			})
		}

		ctx := testutil.CleanupContext(t)
		observed := make([]differentialObservation, len(arms))
		for i, a := range arms {
			o, err := observeStore(ctx, a.store, support)
			if err != nil {
				t.Fatalf("%s: reading the store after the program: %v", a.name, err)
			}
			observed[i] = o
		}

		for i := range arms {
			for j := i + 1; j < len(arms); j++ {
				if arms[i].contract.MayEvict || arms[j].contract.MayEvict {
					// A store that discards on its own may legitimately differ,
					// and the difference is not a defect in either of them.
					continue
				}
				if diff := compareObservations(observed[i], observed[j]); diff != "" {
					t.Fatalf("after the same program %s and %s disagree: %s", arms[i].name, arms[j].name, diff)
				}
			}
		}
	})
}

// differentialSeeds are starting points in this target's own encoding.
//
// The shared seeds of the model targets are written in a different encoding, so
// feeding them here would produce a handful of steps rather than a program:
// four bytes make one step, and a seed of five bytes makes one.
func differentialSeeds() [][]byte {
	step := func(op, key, first, second byte) []byte { return []byte{op, key, first, second} }
	join := func(steps ...[]byte) []byte {
		var out []byte
		for _, s := range steps {
			out = append(out, s...)
		}
		return out
	}
	return [][]byte{
		{},
		join(step(diffSet, 0, 4, 0), step(diffGet, 0, 0, 0)),
		join(step(diffSet, 1, 4, 0), step(diffDelete, 1, 0, 0), step(diffGet, 1, 0, 0)),
		join(step(diffSetTTL, 2, 1, 0), step(diffAdvance, 0, 0, 4), step(diffGet, 2, 0, 0)),
		join(step(diffCreate, 3, 2, 0), step(diffCreate, 3, 3, 0), step(diffGet, 3, 0, 0)),
		join(step(diffIncrement, 0, 131, 0), step(diffIncrement, 0, 131, 0), step(diffGet, 0, 0, 0)),
		join(step(diffSet, 1, 4, 0), step(diffSwap, 1, 3, 0), step(diffExists, 1, 0, 0)),
		join(step(diffSet, 0, 4, 0), step(diffSet, 1, 4, 0), step(diffDeleteMany, 0, 0, 1), step(diffGet, 1, 0, 0)),
		join(step(diffSetTTL, 0, 1, 0), step(diffReplace, 0, 2, 0), step(diffAdvance, 0, 0, 8), step(diffExists, 0, 0, 0)),
	}
}

// The operations a differential program is made of.
//
// They are the ones every store in this repository can perform, so that
// restricting a run to the operations its arms share leaves a program that does
// something rather than a program of reads.
const (
	diffGet = iota
	diffSet
	diffDelete
	diffSetTTL
	diffExists
	diffCreate
	diffReplace
	diffIncrement
	diffSwap
	diffDeleteMany
	diffAdvance
	diffOpCount
)

// differentialStep is one operation, decoded.
//
// Every field is decoded whether or not the operation uses it, because the
// decoding must not depend on what the operation turns out to be: that is the
// property which makes the same bytes the same program for every arm.
type differentialStep struct {
	op      int
	key     string
	value   []byte
	ttl     time.Duration
	delta   int64
	batch   []string
	advance time.Duration
}

// differentialKeys is the keyspace a differential program works in. It is tiny
// so that collisions, overwrites and deletions of the same key happen
// constantly rather than by luck.
func differentialKeys() []string { return []string{"a", "b", "c", "d"} }

// decodeDifferentialProgram turns the fuzzer's bytes into a program, once for
// the whole run.
//
// Each step consumes the same four bytes whatever it is, so a store that cannot
// perform one operation does not shift every later operation of its own run
// relative to another arm's.
func decodeDifferentialProgram(program []byte) []differentialStep {
	keys := differentialKeys()
	values := []string{"", "1", "2", "42", "value", strings.Repeat("x", 100)}

	const maxSteps = 200
	var steps []differentialStep
	for i := 0; i+3 < len(program) && len(steps) < maxSteps; i += 4 {
		op, key, first, second := program[i], program[i+1], program[i+2], program[i+3]
		steps = append(steps, differentialStep{
			op:    int(op) % diffOpCount,
			key:   keys[int(key)%len(keys)],
			value: []byte(values[int(first)%len(values)]),
			ttl:   time.Duration(1+int(first)%16) * time.Second,
			// A byte read as a signed value, so deltas are negative as often
			// as positive and decrementing is exercised too.
			delta:   int64(first) - 128,
			batch:   keys[:1+int(second)%len(keys)],
			advance: time.Duration(second) * time.Second,
		})
	}
	return steps
}

// differentialSupport is the set of optional operations every arm of a run can
// perform.
//
// A differential over stores with different capabilities has to choose between
// giving them different work and asking less of all of them. It asks less: the
// work a store can do that the others cannot is covered by that store's own
// run against the model, and a comparison of two stores that were asked
// different questions answers nothing.
type differentialSupport struct {
	ttl         bool
	exists      bool
	conditional bool
	counter     bool
	swap        bool
	batchWrite  bool
	exactLen    bool
	// clockDriven says that every arm's expiry follows the run's clock, so a
	// program may advance it. An arm that keeps its own time turns it off for
	// the whole run.
	clockDriven bool
}

// supportedByEveryStore returns what all of the stores can do.
func supportedByEveryStore(stores []iqkvs.Store) differentialSupport {
	support := differentialSupport{
		ttl: true, exists: true, conditional: true,
		counter: true, swap: true, batchWrite: true, exactLen: true,
		clockDriven: true,
	}
	for _, store := range stores {
		f := iqkvs.FeaturesOf(store)
		d := iqkvs.Inspect(store)
		_, ok := f.TTLWriter()
		support.ttl = support.ttl && ok
		_, ok = f.Exister()
		support.exists = support.exists && ok
		_, ok = f.ConditionalWriter()
		support.conditional = support.conditional && ok
		_, ok = f.Counter()
		support.counter = support.counter && ok
		_, ok = f.Swapper()
		support.swap = support.swap && ok
		_, ok = f.BatchWriter()
		support.batchWrite = support.batchWrite && ok
		_, ok = f.Sizer()
		support.exactLen = support.exactLen && ok && d.Capabilities.Has(iqkvs.CapExactLen)
	}
	return support
}

// runDifferentialProgram drives one arm through the decoded program and holds
// it to the reference model as it goes.
func runDifferentialProgram(t *testing.T, steps []differentialStep, store iqkvs.Store, model *Model, clock *Clock, support differentialSupport) {
	t.Helper()

	ctx := testutil.CleanupContext(t)
	f := iqkvs.FeaturesOf(store)
	keys := differentialKeys()

	ttlWriter, hasTTL := f.TTLWriter()
	exister, hasExists := f.Exister()
	conditional, hasConditional := f.ConditionalWriter()
	counter, hasCounter := f.Counter()
	swapper, hasSwap := f.Swapper()
	batchWriter, hasBatchWrite := f.BatchWriter()
	// The support set was computed from these stores, so one that cannot do
	// what the set says every arm can is a defect in this harness rather than
	// in the store, and it is better said than dereferenced.
	if (support.ttl && !hasTTL) || (support.exists && !hasExists) ||
		(support.conditional && !hasConditional) || (support.counter && !hasCounter) ||
		(support.swap && !hasSwap) || (support.batchWrite && !hasBatchWrite) {
		t.Fatal("the shared support set names an operation this store does not implement")
	}

	for _, step := range steps {
		switch step.op {
		case diffGet:
			compareGet(ctx, t, store, model, step.key)

		case diffSet:
			compareErrors(t, "Set",
				store.Set(ctx, step.key, step.value),
				model.Set(ctx, step.key, step.value))

		case diffDelete:
			compareErrors(t, "Delete", store.Delete(ctx, step.key), model.Delete(ctx, step.key))

		case diffSetTTL:
			if !support.ttl {
				continue
			}
			compareErrors(t, "SetTTL",
				ttlWriter.SetTTL(ctx, step.key, step.value, step.ttl),
				model.SetTTL(ctx, step.key, step.value, step.ttl))

		case diffExists:
			if !support.exists {
				continue
			}
			got, gotErr := exister.Exists(ctx, step.key)
			want, wantErr := model.Exists(ctx, step.key)
			compareErrors(t, "Exists", gotErr, wantErr)
			if gotErr == nil && wantErr == nil && got != want {
				t.Fatalf("Exists(%q) = %v, the model says %v", step.key, got, want)
			}

		case diffCreate, diffReplace:
			if !support.conditional {
				continue
			}
			var got, want bool
			var gotErr, wantErr error
			switch step.op {
			case diffCreate:
				got, gotErr = conditional.Create(ctx, step.key, step.value, iqkvs.WriteOptions{})
				want, wantErr = model.Create(ctx, step.key, step.value, iqkvs.WriteOptions{})
			default:
				got, gotErr = conditional.Replace(ctx, step.key, step.value, iqkvs.WriteOptions{})
				want, wantErr = model.Replace(ctx, step.key, step.value, iqkvs.WriteOptions{})
			}
			compareErrors(t, "conditional write", gotErr, wantErr)
			if gotErr == nil && wantErr == nil && got != want {
				t.Fatalf("a conditional write on %q returned %v, the model says %v", step.key, got, want)
			}

		case diffIncrement:
			if !support.counter {
				continue
			}
			got, gotErr := counter.Increment(ctx, step.key, step.delta, 0)
			want, wantErr := model.Increment(ctx, step.key, step.delta, 0)
			compareErrors(t, "Increment", gotErr, wantErr)
			if gotErr == nil && wantErr == nil && got != want {
				t.Fatalf("Increment(%q, %d) = %d, the model says %d", step.key, step.delta, got, want)
			}

		case diffSwap:
			if !support.swap {
				continue
			}
			gotPrev, gotFound, gotErr := swapper.Swap(ctx, step.key, step.value, iqkvs.WriteOptions{})
			wantPrev, wantFound, wantErr := model.Swap(ctx, step.key, step.value, iqkvs.WriteOptions{})
			compareErrors(t, "Swap", gotErr, wantErr)
			if gotErr == nil && wantErr == nil {
				if gotFound != wantFound || string(gotPrev) != string(wantPrev) {
					t.Fatalf("Swap(%q) returned (%q, %v), the model says (%q, %v)",
						step.key, gotPrev, gotFound, wantPrev, wantFound)
				}
			}

		case diffDeleteMany:
			if !support.batchWrite {
				continue
			}
			compareErrors(t, "DeleteMany",
				batchWriter.DeleteMany(ctx, step.batch),
				model.DeleteMany(ctx, step.batch))

		case diffAdvance:
			if !support.clockDriven {
				// An arm of this run keeps its own time, so advancing the
				// run's clock would move that arm's model and not that arm.
				continue
			}
			// Advancing this arm's clock moves its store and its model
			// together, and every arm is advanced by the same amounts in the
			// same order, so expiry is compared rather than raced.
			clock.Advance(step.advance)
		}

		for _, k := range keys {
			compareGet(ctx, t, store, model, k)
		}
	}
}

// differentialObservation is everything a differential compares between two
// arms once the program has run.
type differentialObservation struct {
	// values is what Get returned for each key, rendered so that a missing
	// key and an empty value are different strings.
	values map[string]string
	// exists is what Exists returned, where every arm has one.
	exists map[string]bool
	// length is the number of entries, where every arm reports an exact one.
	length int64
	// counted says whether length was read at all.
	counted bool
}

// observeStore reads the surfaces a differential compares.
//
// Enumeration is deliberately not among them. Two of the stores this runs over
// publish a scan that may miss a key, so a difference between two arms'
// enumerations would be permitted by the contract rather than a defect, and a
// comparison whose failures are permitted is one somebody eventually deletes.
// Bytes is left out for the same kind of reason: a store that writes an
// envelope round each value legitimately holds more bytes than one that does
// not.
func observeStore(ctx context.Context, store iqkvs.Store, support differentialSupport) (differentialObservation, error) {
	o := differentialObservation{
		values: map[string]string{},
		exists: map[string]bool{},
	}
	f := iqkvs.FeaturesOf(store)

	exister, hasExists := f.Exister()
	sizer, hasSizer := f.Sizer()

	for _, key := range differentialKeys() {
		value, found, err := store.Get(ctx, key)
		if err != nil {
			return o, fmt.Errorf("reading %q: %w", key, err)
		}
		switch {
		case found:
			o.values[key] = "present " + string(value)
		default:
			o.values[key] = "absent"
		}
		if support.exists && hasExists {
			present, err := exister.Exists(ctx, key)
			if err != nil {
				return o, fmt.Errorf("asking whether %q exists: %w", key, err)
			}
			o.exists[key] = present
		}
	}

	if support.exactLen && hasSizer {
		length, err := sizer.Len(ctx)
		if err != nil {
			return o, fmt.Errorf("counting the entries: %w", err)
		}
		o.length, o.counted = length, true
	}
	return o, nil
}

// compareObservations returns the first way two arms disagree, or the empty
// string when they agree.
//
// It returns the difference rather than failing a test so that a test can drive
// it with a store that is deliberately wrong and see that it says so, which is
// the only way to know a comparison still fires.
func compareObservations(first, second differentialObservation) string {
	for _, key := range differentialKeys() {
		if first.values[key] != second.values[key] {
			return fmt.Sprintf("%q is %s in one and %s in the other", key, first.values[key], second.values[key])
		}
		a, inFirst := first.exists[key]
		b, inSecond := second.exists[key]
		if inFirst && inSecond && a != b {
			return fmt.Sprintf("Exists(%q) is %v in one and %v in the other", key, a, b)
		}
	}
	if first.counted && second.counted && first.length != second.length {
		return fmt.Sprintf("one holds %d entries and the other holds %d", first.length, second.length)
	}
	return ""
}

// ErrorMapping is a driver's seam between a native failure and this library's
// error model.
//
// Every driver has one, every driver's is different, and the error-classification contract's rules are
// the same for all of them, so the harness that drives it is shared even though
// the target that instantiates it is the driver's own. The rules it enforces
// are the ones a reader of an error depends on: the native error survives for
// errors.As, a context failure still answers errors.Is, a validation failure is
// never retryable, a failure that was never sent is never ambiguous, and no
// message carries a key or a value.
type ErrorMapping struct {
	// Driver is the name the driver writes into its errors.
	Driver string

	// Map turns a native failure into the error a caller sees. It is given
	// whether the request reached the backend, because that is what decides
	// whether a write is ambiguous, and the key and value so that a driver
	// which quotes them is caught.
	Map func(op iqkvs.Operation, key string, value []byte, native error, sent bool) error

	// Natives are the native failures to feed it. Leaving it empty uses a set
	// of failures every network client produces.
	Natives []error
}

// DefaultNativeErrors returns failures a remote client produces, for a driver
// that has no list of its own yet.
func DefaultNativeErrors() []error {
	return []error{
		context.Canceled,
		context.DeadlineExceeded,
		io.EOF,
		io.ErrUnexpectedEOF,
		// net.ErrClosed belongs here by meaning and not by import: naming it
		// would pull the whole net package, and its resolver, into every
		// consumer of kvtest including one that uses the memory engines alone.
		// A remote driver supplies its own list, where the real sentinel costs
		// that driver nothing because it already imports net.
		errors.New("use of closed network connection"),
		os.ErrDeadlineExceeded,
		errors.New("backend: connection reset by peer"),
		errors.New("backend: NOAUTH authentication required"),
	}
}

// FuzzErrorMapping drives a driver's error mapping against the error-classification contract's rules.
//
// The fuzzer chooses the operation, the native failure, whether the request was
// sent, and a key and value drawn from a pool that includes the shapes a naive
// driver interpolates into a message.
func FuzzErrorMapping(f *testing.F, m ErrorMapping) {
	if m.Map == nil {
		f.Fatal("an error-mapping run needs the driver's mapping function")
	}
	natives := m.Natives
	if len(natives) == 0 {
		natives = DefaultNativeErrors()
	}

	f.Add([]byte{0, 0, 0, 0})
	f.Add([]byte{1, 2, 1, 3})
	f.Add([]byte{3, 5, 0, 1})

	f.Fuzz(func(t *testing.T, program []byte) {
		at := func(i int) byte {
			if i >= len(program) {
				return 0
			}
			return program[i]
		}

		operations := []iqkvs.Operation{iqkvs.OpGet, iqkvs.OpSet, iqkvs.OpDelete, iqkvs.OpIncrement}
		// The keys and values are long and distinctive on purpose. A one-byte
		// key cannot be looked for in an error message, because every message
		// contains most single bytes somewhere: the first version of this
		// harness reported a leak of the key "k" from the word "unavailable".
		keys := []string{
			"",
			"kvtest-plain-key",
			"kvtest key with spaces",
			"kvtest-key\x00with\x00nul",
			strings.Repeat("kvtest-long-key", 20),
		}
		values := [][]byte{
			nil,
			[]byte("kvtest-plain-value"),
			[]byte("kvtest value with spaces"),
			[]byte("kvtest-\xff\xfe-binary-value"),
		}

		op := operations[int(at(0))%len(operations)]
		native := natives[int(at(1))%len(natives)]
		key := keys[int(at(2))%len(keys)]
		value := values[int(at(3))%len(values)]
		sent := at(4)%2 == 1

		err := m.Map(op, key, value, native, sent)
		if native == nil {
			if err != nil {
				t.Fatalf("a mapping of no failure produced %v", err)
			}
			return
		}
		if err == nil {
			t.Fatalf("the mapping swallowed the native failure %v", native)
		}

		if !errors.Is(err, native) {
			t.Errorf("the mapped error does not reach the native failure %v, so errors.As cannot either", native)
		}
		var opErr *iqkvs.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("the mapped error is not an *OpError, so a caller cannot classify it: %v", err)
		}
		if opErr.Operation != op {
			t.Errorf("the mapped error names operation %v and the failure was on %v", opErr.Operation, op)
		}
		if opErr.Driver == "" {
			t.Error("the mapped error names no driver")
		}
		if errors.Is(native, context.Canceled) && !errors.Is(err, context.Canceled) {
			t.Error("a cancelled context did not survive the mapping, so errors.Is fails for the caller")
		}
		if errors.Is(native, context.DeadlineExceeded) && !errors.Is(err, context.DeadlineExceeded) {
			t.Error("an expired deadline did not survive the mapping")
		}
		if errors.Is(err, iqkvs.ErrInvalidArgument) && iqkvs.IsRetryable(err) {
			t.Error("a validation failure was marked retryable, and a caller will retry a typo for ever")
		}
		if !sent && iqkvs.IsAmbiguous(err) {
			t.Error("a failure that never reached the backend was classified as ambiguous, which forbids a retry that is safe")
		}

		text := err.Error()
		if key != "" && strings.Contains(text, key) {
			t.Errorf("the error message contains the key: %q", text)
		}
		if len(value) > 0 && strings.Contains(text, string(value)) {
			t.Errorf("the error message contains the value: %q", text)
		}
	})
}
