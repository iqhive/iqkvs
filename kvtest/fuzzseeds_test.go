package kvtest

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// tracingModel is a model that also writes down every operation runProgram
// asks of the store under test other than a read, which runProgram makes
// after every step and so says nothing about which step ran.
type tracingModel struct {
	*Model
	ops []string
}

func (m *tracingModel) Set(ctx context.Context, key string, value []byte) error {
	m.ops = append(m.ops, "Set")
	return m.Model.Set(ctx, key, value)
}

func (m *tracingModel) Delete(ctx context.Context, key string) error {
	m.ops = append(m.ops, "Delete")
	return m.Model.Delete(ctx, key)
}

func (m *tracingModel) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	m.ops = append(m.ops, "SetTTL")
	return m.Model.SetTTL(ctx, key, value, ttl)
}

func (m *tracingModel) Exists(ctx context.Context, key string) (bool, error) {
	m.ops = append(m.ops, "Exists")
	return m.Model.Exists(ctx, key)
}

func (m *tracingModel) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	m.ops = append(m.ops, "Create")
	return m.Model.Create(ctx, key, value, o)
}

func (m *tracingModel) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	m.ops = append(m.ops, "Replace")
	return m.Model.Replace(ctx, key, value, o)
}

func (m *tracingModel) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	m.ops = append(m.ops, "Increment")
	return m.Model.Increment(ctx, key, delta, ttl)
}

func (m *tracingModel) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	m.ops = append(m.ops, "Swap")
	return m.Model.Swap(ctx, key, value, o)
}

func (m *tracingModel) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	m.ops = append(m.ops, "Touch")
	return m.Model.Touch(ctx, key, ttl)
}

func (m *tracingModel) Persist(ctx context.Context, key string) (bool, error) {
	m.ops = append(m.ops, "Persist")
	return m.Model.Persist(ctx, key)
}

func (m *tracingModel) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	m.ops = append(m.ops, "GetMany")
	return m.Model.GetMany(ctx, keys, dst)
}

func (m *tracingModel) DeleteMany(ctx context.Context, keys []string) error {
	m.ops = append(m.ops, "DeleteMany")
	return m.Model.DeleteMany(ctx, keys)
}

func (m *tracingModel) Clear(ctx context.Context) error {
	m.ops = append(m.ops, "Clear")
	return m.Model.Clear(ctx)
}

// Each seed is a program the fuzzer starts from because it reaches something
// awkward, and a seed that is misencoded reaches something else: every
// operation reads its key before its arguments, and two seeds once left out
// an advance's key, so the expiry seed advanced the clock by nothing and the
// seed written to ask whether an expired key exists never asked. So every
// seed is run against a model that writes down what it was asked, and held
// to the operations and the clock advance it was written for.
func TestEverySeedRunsTheProgramItWasWrittenAs(t *testing.T) {
	want := []struct {
		ops     []string
		advance time.Duration
	}{
		{nil, 0},
		{[]string{"Set"}, 0},
		{[]string{"Set", "Delete"}, 0},
		{[]string{"SetTTL"}, 4 * time.Second},
		{[]string{"Create", "Create"}, 0},
		{[]string{"Increment", "Increment"}, 0},
		{[]string{"Set", "SetTTL", "Exists"}, 8 * time.Second},
		{[]string{"Set", "Swap"}, 0},
		{[]string{"Set", "Replace", "Replace"}, 0},
		{[]string{"SetTTL", "Touch", "Persist"}, 27 * time.Second},
		{[]string{"Set", "Set", "GetMany", "DeleteMany", "GetMany", "Clear"}, 0},
	}
	seeds := fuzzSeeds()
	if len(seeds) != len(want) {
		t.Fatalf("there are %d seeds and %d descriptions of them", len(seeds), len(want))
	}

	reached := map[string]bool{}
	for i, seed := range seeds {
		clock := NewClock()
		start := clock.Now()
		store := &tracingModel{Model: NewModel(clock)}
		model := NewModel(clock)
		runProgram(t, seed, store, model, clock)
		_ = store.Close()
		_ = model.Close()

		if !slices.Equal(store.ops, want[i].ops) {
			t.Errorf("seed %d %v ran %v, want %v", i, seed, store.ops, want[i].ops)
		}
		if got := clock.Now().Sub(start); got != want[i].advance {
			t.Errorf("seed %d %v advanced the clock by %v, want %v", i, seed, got, want[i].advance)
		}
		for _, op := range store.ops {
			reached[op] = true
		}
	}

	// Between them the seeds reach every operation a program can name, so
	// the fuzzer starts with each of them in its corpus.
	for _, op := range []string{
		"Set", "Delete", "SetTTL", "Exists", "Create", "Replace", "Increment",
		"Swap", "Touch", "Persist", "GetMany", "DeleteMany", "Clear",
	} {
		if !reached[op] {
			t.Errorf("no seed reaches %s", op)
		}
	}
}
