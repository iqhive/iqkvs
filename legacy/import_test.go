package legacy_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/legacy"
)

// TestImportConformance runs the whole conformance suite over the incumbent's
// own semantics, reached through Import.
//
// This is the claim Import makes: that a store behind the incumbent's interface
// can be presented as an iqkvs.Store which does exactly what it says and
// nothing it does not. The suite reads the descriptor and tests what it finds,
// so a capability Import advertised and could not honour fails here.
func TestImportConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return legacy.Import(newIncumbentMemory(clock.Now), legacy.WithIncumbentName("kvsmemory"))
	}, kvtest.WithClock(clock))
}

// TestImportedDescriptorAdvertisesExactlyWhatItCanDo pins the descriptor, since
// the suite above only tests what the descriptor claims: a descriptor that
// claimed less would pass it while being useless, and one that claimed more
// would fail it for the wrong reason.
func TestImportedDescriptorAdvertisesExactlyWhatItCanDo(t *testing.T) {
	d := iqkvs.Inspect(legacy.Import(newIncumbentMemory(nil)))

	want := iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapCounter
	if d.Capabilities != want {
		t.Errorf("capabilities are %v, want exactly %v", d.Capabilities, want)
	}
	if got := d.SupportFor(iqkvs.CapTTL); got != iqkvs.EmulatedWeak {
		t.Errorf("ttl support is %v; it is a save followed by an expire, which is %v",
			got, iqkvs.EmulatedWeak)
	}
	if got := d.SupportFor(iqkvs.CapCounter); got != iqkvs.EmulatedWeak {
		t.Errorf("counter support is %v; it is a read, a decode and a write, which is %v",
			got, iqkvs.EmulatedWeak)
	}
	if d.TTL.Resolution != time.Second {
		t.Errorf("ttl resolution is %v; StorageExpire takes whole seconds", d.TTL.Resolution)
	}
	if len(d.Notes) == 0 {
		t.Error("the descriptor publishes no notes, and the context limitation has nowhere else to be said")
	}
	var saysSo bool
	for _, n := range d.Notes {
		if strings.Contains(n, "cancellation") && strings.Contains(n, "in flight") {
			saysSo = true
		}
	}
	if !saysSo {
		t.Errorf("no note says what cancellation does and does not do: %q", d.Notes)
	}
}

// TestRequireRefusesWhatImportDoesNotHave is the other half of publishing a
// descriptor: a caller that needs enumeration is told before it starts rather
// than at the call.
func TestRequireRefusesWhatImportDoesNotHave(t *testing.T) {
	s := legacy.Import(newIncumbentMemory(nil))

	for _, want := range []iqkvs.Capability{
		iqkvs.CapScan, iqkvs.CapWatch, iqkvs.CapBatch, iqkvs.CapConditional,
		iqkvs.CapVersion, iqkvs.CapTxn, iqkvs.CapPersistent, iqkvs.CapClear,
	} {
		if err := iqkvs.Require(s, iqkvs.Requirements{Capabilities: want, Strict: true}); err == nil {
			t.Errorf("Require accepted %v, which this store does not have", want)
		}
	}

	// And it accepts what the store does have, so the test above is not
	// passing because Require refuses everything.
	err := iqkvs.Require(s, iqkvs.Requirements{
		Capabilities:      iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapCounter,
		Strict:            true,
		AllowEmulatedWeak: iqkvs.CapTTL | iqkvs.CapCounter,
	})
	if err != nil {
		t.Errorf("Require refused what the descriptor advertises: %v", err)
	}

	// A caller that insists its counters are atomic is refused, which is the
	// case the support level exists for.
	err = iqkvs.Require(s, iqkvs.Requirements{
		Capabilities: iqkvs.CapCounter,
		MinSupport:   iqkvs.Native,
	})
	if err == nil {
		t.Error("Require accepted a demand for native counters over a read-modify-write")
	}
}

// countingIncumbent records how many times the store underneath was reached.
type countingIncumbent struct {
	*incumbentMemory
	calls int
}

func (c *countingIncumbent) StorageLoad(k string) ([]byte, error) {
	c.calls++
	return c.incumbentMemory.StorageLoad(k)
}

func (c *countingIncumbent) StorageSave(k string, v []byte) error {
	c.calls++
	return c.incumbentMemory.StorageSave(k, v)
}

func (c *countingIncumbent) StorageDelete(k string) error {
	c.calls++
	return c.incumbentMemory.StorageDelete(k)
}

func (c *countingIncumbent) StorageExists(k string) (bool, error) {
	c.calls++
	return c.incumbentMemory.StorageExists(k)
}

func (c *countingIncumbent) StorageExpire(k string, s int) error {
	c.calls++
	return c.incumbentMemory.StorageExpire(k, s)
}

// TestACancelledContextReturnsWithoutTouchingTheStore is the driver report item 2 as
// far as this wrapper can honour it, and the descriptor says so in as many
// words.
//
// What cannot be tested here is the other half, because it does not exist: a
// call already in flight cannot be cancelled, since the interface underneath
// has no context to cancel. That is published in the descriptor's notes and
// pinned by the descriptor test above.
func TestACancelledContextReturnsWithoutTouchingTheStore(t *testing.T) {
	counted := &countingIncumbent{incumbentMemory: newIncumbentMemory(nil)}
	s := legacy.Import(counted)

	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	cancel()

	if _, _, err := s.Get(ctx, "k"); !errors.Is(err, context.Canceled) {
		t.Errorf("Get returned %v, want context.Canceled", err)
	}
	if err := s.Set(ctx, "k", []byte("v")); !errors.Is(err, context.Canceled) {
		t.Errorf("Set returned %v, want context.Canceled", err)
	}
	if err := s.Delete(ctx, "k"); !errors.Is(err, context.Canceled) {
		t.Errorf("Delete returned %v, want context.Canceled", err)
	}
	e, _ := iqkvs.FeaturesOf(s).Exister()
	if _, err := e.Exists(ctx, "k"); !errors.Is(err, context.Canceled) {
		t.Errorf("Exists returned %v, want context.Canceled", err)
	}
	c, _ := iqkvs.FeaturesOf(s).Counter()
	if _, err := c.Increment(ctx, "k", 1, 0); !errors.Is(err, context.Canceled) {
		t.Errorf("Increment returned %v, want context.Canceled", err)
	}
	w, _ := iqkvs.FeaturesOf(s).TTLWriter()
	if err := w.SetTTL(ctx, "k", []byte("v"), time.Minute); !errors.Is(err, context.Canceled) {
		t.Errorf("SetTTL returned %v, want context.Canceled", err)
	}

	if counted.calls != 0 {
		t.Errorf("the store underneath was called %d time(s) for a context that was already cancelled", counted.calls)
	}
}

// TestAMissIsNeverAnError holds Import to the rule the whole repository rests
// on, over each of the two miss representations it has to recognise.
func TestAMissIsNeverAnError(t *testing.T) {
	t.Run("A404FromTheIncumbent", func(t *testing.T) {
		s := legacy.Import(newIncumbentMemory(nil))
		value, found, err := s.Get(testutil.CleanupContext(t), "absent")
		if err != nil || found || value != nil {
			t.Errorf("got (%q, %v, %v), want (nil, false, nil)", value, found, err)
		}
	})

	t.Run("NilNilFromTheRedisArm", func(t *testing.T) {
		s := legacy.Import(redisStyleMiss{newIncumbentMemory(nil)})
		value, found, err := s.Get(testutil.CleanupContext(t), "absent")
		if err != nil || found || value != nil {
			t.Errorf("got (%q, %v, %v), want (nil, false, nil)", value, found, err)
		}
	})
}

// redisStyleMiss reports a miss the way KVSRedis did: (nil, nil), from
// storage_redis.go:135-137, where redis.ErrNil becomes a nil error and a nil
// value.
type redisStyleMiss struct{ *incumbentMemory }

func (r redisStyleMiss) StorageLoad(k string) ([]byte, error) {
	v, err := r.incumbentMemory.StorageLoad(k)
	if err != nil && legacy.IsIncumbentMiss(err) {
		return nil, nil
	}
	return v, err
}

// TestAnEmptyValueSurvivesTheRoundTrip is the case the (nil, nil) miss is one
// mistake away from swallowing.
func TestAnEmptyValueSurvivesTheRoundTrip(t *testing.T) {
	s := legacy.Import(redisStyleMiss{newIncumbentMemory(nil)})
	if err := s.Set(testutil.CleanupContext(t), "k", []byte{}); err != nil {
		t.Fatal(err)
	}
	value, found, err := s.Get(testutil.CleanupContext(t), "k")
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("an empty value read back as a miss")
	}
	if len(value) != 0 {
		t.Errorf("read back %q", value)
	}
}

// TestTheImportedDescriptorAndTheMethodsAgree runs the check the wrappers gate
// runs over every wrapper in the repository.
//
// That gate does not reach this constructor, and reading why is worth a
// sentence. Its enumerating rule reports an exported function whose first
// parameter is an iqkvs.Store and whose first result has a Descriptor method.
// Import's first parameter is a GenericKVStore, and Adapt's first result is one,
// which has no Descriptor method and does not embed the store interface. Both
// are outside the rule by construction rather than by oversight: neither is a
// wrapper of a store by a store, which is the shape the rule is about.
//
// So the check runs here instead, over each backend, because a descriptor built
// by hand is exactly where a capability can be claimed that no method serves --
// naming BackendBigtable removes CapTTL, and a SetTTL left reachable after that
// would be the defect this check exists to find.
func TestTheImportedDescriptorAndTheMethodsAgree(t *testing.T) {
	for _, b := range []legacy.Backend{
		legacy.BackendUnknown, legacy.BackendMemory, legacy.BackendRedis, legacy.BackendBigtable,
	} {
		t.Run(b.String(), func(t *testing.T) {
			s := legacy.Import(newIncumbentMemory(nil), legacy.WithIncumbentBackend(b))
			if err := iqkvs.CheckDescriptorConsistency(s); err != nil {
				t.Error(err)
			}
		})
	}
}
