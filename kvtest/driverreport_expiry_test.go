package kvtest

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
)

// checkRecorder collects what a check fails with instead of failing, so that a
// test can prove the check refuses what it must. The embedded interface is the
// real test, which supplies Cleanup and anything else the check calls without
// failing.
type checkRecorder struct {
	testing.TB
	failures []string
}

func (r *checkRecorder) Helper() {}

func (r *checkRecorder) Error(args ...any) {
	r.failures = append(r.failures, fmt.Sprint(args...))
}

func (r *checkRecorder) Errorf(format string, args ...any) {
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

// redescribed is a live store published under a descriptor the test changed,
// which is how a store making a false claim is built without writing a store.
type redescribed struct {
	iqkvs.Store
	desc iqkvs.Descriptor
}

func (r redescribed) Descriptor() iqkvs.Descriptor { return r.desc }

// the driver report's sixth item checked only that a store advertising CapTTL states a
// model and a precision. Nothing checked the converse, so
// iqkvs.IntersectDescriptors could combine a store that expires nothing with
// one that expires exactly into a descriptor without CapTTL claiming that
// expiry happens near the requested time, and every check passed it. Each
// store here is a live memory store with its expiry disabled, published as it
// is or with one expiry claim put back, and the fake with expiry withheld, which
// used to keep its model's claim.
func TestItemSixRefusesAnExpiryClaimWithoutTTL(t *testing.T) {
	cases := []struct {
		name  string
		claim func(*iqkvs.Descriptor)
		fake  bool
		want  string
	}{
		{name: "MemoryWithExpiryDisabled"},
		{
			name:  "TheModelTheIntersectionUsedToPublish",
			claim: func(d *iqkvs.Descriptor) { d.Expiration = iqkvs.ApproximateExpiration },
			want:  "the expiration model is approximate",
		},
		{
			name:  "APrecision",
			claim: func(d *iqkvs.Descriptor) { d.TTL.Resolution = time.Millisecond },
			want:  "states a minimum, a maximum or a resolution",
		},
		{name: "TheFakeWithExpiryWithheld", fake: true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			factory := func(tb testing.TB) iqkvs.Store {
				if c.fake {
					return NewFake(FakeOptions{Clock: NewClock(), Withhold: iqkvs.CapTTL})
				}
				st := memory.NewBalanced(memory.Config{Expiration: memory.ExpirationConfig{Disabled: true}})
				tb.Cleanup(func() { _ = st.Close() })
				d := st.Descriptor()
				if d.Capabilities.Has(iqkvs.CapTTL) {
					tb.Fatalf("memory with expiry disabled advertises CapTTL")
				}
				if c.claim != nil {
					c.claim(&d)
				}
				return redescribed{Store: st, desc: d}
			}

			rec := &checkRecorder{TB: t}
			item6Complete(rec, Subject{Factory: factory})

			if c.want == "" {
				for _, f := range rec.failures {
					t.Errorf("a store making no claim about expiry failed item 6: %s", f)
				}
				return
			}
			found := false
			for _, f := range rec.failures {
				found = found || strings.Contains(f, c.want)
			}
			if !found {
				t.Errorf("item 6 passed a store without CapTTL that %s; it failed with %q", c.want, rec.failures)
			}
		})
	}
}
