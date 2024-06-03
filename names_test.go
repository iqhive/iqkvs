package iqkvs_test

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// Every enumeration renders each of its values under a name of its own, and a
// value it has no name for as its number rather than as one of the names. A
// value outside the declared set reaches a log when a newer driver talks to an
// older caller, and printing it as a neighbour's name would send the reader to
// the wrong place.
func TestEveryEnumerationNamesItsValuesAndNumbersTheRest(t *testing.T) {
	for _, e := range []struct {
		kind   string
		values []fmt.Stringer
		beyond fmt.Stringer
	}{
		{"Profile", stringers(iqkvs.ProfileUnknown, iqkvs.ProfileCache, iqkvs.ProfileVolatileKV,
			iqkvs.ProfileDurableKV, iqkvs.ProfileCoordinationKV), iqkvs.Profile(200)},
		{"Retention", stringers(iqkvs.RetentionUnknown, iqkvs.NoEviction, iqkvs.MayEvict,
			iqkvs.RetentionBackendConfigured), iqkvs.Retention(200)},
		{"Durability", stringers(iqkvs.DurabilityUnknown, iqkvs.Volatile, iqkvs.ProcessLocal,
			iqkvs.OSBuffered, iqkvs.Fsynced, iqkvs.Replicated), iqkvs.Durability(200)},
		{"Consistency", stringers(iqkvs.ConsistencyUnknown, iqkvs.Eventual, iqkvs.Sequential,
			iqkvs.ProcessLinearizable, iqkvs.Linearizable), iqkvs.Consistency(200)},
		{"Atomicity", stringers(iqkvs.AtomicityUnknown, iqkvs.SingleKey, iqkvs.MultiKeyScoped,
			iqkvs.MultiKey), iqkvs.Atomicity(200)},
		{"Ordering", stringers(iqkvs.OrderingUnknown, iqkvs.Unordered, iqkvs.Bytewise,
			iqkvs.CustomOrder), iqkvs.Ordering(200)},
		{"ExpirationModel", stringers(iqkvs.ExpirationUnsupported, iqkvs.NativeExact, iqkvs.NativeCoarse,
			iqkvs.LogicallyEnforced, iqkvs.ApproximateExpiration), iqkvs.ExpirationModel(200)},
		{"CounterEncoding", stringers(iqkvs.CounterEncodingNone, iqkvs.DecimalASCII,
			iqkvs.CounterEncodingNative), iqkvs.CounterEncoding(200)},
		{
			"TxnIsolation", stringers(iqkvs.TxnNone, iqkvs.SnapshotRead, iqkvs.Serializable),
			iqkvs.TxnIsolation(200),
		},
		{
			"WatchTier", stringers(iqkvs.WatchUnsupported, iqkvs.WatchBestEffort,
				iqkvs.WatchCompleteWhileConnected, iqkvs.WatchResumable, iqkvs.WatchRevisioned),
			iqkvs.WatchTier(200),
		},
		{"ErrorKind", stringers(iqkvs.KindUnknown, iqkvs.KindInvalid, iqkvs.KindUnsupported,
			iqkvs.KindNotAvailable, iqkvs.KindTimeout, iqkvs.KindConflict, iqkvs.KindCapacity,
			iqkvs.KindCorrupt, iqkvs.KindClosed, iqkvs.KindInternal), iqkvs.ErrorKind(200)},
		{"RetryClass", stringers(iqkvs.RetryNever, iqkvs.RetryImmediate, iqkvs.RetryBackoff,
			iqkvs.RetryUnsafe), iqkvs.RetryClass(200)},
		{"ExpirationState", stringers(iqkvs.ExpirationMissing, iqkvs.ExpirationPersistent,
			iqkvs.ExpirationScheduled), iqkvs.ExpirationState(200)},
		{"SupportLevel", stringers(iqkvs.Unsupported, iqkvs.Unknown, iqkvs.EmulatedWeak,
			iqkvs.EmulatedStrong, iqkvs.Native), iqkvs.SupportLevel(200)},
	} {
		seen := map[string]bool{}
		for _, v := range e.values {
			name := v.String()
			if name == "" || strings.Contains(name, "(") {
				t.Errorf("a declared %s renders as %q, which is not a name", e.kind, name)
			}
			if seen[name] {
				t.Errorf("two %s values render as %q", e.kind, name)
			}
			seen[name] = true
		}
		if got := e.beyond.String(); !strings.Contains(got, "200") || seen[got] {
			t.Errorf("an undeclared %s renders as %q, which does not carry its number", e.kind, got)
		}
	}

	// A direction has two values and no undeclared one to fall back on.
	if iqkvs.Forward.String() == iqkvs.Reverse.String() {
		t.Error("the two scan directions render alike")
	}
}

// A version prints its driver and the length of its token, never the token,
// which can encode backend state and travels into logs.
//
// Searching the rendering for the token's text would pass one that carries the
// token in hex, or in any encoding that does not reproduce its bytes, so the
// test compares renderings instead. At each of several lengths it renders three
// versions with the same driver and requires the three to be equal: one whose
// token is a byte repeated, one whose token is another byte repeated, so that
// the two tokens differ at every position, and one whose token runs through the
// byte values in turn. A rendering that carries any part of the token in an
// encoding that tells bytes apart differs between the first two. Equal
// renderings are necessary for a rendering that does not depend on the token's
// bytes, not sufficient: one that carried the token only at a length not tried
// here, or only for tokens unlike these three, would pass. The lengths include
// ones either side of sixteen, because a check at a single length passed a
// rendering that carried the token only when it was longer than that. No
// failure for a version that has a token prints its rendering, since one that
// fails may carry the token; the zero version's, which has none to carry, is
// printed.
func TestAVersionPrintsItsLengthAndNotItsToken(t *testing.T) {
	if got := (iqkvs.Version{}).String(); got != "version(zero)" {
		t.Errorf("the zero version renders as %q", got)
	}
	const driver = "somedriver"
	for _, n := range []int{1, 12, 16, 17, 64, 256, 4096} {
		counting := make([]byte, n)
		for i := range counting {
			counting[i] = byte(i)
		}
		got := iqkvs.Version{Driver: driver, Token: bytes.Repeat([]byte{'s'}, n)}.String()
		for _, token := range [][]byte{bytes.Repeat([]byte{'X'}, n), counting} {
			if (iqkvs.Version{Driver: driver, Token: token}).String() != got {
				t.Errorf("with a token of %d bytes, a version's rendering depends on the token's bytes; it is %d bytes long", n, len(got))
			}
		}
		if !strings.Contains(got, driver) {
			t.Errorf("with a token of %d bytes, a version's rendering does not name its driver; it is %d bytes long", n, len(got))
		}
		if !strings.Contains(got, strconv.Itoa(n)) {
			t.Errorf("with a token of %d bytes, a version's rendering does not give the token's length; it is %d bytes long", n, len(got))
		}
	}
}

func stringers[T fmt.Stringer](values ...T) []fmt.Stringer {
	out := make([]fmt.Stringer, len(values))
	for i, v := range values {
		out[i] = v
	}
	return out
}

// A descriptor that drops a capability and keeps a field describing it is
// making the promise through the field, and Claims names every such field,
// each with the capability it is about.
func TestClaimsNamesEveryFieldThatOutlivesItsCapability(t *testing.T) {
	d := iqkvs.Descriptor{
		Capabilities:    iqkvs.CapOrderedScan | iqkvs.CapWatchValues,
		Expiration:      iqkvs.NativeExact,
		TTL:             iqkvs.TTLDescriptor{Resolution: time.Second},
		Scan:            iqkvs.ScanDescriptor{Ordered: true},
		Watch:           iqkvs.WatchDescriptor{Tier: iqkvs.WatchBestEffort},
		CounterEncoding: iqkvs.DecimalASCII,
		TxnIsolation:    iqkvs.Serializable,
	}
	claims := d.Claims()
	for capability, want := range map[string]int{
		"expiry": 2, "enumeration": 2, "watching": 2, "counters": 1, "transactions": 1,
	} {
		n := 0
		for _, c := range claims {
			if strings.HasSuffix(c, "does not advertise "+capability) {
				n++
			}
		}
		if n != want {
			t.Errorf("Claims names %d contradictions about %s, want %d: %q", n, capability, want, claims)
		}
	}

	// The same fields beside their capabilities are no contradiction.
	d.Capabilities |= iqkvs.CapTTL | iqkvs.CapScan | iqkvs.CapWatch | iqkvs.CapCounter | iqkvs.CapTxn
	if got := d.Claims(); len(got) != 0 {
		t.Errorf("a descriptor whose fields match its capabilities claims %q", got)
	}
}
