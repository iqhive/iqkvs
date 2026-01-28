package iqkvs_test

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/file"
	"github.com/iqhive/iqkvs/memory"
)

func innerStore(caps iqkvs.Capability, level iqkvs.SupportLevel) *minimal {
	d := descriptorWith(caps, level)
	d.Driver = "inner"
	d.Implementation = "engine"
	d.Consistency = iqkvs.Linearizable
	d.Durability = iqkvs.Fsynced
	if caps.Has(iqkvs.CapCounter) {
		// Only where there are counters: a descriptor stating how they are
		// stored without advertising them is one the core refuses to build,
		// and a fixture that built one would be testing a store that cannot
		// exist.
		d.CounterEncoding = iqkvs.DecimalASCII
	}
	d.Limits = iqkvs.Limits{MaxKeyBytes: 250, MaxValueBytes: 1 << 20}
	return &minimal{d}
}

// rebuildEntryPoint is one way of applying a Rebuild to what a wrapper wraps.
type rebuildEntryPoint struct {
	name  string
	apply func(inner iqkvs.Store, r iqkvs.Rebuild) iqkvs.Descriptor
}

// rebuildEntryPoints returns both ways a Rebuild is applied. ApplyRebuild
// exists so that a composite can rebuild a descriptor no single store
// published, and it is only safe to hand it one if it refuses everything
// RebuildDescriptor refuses, so every row of the table below runs through both.
func rebuildEntryPoints() []rebuildEntryPoint {
	return []rebuildEntryPoint{
		{name: "RebuildDescriptor", apply: iqkvs.RebuildDescriptor},
		{name: "ApplyRebuild", apply: func(inner iqkvs.Store, r iqkvs.Rebuild) iqkvs.Descriptor {
			return iqkvs.ApplyRebuild(iqkvs.Inspect(inner), r)
		}},
	}
}

// rebuildCase is one row of the table. A row with refused set must panic, and
// the text says what the rebuild does wrong; a row without it must succeed and
// pass check.
type rebuildCase struct {
	name    string
	inner   func() *minimal
	rebuild iqkvs.Rebuild
	refused string
	check   func(t *testing.T, d iqkvs.Descriptor)
}

func rebuildCases() []rebuildCase {
	return []rebuildCase{
		{
			// This is the encryption case: an atomic increment of ciphertext is
			// nonsense, so the capability must go rather than be forwarded.
			name:    "DropsAndNames",
			inner:   func() *minimal { return innerStore(iqkvs.CapTTL|iqkvs.CapCounter|iqkvs.CapScan, iqkvs.Native) },
			rebuild: iqkvs.Rebuild{Wrapper: "aead", Drop: iqkvs.CapCounter},
			check: func(t *testing.T, d iqkvs.Descriptor) {
				if d.Capabilities.HasAny(iqkvs.CapCounter) {
					t.Error("the counter capability survived a value-transforming wrapper")
				}
				if _, ok := d.Support[iqkvs.CapCounter]; ok {
					t.Error("the support entry survived after the capability was dropped")
				}
				if !d.Capabilities.Has(iqkvs.CapTTL | iqkvs.CapScan) {
					t.Error("unrelated capabilities were dropped")
				}
				if d.Implementation != "aead(engine)" {
					t.Errorf("Implementation = %q; the stack should be visible", d.Implementation)
				}
			},
		},
		{
			name:  "Downgrades",
			inner: func() *minimal { return innerStore(iqkvs.CapTTL|iqkvs.CapExists, iqkvs.Native) },
			rebuild: iqkvs.Rebuild{
				Wrapper:   "slow",
				Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExists: iqkvs.EmulatedWeak},
			},
			check: func(t *testing.T, d iqkvs.Descriptor) {
				if got := d.SupportFor(iqkvs.CapExists); got != iqkvs.EmulatedWeak {
					t.Errorf("SupportFor = %v after downgrade", got)
				}
			},
		},
		{
			name:  "NeverStrengthens",
			inner: func() *minimal { return innerStore(iqkvs.CapExists, iqkvs.EmulatedWeak) },
			rebuild: iqkvs.Rebuild{
				Wrapper:   "optimistic",
				Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExists: iqkvs.Native},
			},
			refused: "raising a support level",
		},
		{
			// A wrapper that downgrades a capability the inner store lacks is
			// wrapping something other than what it thinks it is.
			name:  "RejectsDowngradingWhatIsNotThere",
			inner: func() *minimal { return innerStore(iqkvs.CapTTL, iqkvs.Native) },
			rebuild: iqkvs.Rebuild{
				Wrapper:   "confused",
				Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapWatch: iqkvs.EmulatedWeak},
			},
			refused: "downgrading an absent capability",
		},
		{
			name:  "RejectsDowngradingToUnsupported",
			inner: func() *minimal { return innerStore(iqkvs.CapTTL|iqkvs.CapExists, iqkvs.Native) },
			rebuild: iqkvs.Rebuild{
				Wrapper:   "eraser",
				Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExists: iqkvs.Unsupported},
			},
			refused: "downgrading to unsupported where Drop was meant",
		},
		{
			name:  "AddsEmulation",
			inner: func() *minimal { return innerStore(iqkvs.CapTTL, iqkvs.Native) },
			rebuild: iqkvs.Rebuild{
				Wrapper: "emulate",
				Add:     map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExists: iqkvs.EmulatedWeak},
			},
			check: func(t *testing.T, d iqkvs.Descriptor) {
				if got := d.SupportFor(iqkvs.CapExists); got != iqkvs.EmulatedWeak {
					t.Errorf("an added capability is %v", got)
				}
			},
		},
		{
			name:  "AddsOnlyEmulation",
			inner: func() *minimal { return innerStore(iqkvs.CapTTL, iqkvs.Native) },
			rebuild: iqkvs.Rebuild{
				Wrapper: "pretender",
				Add:     map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExists: iqkvs.Native},
			},
			refused: "adding a capability as native",
		},
		{
			name:  "RejectsAddingAsUnsupported",
			inner: func() *minimal { return innerStore(iqkvs.CapTTL, iqkvs.Native) },
			rebuild: iqkvs.Rebuild{
				Wrapper: "nothing",
				Add:     map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExists: iqkvs.Unsupported},
			},
			refused: "adding a capability as unsupported",
		},
		{
			// A wrapper that shortens the usable key or value length must say
			// so, or a caller validating against the inner limit validates
			// against the wrong number.
			name:  "TransformsLimits",
			inner: func() *minimal { return innerStore(iqkvs.CapTTL, iqkvs.Native) },
			rebuild: iqkvs.Rebuild{
				Wrapper: "namespace",
				Limits: func(l iqkvs.Limits) iqkvs.Limits {
					l.MaxKeyBytes -= len("tenant-42:")
					return l
				},
			},
			check: func(t *testing.T, d iqkvs.Descriptor) {
				if want := 250 - len("tenant-42:"); d.Limits.MaxKeyBytes != want {
					t.Errorf("MaxKeyBytes = %d, want %d", d.Limits.MaxKeyBytes, want)
				}
			},
		},
		{
			// The runner checks that no row changes the wrapped store's own
			// descriptor. This is the row that exists to be that check, because
			// a Drop is the change most likely to reach through a shared map.
			name:    "DoesNotMutateTheInnerDescriptor",
			inner:   func() *minimal { return innerStore(iqkvs.CapTTL|iqkvs.CapCounter, iqkvs.Native) },
			rebuild: iqkvs.Rebuild{Wrapper: "w", Drop: iqkvs.CapCounter},
			check:   func(*testing.T, iqkvs.Descriptor) {},
		},
		{
			name:  "RejectsAnInconsistentResult",
			inner: func() *minimal { return innerStore(iqkvs.CapTTL, iqkvs.Native) },
			rebuild: iqkvs.Rebuild{
				Wrapper: "sloppy",
				Mutate:  func(d *iqkvs.Descriptor) { d.Capabilities |= iqkvs.CapScan },
			},
			refused: "adding a capability bit without a support level",
		},
		{
			name:  "RejectsALevelOutsideTheSet",
			inner: func() *minimal { return innerStore(iqkvs.CapTTL, iqkvs.Native) },
			rebuild: iqkvs.Rebuild{
				Wrapper: "stray",
				Mutate:  func(d *iqkvs.Descriptor) { d.Support[iqkvs.CapScan] = iqkvs.EmulatedWeak },
			},
			refused: "giving a support level to a capability outside the set",
		},
		{
			name:  "RejectsALevelOfUnsupported",
			inner: func() *minimal { return innerStore(iqkvs.CapTTL, iqkvs.Native) },
			rebuild: iqkvs.Rebuild{
				Wrapper: "hollow",
				Mutate:  func(d *iqkvs.Descriptor) { d.Support[iqkvs.CapTTL] = iqkvs.Unsupported },
			},
			refused: "leaving a support level of unsupported in the map",
		},
		{
			// A wrapper that takes expiry away and leaves the model behind
			// publishes the claim the driver report's sixth item now refuses: that keys
			// expire in a store where none will.
			name: "DroppingExpiryDropsTheClaim",
			inner: func() *minimal {
				m := innerStore(iqkvs.CapTTL|iqkvs.CapExists, iqkvs.Native)
				m.desc.Expiration = iqkvs.NativeExact
				m.desc.TTL = iqkvs.TTLDescriptor{Resolution: time.Nanosecond}
				return m
			},
			rebuild: iqkvs.Rebuild{Wrapper: "forever", Drop: iqkvs.CapTTL},
			check: func(t *testing.T, d iqkvs.Descriptor) {
				if d.Expiration != iqkvs.ExpirationUnsupported {
					t.Errorf("a store without expiry declares the %v expiration model", d.Expiration)
				}
				if d.TTL != (iqkvs.TTLDescriptor{}) {
					t.Errorf("a store without expiry declares %+v for its expiries", d.TTL)
				}
			},
		},
	}
}

// Every row runs through both entry points, and a row that succeeds must give
// the same descriptor through both, because RebuildDescriptor is meant to be
// ApplyRebuild over Inspect and nothing else. A refusal must also name the
// wrapper that caused it, since it fires in a caller's main and the wrapper's
// name is the only thing there that says where to look.
func TestRebuildThroughBothEntryPoints(t *testing.T) {
	for _, c := range rebuildCases() {
		t.Run(c.name, func(t *testing.T) {
			var results []iqkvs.Descriptor
			for _, entry := range rebuildEntryPoints() {
				t.Run(entry.name, func(t *testing.T) {
					inner := c.inner()
					before := inner.Descriptor().Clone()

					switch {
					case c.refused != "":
						msg := panicMessage(t, c.refused, func() { entry.apply(inner, c.rebuild) })
						if msg != "" && !strings.Contains(msg, c.rebuild.Wrapper) {
							t.Errorf("the refusal does not name the wrapper %q: %s", c.rebuild.Wrapper, msg)
						}
					default:
						d := entry.apply(inner, c.rebuild)
						c.check(t, d)
						results = append(results, d)
					}

					if after := inner.Descriptor(); !reflect.DeepEqual(before, after) {
						t.Errorf("rebuilding changed the wrapped store's own descriptor from %+v to %+v", before, after)
					}
				})
			}
			if len(results) == 2 && !reflect.DeepEqual(results[0], results[1]) {
				t.Errorf("the two entry points disagree:\n%+v\n%+v", results[0], results[1])
			}
		})
	}
}

// ApplyRebuild takes a descriptor by value, and the value's support map is
// still the caller's. A composite applies it to an intersection it may use
// again, so the map must come back untouched.
func TestApplyRebuildDoesNotChangeTheDescriptorItIsGiven(t *testing.T) {
	d := innerStore(iqkvs.CapTTL|iqkvs.CapCounter, iqkvs.Native).Descriptor()
	before := d.Clone()

	iqkvs.ApplyRebuild(d, iqkvs.Rebuild{
		Wrapper:   "w",
		Drop:      iqkvs.CapCounter,
		Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapTTL: iqkvs.EmulatedWeak},
	})
	if !reflect.DeepEqual(before, d) {
		t.Errorf("ApplyRebuild changed the descriptor it was given from %+v to %+v", before, d)
	}
}

// liveMemory returns the descriptor a memory store publishes under cfg,
// asked of a running store rather than written down beside the test.
func liveMemory(t *testing.T, cfg memory.Config) iqkvs.Descriptor {
	t.Helper()
	s := memory.NewBalanced(cfg)
	t.Cleanup(func() { _ = s.Close() })
	return s.Descriptor()
}

// liveFile returns the descriptor a file store publishes, from a store opened
// in a directory of the test's own. It is file rather than memcached, which
// publishes the same one-second minimum and resolution, because file is a
// package of the root module and memcached a module of its own, and the root
// imports no driver module, tests included.
func liveFile(t *testing.T) iqkvs.Descriptor {
	t.Helper()
	s, err := file.Open(t.Context(), file.Config{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("opening a file store: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s.Descriptor()
}

// bothOrders runs check over the intersection of a and b taken in each order,
// because each of the fields this protects used to be whatever the first
// member said, and a test in one order passes for that reason alone.
func bothOrders(t *testing.T, a, b iqkvs.Descriptor, check func(t *testing.T, first, second, d iqkvs.Descriptor)) {
	t.Helper()
	t.Run("AsGiven", func(t *testing.T) { check(t, a, b, iqkvs.IntersectDescriptors(a, b)) })
	t.Run("Reversed", func(t *testing.T) { check(t, b, a, iqkvs.IntersectDescriptors(b, a)) })
}

// kvtest.ContractOf reads TTL.Resolution to decide how long a conformance run
// waits before an expired key must be gone. memory publishes a resolution of a
// millisecond under its default clock and file one of a second, and the
// intersection used to publish whichever member was listed first, so a
// combination over the two listed memory first told a run to wait a
// millisecond for a key file would hold for up to a second. That arrives as a
// flake on a busy afternoon rather than as a wrong answer.
func TestIntersectTakesTheCoarsestExpiry(t *testing.T) {
	mem, fs := liveMemory(t, memory.Config{}), liveFile(t)
	if mem.TTL.Resolution >= fs.TTL.Resolution || mem.TTL.Min >= fs.TTL.Min {
		t.Fatalf("memory publishes %+v and file %+v; the test needs memory's to be the finer, or it proves nothing",
			mem.TTL, fs.TTL)
	}

	bothOrders(t, mem, fs, func(t *testing.T, _, _, d iqkvs.Descriptor) {
		if d.TTL.Resolution != fs.TTL.Resolution {
			t.Errorf("the resolution is %v; the coarser member's is %v", d.TTL.Resolution, fs.TTL.Resolution)
		}
		if d.TTL.Min != fs.TTL.Min {
			t.Errorf("the minimum is %v; the larger member's is %v", d.TTL.Min, fs.TTL.Min)
		}
		// Neither member publishes a maximum, and zero means none, so zero
		// must survive rather than be read as the smallest possible limit.
		if d.TTL.Max != 0 {
			t.Errorf("the maximum is %v; neither member has one", d.TTL.Max)
		}
		if !d.Capabilities.Has(iqkvs.CapTTL) || d.Expiration != iqkvs.NativeCoarse {
			t.Errorf("two members that both expire natively and coarsely combine to %v with CapTTL %v",
				d.Expiration, d.Capabilities.Has(iqkvs.CapTTL))
		}
	})
}

// The maximum follows intersectLimits' convention: the smallest positive
// value, with zero meaning no known limit. No store in the root module
// publishes a maximum, and the ones that do, etcd and memcached, are modules
// of their own that the root does not import, so the maxima here are set on
// the live descriptors rather than published by them.
func TestIntersectTakesTheSmallestPositiveMaximumExpiry(t *testing.T) {
	mem, fs := liveMemory(t, memory.Config{}), liveFile(t)

	capped := fs.Clone()
	capped.TTL.Max = 30 * 24 * time.Hour
	t.Run("OneMaximum", func(t *testing.T) {
		bothOrders(t, mem, capped, func(t *testing.T, _, _, d iqkvs.Descriptor) {
			if d.TTL.Max != capped.TTL.Max {
				t.Errorf("the maximum is %v; one member has none and the other %v", d.TTL.Max, capped.TTL.Max)
			}
		})
	})

	tighter := mem.Clone()
	tighter.TTL.Max = time.Hour
	t.Run("TwoMaxima", func(t *testing.T) {
		bothOrders(t, tighter, capped, func(t *testing.T, _, _, d iqkvs.Descriptor) {
			if d.TTL.Max != tighter.TTL.Max {
				t.Errorf("the maximum is %v; the smaller of the two is %v", d.TTL.Max, tighter.TTL.Max)
			}
		})
	})

	// When one member's minimum is longer than another's maximum, no expiry
	// is accepted by both, and a combination still advertising expiry would
	// refuse every one it was given.
	disjoint := mem.Clone()
	disjoint.TTL.Max = fs.TTL.Min / 2
	t.Run("MinimumPastMaximum", func(t *testing.T) {
		bothOrders(t, disjoint, fs, func(t *testing.T, _, _, d iqkvs.Descriptor) {
			if d.Capabilities.Has(iqkvs.CapTTL) {
				t.Errorf("the combination advertises expiry and accepts none: %+v", d.TTL)
			}
			assertNoExpiryClaim(t, d)
		})
	})
}

// A member at ExpirationUnsupported combined with one at NativeExact used to
// yield ApproximateExpiration, a claim that keys expire near the requested
// time, beside a capability set from which CapTTL had correctly gone. Both
// members are memory stores, one with expiry disabled and one with an exact
// clock, and each is checked to publish what the test needs before it is used.
func TestIntersectWithAStoreThatDoesNotExpireClaimsNoExpiry(t *testing.T) {
	disabled := liveMemory(t, memory.Config{Expiration: memory.ExpirationConfig{Disabled: true}})
	exact := liveMemory(t, memory.Config{Expiration: memory.ExpirationConfig{ClockResolution: -1}})
	ticking := liveMemory(t, memory.Config{})

	if disabled.Expiration != iqkvs.ExpirationUnsupported || disabled.Capabilities.HasAny(iqkvs.CapTTL) {
		t.Fatalf("memory with expiry disabled publishes %v with CapTTL %v", disabled.Expiration,
			disabled.Capabilities.HasAny(iqkvs.CapTTL))
	}
	if exact.Expiration != iqkvs.NativeExact {
		t.Fatalf("memory with an exact clock publishes %v", exact.Expiration)
	}
	// The default clock ticks, which is why the exact member is not the
	// default one.
	if ticking.Expiration != iqkvs.NativeCoarse {
		t.Fatalf("memory under its default clock publishes %v", ticking.Expiration)
	}

	for _, other := range []iqkvs.Descriptor{exact, ticking} {
		t.Run(other.Expiration.String(), func(t *testing.T) {
			bothOrders(t, disabled, other, func(t *testing.T, _, _, d iqkvs.Descriptor) {
				if d.Capabilities.HasAny(iqkvs.CapTTL) {
					t.Error("expiry survived an intersection with a store that has none")
				}
				assertNoExpiryClaim(t, d)
			})
		})
	}
}

// assertNoExpiryClaim fails when a descriptor without CapTTL says anything
// about expiry, which is the converse the driver report's sixth item now checks.
func assertNoExpiryClaim(t *testing.T, d iqkvs.Descriptor) {
	t.Helper()
	if d.Expiration != iqkvs.ExpirationUnsupported {
		t.Errorf("a combination without expiry declares the %v expiration model", d.Expiration)
	}
	if d.TTL != (iqkvs.TTLDescriptor{}) {
		t.Errorf("a combination without expiry declares %+v for its expiries", d.TTL)
	}
	if _, ok := d.Support[iqkvs.CapTTL]; ok {
		t.Error("a combination without expiry gives it a support level")
	}
}

// namespace, emulate and middleware/validate build the error they return for an
// operation the store does not perform from the descriptor's Driver, so a
// combination that inherited its first member's name attributed its own
// refusals to that member.
func TestIntersectNamesTheCombination(t *testing.T) {
	mem, fs := liveMemory(t, memory.Config{}), liveFile(t)

	bothOrders(t, mem, fs, func(t *testing.T, first, second, d iqkvs.Descriptor) {
		if want := first.Driver + "+" + second.Driver; d.Driver != want {
			t.Errorf("Driver = %q, want %q", d.Driver, want)
		}
		for _, member := range []iqkvs.Descriptor{first, second} {
			if !strings.Contains(d.Implementation, member.Implementation) {
				t.Errorf("Implementation = %q does not name the member %q", d.Implementation, member.Implementation)
			}
		}
		if d.Implementation == first.Implementation {
			t.Error("the implementation is the first member's")
		}
	})

	// Two members of one driver are still that driver, and still two members.
	other := liveMemory(t, memory.Config{Name: "other"})
	d := iqkvs.IntersectDescriptors(mem, other)
	if d.Driver != mem.Driver {
		t.Errorf("two memory stores combine to the driver %q", d.Driver)
	}
	if !strings.Contains(d.Implementation, other.Implementation) {
		t.Errorf("Implementation = %q does not name the second member %q", d.Implementation, other.Implementation)
	}
}

// A revision versions one implementation. No store in the root module
// publishes one, and the drivers that do are modules of their own, so the
// revisions here are set on the live descriptors.
func TestIntersectKeepsARevisionOnlyWhenEveryMemberStatesIt(t *testing.T) {
	mem, fs := liveMemory(t, memory.Config{}), liveFile(t)
	if d := iqkvs.IntersectDescriptors(mem, fs); d.Revision != "" {
		t.Errorf("two members with no revision combine to %q", d.Revision)
	}

	mem.Revision, fs.Revision = "v1.2.3", "v1.2.3"
	if d := iqkvs.IntersectDescriptors(mem, fs); d.Revision != "v1.2.3" {
		t.Errorf("two members at one revision combine to %q", d.Revision)
	}

	fs.Revision = "v9.0.0"
	bothOrders(t, mem, fs, func(t *testing.T, _, _, d iqkvs.Descriptor) {
		if d.Revision != "" {
			t.Errorf("members at %q and %q combine to the revision %q, which describes one of them as the whole",
				mem.Revision, fs.Revision, d.Revision)
		}
	})
}

// A combination is the kind of store its weakest member is. A volatile store
// combined with a durable one is not durable, and one combined with a cache
// may lose what it was given.
func TestIntersectTakesTheWeakestProfile(t *testing.T) {
	mem, fs := liveMemory(t, memory.Config{}), liveFile(t)
	cache := memory.NewBalancedCache(memory.Config{})
	t.Cleanup(func() { _ = cache.Close() })
	evicting := cache.Descriptor()

	if mem.Profile != iqkvs.ProfileVolatileKV || fs.Profile != iqkvs.ProfileDurableKV || evicting.Profile != iqkvs.ProfileCache {
		t.Fatalf("the members publish %v, %v and %v", mem.Profile, fs.Profile, evicting.Profile)
	}

	t.Run("VolatileAndDurable", func(t *testing.T) {
		bothOrders(t, mem, fs, func(t *testing.T, _, _, d iqkvs.Descriptor) {
			if d.Profile != iqkvs.ProfileVolatileKV {
				t.Errorf("a volatile store and a durable one combine to %v", d.Profile)
			}
		})
	})
	t.Run("CacheAndDurable", func(t *testing.T) {
		bothOrders(t, evicting, fs, func(t *testing.T, _, _, d iqkvs.Descriptor) {
			if d.Profile != iqkvs.ProfileCache {
				t.Errorf("a cache and a durable store combine to %v", d.Profile)
			}
		})
	})

	unknown := fs.Clone()
	unknown.Profile = iqkvs.ProfileUnknown
	if d := iqkvs.IntersectDescriptors(mem, unknown); d.Profile != iqkvs.ProfileUnknown {
		t.Errorf("a member that declared no profile left the combination declaring %v", d.Profile)
	}
}

// A support key may carry more than one bit, and nothing forbids it. The
// intersection used to clear the map by deleting only keys that shared no bit
// with the combined set, while validateDescriptor demands every key lie wholly
// inside it, so a key keeping some of its bits survived and then panicked at
// the end of the intersection. No store publishes such a key, which is why it
// was latent; the key here is added to a live descriptor.
func TestIntersectKeepsAMultiBitSupportKeyOnlyWhileAllItsBitsSurvive(t *testing.T) {
	pair := iqkvs.CapLen | iqkvs.CapExactLen
	mem, fs := liveMemory(t, memory.Config{}), liveFile(t)
	withPair := mem.Clone()
	withPair.Support[pair] = iqkvs.EmulatedStrong

	t.Run("OneBitGone", func(t *testing.T) {
		estimated := iqkvs.ApplyRebuild(fs, iqkvs.Rebuild{Wrapper: "estimate", Drop: iqkvs.CapExactLen})
		bothOrders(t, withPair, estimated, func(t *testing.T, _, _, d iqkvs.Descriptor) {
			if _, ok := d.Support[pair]; ok {
				t.Error("the key for len|exact_len survived without exact_len")
			}
			if got := d.SupportFor(iqkvs.CapLen); got != iqkvs.Native {
				t.Errorf("len, which both members perform natively, combined to %v", got)
			}
		})
	})

	t.Run("BothBitsKept", func(t *testing.T) {
		weakLen := iqkvs.ApplyRebuild(fs, iqkvs.Rebuild{
			Wrapper:   "slow",
			Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExactLen: iqkvs.EmulatedWeak},
		})
		// The member without the key gave each bit its own level and none to
		// the pair, so it supports the pair as well as the weaker of the two,
		// and which member carried the key must not decide whether it is kept.
		bothOrders(t, withPair, weakLen, func(t *testing.T, _, _, d iqkvs.Descriptor) {
			if got, ok := d.Support[pair]; !ok || got != iqkvs.EmulatedWeak {
				t.Errorf("the pair's level is %v (present %v); the weaker of the two members' is emulated-weak", got, ok)
			}
		})
	})

	t.Run("CounterEncodingsDiffer", func(t *testing.T) {
		counting := iqkvs.CapCounter | iqkvs.CapSwap
		withCounterPair := mem.Clone()
		withCounterPair.Support[counting] = iqkvs.Native
		native := fs.Clone()
		native.CounterEncoding = iqkvs.CounterEncodingNative
		bothOrders(t, withCounterPair, native, func(t *testing.T, _, _, d iqkvs.Descriptor) {
			if _, ok := d.Support[counting]; ok {
				t.Error("the key for counter|swap survived the counters being dropped")
			}
		})
	})
}

// The sequence every composite needs: the members intersect to a floor, and
// the composite's own shape weakens it further under the same guard against
// strengthening that a wrapper over one store gets.
func TestIntersectionThenRebuild(t *testing.T) {
	mem, fs := liveMemory(t, memory.Config{}), liveFile(t)

	floor := iqkvs.IntersectDescriptors(mem, fs)
	d := iqkvs.ApplyRebuild(floor, iqkvs.Rebuild{
		Wrapper: "failover",
		Drop:    iqkvs.CapVersion | iqkvs.CapValueCAS | iqkvs.CapConditional,
		Mutate:  func(d *iqkvs.Descriptor) { d.Consistency = iqkvs.Eventual },
	})
	if want := "failover(" + floor.Implementation + ")"; d.Implementation != want {
		t.Errorf("Implementation = %q, want %q", d.Implementation, want)
	}
	if d.Driver != floor.Driver {
		t.Errorf("Driver = %q; a rebuild keeps the combination's %q", d.Driver, floor.Driver)
	}
	if d.Capabilities.HasAny(iqkvs.CapVersion | iqkvs.CapValueCAS | iqkvs.CapConditional) {
		t.Error("a capability the composite dropped survived")
	}

	weakExists := iqkvs.ApplyRebuild(fs, iqkvs.Rebuild{
		Wrapper:   "slow",
		Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExists: iqkvs.EmulatedWeak},
	})
	floor = iqkvs.IntersectDescriptors(mem, weakExists)
	assertPanics(t, "a composite raising a level above its weakest member", func() {
		iqkvs.ApplyRebuild(floor, iqkvs.Rebuild{
			Wrapper:   "optimistic",
			Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExists: iqkvs.Native},
		})
	})
}

func TestIntersectTakesTheWeakestOfEverything(t *testing.T) {
	strong := innerStore(iqkvs.CapTTL|iqkvs.CapScan|iqkvs.CapCounter, iqkvs.Native).Descriptor()
	// Both members say how they expire keys, as the driver report requires of a store
	// advertising CapTTL. A member that did not would take expiry out of the
	// combination, and the support level below would have nothing to be.
	strong.Expiration = iqkvs.NativeExact
	strong.TTL.Resolution = time.Nanosecond

	weak := descriptorWith(iqkvs.CapTTL|iqkvs.CapScan, iqkvs.EmulatedWeak)
	weak.Expiration = iqkvs.NativeExact
	weak.TTL.Resolution = time.Nanosecond
	weak.Driver = "other"
	weak.Consistency = iqkvs.Eventual
	weak.Durability = iqkvs.Volatile
	weak.CounterEncoding = iqkvs.DecimalASCII
	weak.Limits = iqkvs.Limits{MaxKeyBytes: 64, MaxValueBytes: 0}
	weak.Scan = iqkvs.ScanDescriptor{MayDuplicate: true}

	d := iqkvs.IntersectDescriptors(strong, weak)

	if d.Capabilities.HasAny(iqkvs.CapCounter) {
		t.Error("a capability only one member has survived the intersection")
	}
	if got := d.SupportFor(iqkvs.CapTTL); got != iqkvs.EmulatedWeak {
		t.Errorf("support = %v, want the weaker of the two", got)
	}
	if d.Consistency != iqkvs.Eventual {
		t.Errorf("consistency = %v, want the weaker", d.Consistency)
	}
	if d.Durability != iqkvs.Volatile {
		t.Errorf("durability = %v, want the weaker", d.Durability)
	}
	if !d.Scan.MayDuplicate {
		t.Error("a scan hazard present in one member was dropped")
	}
	if d.Limits.MaxKeyBytes != 64 {
		t.Errorf("MaxKeyBytes = %d, want the smaller", d.Limits.MaxKeyBytes)
	}
	// Zero means "no known limit", not "zero bytes", so it must not win.
	if d.Limits.MaxValueBytes != 1<<20 {
		t.Errorf("MaxValueBytes = %d; an unknown limit should not override a known one", d.Limits.MaxValueBytes)
	}
}

// Members that encode counters differently cannot share them, so the
// combination has no counters at all.
func TestIntersectDropsCountersWhenEncodingsDiffer(t *testing.T) {
	a := descriptorWith(iqkvs.CapCounter, iqkvs.Native)
	a.CounterEncoding = iqkvs.DecimalASCII
	b := descriptorWith(iqkvs.CapCounter, iqkvs.Native)
	b.CounterEncoding = iqkvs.CounterEncodingNative

	d := iqkvs.IntersectDescriptors(a, b)
	if d.Capabilities.HasAny(iqkvs.CapCounter) {
		t.Error("counters survived across incompatible encodings")
	}
	if d.CounterEncoding != iqkvs.CounterEncodingNone {
		t.Errorf("CounterEncoding = %v", d.CounterEncoding)
	}
}

func TestIntersectOfNothing(t *testing.T) {
	d := iqkvs.IntersectDescriptors()
	if d.Capabilities != 0 {
		t.Error("an empty intersection has capabilities")
	}
}

func assertPanics(t *testing.T, what string, fn func()) {
	t.Helper()
	panicMessage(t, what, fn)
}

// panicMessage runs fn, fails unless it panics with a message identifying the
// package, and returns the message so a caller can ask more of it.
func panicMessage(t *testing.T, what string, fn func()) (msg string) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Errorf("%s did not panic; it is a programming error and must be found at construction", what)
			return
		}
		s, ok := r.(string)
		if !ok {
			return
		}
		if !strings.Contains(s, "iqkvs:") {
			t.Errorf("the panic message does not identify the package: %v", r)
		}
		msg = s
	}()
	fn()
	return ""
}

// A capability is stated in more than one place, and dropping it used to take
// only the bit. The descriptor then carried a watch tier for a store that sends
// no notifications, or an ordered-scan bit for one that enumerates nothing, and
// a caller reading the fields was told something a caller reading the bits was
// not. Checkpoint 4.1b closed this for expiry alone, on the intersection alone.
func TestDroppingACapabilityTakesWhatTheDescriptorSaidAboutIt(t *testing.T) {
	full := iqkvs.CapTTL | iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan |
		iqkvs.CapWatch | iqkvs.CapWatchValues | iqkvs.CapWatchPrev | iqkvs.CapCounter | iqkvs.CapTxn
	inner := func() *minimal {
		s := innerStore(full, iqkvs.Native)
		s.desc.Expiration = iqkvs.NativeExact
		s.desc.TTL = iqkvs.TTLDescriptor{Resolution: time.Millisecond}
		s.desc.Scan = iqkvs.ScanDescriptor{Ordered: true, Snapshot: true, ServerSide: true}
		s.desc.Watch = iqkvs.WatchDescriptor{Tier: iqkvs.WatchRevisioned, ValueBearing: true, PrevBearing: true}
		s.desc.CounterEncoding = iqkvs.DecimalASCII
		s.desc.TxnIsolation = iqkvs.Serializable
		s.desc.Ordering = iqkvs.Bytewise
		return s
	}

	for _, c := range []struct {
		name string
		drop iqkvs.Capability
		kept iqkvs.Capability
	}{
		{"expiry", iqkvs.CapTTL, 0},
		{"enumeration", iqkvs.CapScan, iqkvs.CapOrderedScan | iqkvs.CapConsistentScan},
		{"watching", iqkvs.CapWatch, iqkvs.CapWatchValues | iqkvs.CapWatchPrev},
		{"counters", iqkvs.CapCounter, 0},
		{"transactions", iqkvs.CapTxn, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, entry := range rebuildEntryPoints() {
				t.Run(entry.name, func(t *testing.T) {
					d := entry.apply(inner(), iqkvs.Rebuild{Wrapper: "dropping", Drop: c.drop})
					if claims := d.Claims(); len(claims) > 0 {
						t.Errorf("the descriptor still says: %q", claims)
					}
					if left := d.Capabilities & c.kept; left != 0 {
						t.Errorf("the qualifier bits %v outlived the capability they qualify", left)
					}
				})
			}
		})
	}

	// And the same of an intersection, which removes capabilities by taking
	// what every member has rather than by being told.
	quiet := innerStore(iqkvs.CapExists, iqkvs.Native)
	combined := iqkvs.IntersectDescriptors(iqkvs.Inspect(inner()), iqkvs.Inspect(quiet))
	if claims := combined.Claims(); len(claims) > 0 {
		t.Errorf("the intersection still says: %q", claims)
	}
}

// The rule is enforced where a descriptor is built rather than only where one is
// reported, so that a wrapper cannot hand out a descriptor that contradicts
// itself and a test somewhere else has to notice.
func TestBuildingADescriptorThatContradictsItselfIsRefused(t *testing.T) {
	inner := innerStore(iqkvs.CapExists, iqkvs.Native)

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("a descriptor claiming a watch tier without watches was built")
		}
		if msg, _ := r.(string); !strings.Contains(msg, "does not advertise watching") {
			t.Errorf("the refusal should name what was claimed: %v", r)
		}
	}()
	iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
		Wrapper: "claiming",
		Mutate:  func(d *iqkvs.Descriptor) { d.Watch.Tier = iqkvs.WatchRevisioned },
	})
}

// A wrapper sits above a store and can only take away. Drop, Downgrade and Add
// each refuse to add to what the store promises, in their own terms, and the
// two hooks that are handed the whole descriptor were refused by nothing: a
// wrapper could write a capability into Mutate that Add would have made it
// declare as emulation, raise the consistency of the store it wraps, or publish
// a limit larger than that store accepts. The refusal this function documents
// in its own comment, of a descriptor edited by hand, was one its own hooks
// could carry out.
func TestARebuildCannotStrengthenThroughItsHooks(t *testing.T) {
	inner := func() *minimal {
		s := innerStore(iqkvs.CapExists, iqkvs.EmulatedWeak)
		s.desc.Consistency = iqkvs.Eventual
		s.desc.Durability = iqkvs.DurabilityUnknown
		return s
	}

	for _, c := range []struct {
		name    string
		rebuild iqkvs.Rebuild
		says    string
	}{
		{
			name: "a capability added in Mutate",
			rebuild: iqkvs.Rebuild{Wrapper: "sneaky", Mutate: func(d *iqkvs.Descriptor) {
				d.Capabilities |= iqkvs.CapCounter
				d.Support[iqkvs.CapCounter] = iqkvs.Native
			}},
			says: "in Mutate rather than in Add",
		},
		{
			name: "a support level raised in Mutate",
			rebuild: iqkvs.Rebuild{Wrapper: "optimistic", Mutate: func(d *iqkvs.Descriptor) {
				d.Support[iqkvs.CapExists] = iqkvs.Native
			}},
			says: "raises exists",
		},
		{
			name: "consistency raised in Mutate",
			rebuild: iqkvs.Rebuild{Wrapper: "hopeful", Mutate: func(d *iqkvs.Descriptor) {
				d.Consistency = iqkvs.Linearizable
			}},
			says: "raises consistency",
		},
		{
			name: "a limit raised in Limits",
			rebuild: iqkvs.Rebuild{Wrapper: "generous", Limits: func(l iqkvs.Limits) iqkvs.Limits {
				l.MaxValueBytes *= 2
				return l
			}},
			says: "raises the value limit",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, entry := range rebuildEntryPoints() {
				t.Run(entry.name, func(t *testing.T) {
					defer func() {
						r := recover()
						if r == nil {
							t.Fatal("the rebuild was accepted")
						}
						if msg, _ := r.(string); !strings.Contains(msg, c.says) {
							t.Errorf("the refusal should say %q: %v", c.says, r)
						}
					}()
					entry.apply(inner(), c.rebuild)
				})
			}
		})
	}

	// And what a hook is for still works: clearing a limit publishes that there
	// is no known one, which is weaker than a number rather than stronger.
	d := iqkvs.RebuildDescriptor(inner(), iqkvs.Rebuild{
		Wrapper: "mapping",
		Limits: func(l iqkvs.Limits) iqkvs.Limits {
			l.MaxKeyBytes = 0
			l.ConfigDependent = true
			return l
		},
		Mutate: func(d *iqkvs.Descriptor) { d.Consistency = iqkvs.ConsistencyUnknown },
	})
	if d.Limits.MaxKeyBytes != 0 || !d.Limits.ConfigDependent {
		t.Errorf("a wrapper that cannot know the key limit could not say so: %+v", d.Limits)
	}
}

// A support key may carry several capabilities, and a descriptor then answers
// about one capability through more than one key. Downgrading a bit inside such
// a key left the key at its old level, so the same descriptor said native for
// len and exact len together and emulated for exact len alone, and a caller
// reading either was reading something the other contradicted. The composites
// reach this by design, because they intersect first and downgrade afterwards.
func TestDowngradingABitWeakensEveryKeyThatCarriesIt(t *testing.T) {
	const pair = iqkvs.CapLen | iqkvs.CapExactLen

	inner := func() *minimal {
		s := innerStore(iqkvs.CapLen|iqkvs.CapExactLen|iqkvs.CapExists, iqkvs.Native)
		s.desc.Support[pair] = iqkvs.Native
		return s
	}

	for _, entry := range rebuildEntryPoints() {
		t.Run(entry.name, func(t *testing.T) {
			d := entry.apply(inner(), iqkvs.Rebuild{
				Wrapper:   "counting",
				Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExactLen: iqkvs.EmulatedWeak},
			})
			if got := d.SupportFor(iqkvs.CapExactLen); got != iqkvs.EmulatedWeak {
				t.Errorf("the downgraded capability is %v", got)
			}
			if got := d.SupportFor(pair); got != iqkvs.EmulatedWeak {
				t.Errorf("the pair carrying it is %v, so the descriptor answers two things "+
					"about the same capability", got)
			}
		})
	}

	// And the refusal of a raise reads the pair the same way: a key whose
	// weakest bit is emulated cannot be raised to native through the pair.
	weakened := innerStore(iqkvs.CapLen|iqkvs.CapExactLen, iqkvs.EmulatedWeak)
	weakened.desc.Support[pair] = iqkvs.EmulatedWeak
	defer func() {
		if r := recover(); r == nil {
			t.Error("a raise through a multi-bit key was accepted")
		}
	}()
	iqkvs.RebuildDescriptor(weakened, iqkvs.Rebuild{
		Wrapper:   "optimistic",
		Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{pair: iqkvs.Native},
	})
}
