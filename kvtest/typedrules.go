package kvtest

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// TypedCapabilityRules runs the rules the codec contract states about a value
// transformer, over whatever store the factory builds.
//
// The rules were checked once, against a map written beside the wrapper in the
// same package as the rule, so what they decided was that the code agreed with
// a list somebody typed next to it. They are checked here instead because a
// rule about what a backend can no longer do is a rule about a backend: a
// transforming codec over bytes is still a codec whose typed store is an
// [iqkvs.Store], so this runs in front of Redis, memcached and etcd as well as
// in front of the in-memory engines.
//
// Each capability is decided twice, once through a codec that changes nothing
// and once through one that changes every byte, because what the rule says is
// that the transformation is what costs the capability. A store that does not
// have the capability at all decides nothing about it and is skipped by name,
// so a run over a store without counters says so rather than passing quietly.
func TypedCapabilityRules(t *testing.T, factory Factory) {
	t.Helper()

	for _, rule := range typedRules() {
		t.Run(rule.name, func(t *testing.T) {
			bare := iqkvs.Inspect(factory(t))
			if !bare.Capabilities.Has(rule.cap) {
				t.Skipf("the store does not advertise %v, so a codec cannot cost it", rule.cap)
			}

			identity := iqkvs.Typed(factory(t), identityBytes{})
			transforming := iqkvs.Typed(factory(t), transformingBytes{})

			if !identity.Descriptor().Capabilities.Has(rule.cap) {
				t.Errorf("%v was dropped by a codec that changes nothing, and %s", rule.cap, rule.why)
			}
			if kept := transforming.Descriptor().Capabilities.Has(rule.cap); kept != rule.survives {
				switch {
				case rule.survives:
					t.Errorf("%v was dropped by a codec that transforms, and %s", rule.cap, rule.why)
				default:
					t.Errorf("%v survived a codec that transforms, and %s", rule.cap, rule.why)
				}
			}

			// The descriptor is half of it. The other half is what happens to a
			// caller who ignores the descriptor and calls the method, which for
			// a dropped capability must be a refusal rather than an operation
			// on bytes the backend can no longer read.
			ctx := t.Context()
			err := rule.call(ctx, transforming)
			switch {
			case rule.survives && errors.Is(err, iqkvs.ErrUnsupported):
				t.Errorf("%v is advertised through a transforming codec and refused when called", rule.cap)
			case !rule.survives && !errors.Is(err, iqkvs.ErrUnsupported):
				t.Errorf("%v is dropped by a transforming codec and the method did not refuse: %v",
					rule.cap, err)
			}
		})
	}
}

// typedRule is one capability and what a transformation does to it.
type typedRule struct {
	name string
	cap  iqkvs.Capability
	// survives is whether the capability is still advertised through a codec
	// that changes the bytes.
	survives bool
	// why is the reason, in the words the rule is argued in.
	why string
	// call reaches the capability's method, so that what the descriptor says
	// and what a caller gets are decided together.
	call func(context.Context, *iqkvs.TypedStore[[]byte]) error
}

// typedRules returns the rules, which are the codec contract's four plus the ones its
// wording leaves implicit: a transformation costs a capability when the backend
// has to read the bytes to perform it, and costs nothing when it does not.
func typedRules() []typedRule {
	const key = "typed-rules"
	value := []byte("v")

	return []typedRule{
		{
			name: "CountersGo", cap: iqkvs.CapCounter, survives: false,
			why: "adding to an encoding is not adding to the value",
			call: func(ctx context.Context, s *iqkvs.TypedStore[[]byte]) error {
				_, err := s.Increment(ctx, key, 1, 0)
				return err
			},
		},
		{
			name: "ValueComparisonGoes", cap: iqkvs.CapValueCAS, survives: false,
			why: "two encodings of one value need not be identical, and one encoding may match two values",
			call: func(ctx context.Context, s *iqkvs.TypedStore[[]byte]) error {
				_, err := s.CompareAndSwapValue(ctx, key, value, value, iqkvs.WriteOptions{})
				return err
			},
		},
		{
			name: "BorrowedReadsGo", cap: iqkvs.CapView, survives: false,
			why: "there is nothing stored to lend, only bytes to decode into something new",
			call: func(ctx context.Context, s *iqkvs.TypedStore[[]byte]) error {
				_, err := s.View(ctx, key, func([]byte) error { return nil })
				return err
			},
		},
		{
			name: "ImagesGo", cap: iqkvs.CapImage, survives: false,
			why: "an image of encoded bytes restored into a differently typed store decodes into nonsense",
			call: func(ctx context.Context, s *iqkvs.TypedStore[[]byte]) error {
				return s.SaveImage(ctx, io.Discard)
			},
		},
		{
			name: "VersionComparisonSurvives", cap: iqkvs.CapVersion, survives: true,
			why: "a version identifies a state of the key, whatever the value was written as",
			call: func(ctx context.Context, s *iqkvs.TypedStore[[]byte]) error {
				_, _, err := s.GetVersioned(ctx, key)
				return err
			},
		},
		{
			name: "ExpirySurvives", cap: iqkvs.CapTTL, survives: true,
			why: "an expiry belongs to the key rather than to what the value says",
			call: func(ctx context.Context, s *iqkvs.TypedStore[[]byte]) error {
				return s.SetTTL(ctx, key, value, time.Hour)
			},
		},
		{
			name: "BatchesSurvive", cap: iqkvs.CapBatch, survives: true,
			why: "each value in a batch is encoded and decoded on its own",
			call: func(ctx context.Context, s *iqkvs.TypedStore[[]byte]) error {
				_, err := s.GetMany(ctx, []string{key}, nil)
				return err
			},
		},
		{
			name: "EnumerationSurvives", cap: iqkvs.CapScan, survives: true,
			why: "keys are unchanged and the values an enumeration yields are decoded",
			call: func(ctx context.Context, s *iqkvs.TypedStore[[]byte]) error {
				for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Limit: 1}) {
					return err
				}
				return nil
			},
		},
		{
			name: "WatchesSurvive", cap: iqkvs.CapWatch, survives: true,
			why: "an event's value is decoded before a subscriber sees it",
			call: func(ctx context.Context, s *iqkvs.TypedStore[[]byte]) error {
				// Cancelled before it is read, because what is asked here is
				// whether the subscription is offered at all: a live one waits
				// for a change that this never makes, and waiting for it would
				// be waiting for ever.
				watchCtx, cancel := context.WithCancel(ctx)
				cancel()
				for _, err := range s.Watch(watchCtx, iqkvs.WatchOptions{Prefix: key}) {
					if errors.Is(err, context.Canceled) {
						return nil
					}
					return err
				}
				return nil
			},
		},
		{
			name: "SizesSurvive", cap: iqkvs.CapLen, survives: true,
			why: "a count of keys does not depend on what the values hold",
			call: func(ctx context.Context, s *iqkvs.TypedStore[[]byte]) error {
				_, err := s.Len(ctx)
				return err
			},
		},
		{
			name: "PrefixOperationsSurvive", cap: iqkvs.CapPrefixDelete, survives: true,
			why: "a prefix is a fact about keys, which a value codec does not touch",
			call: func(ctx context.Context, s *iqkvs.TypedStore[[]byte]) error {
				return s.DeletePrefix(ctx, key)
			},
		},
	}
}

// identityBytes is the codec the rules are decided against on the other side.
type identityBytes struct{}

// Encode appends the value unchanged.
func (identityBytes) Encode(dst, v []byte) ([]byte, error) { return append(dst, v...), nil }

// Decode returns a copy, because a codec must not retain what it is given.
func (identityBytes) Decode(src []byte) ([]byte, error) {
	out := make([]byte, len(src))
	copy(out, src)
	return out, nil
}

// Identity reports that this codec passes bytes through unchanged.
func (identityBytes) Identity() bool { return true }
