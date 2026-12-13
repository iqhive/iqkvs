package mirror_test

import (
	"context"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/mirror"
)

// TestPingReportsEitherMembersFailure is asked under both policies, because
// under AckPrimary the secondary's failure was counted as a write that failed
// there and the pair said it was healthy.
func TestPingReportsEitherMembersFailure(t *testing.T) {
	for _, ack := range []mirror.Acknowledgement{mirror.AckBoth, mirror.AckPrimary} {
		for _, down := range []string{"primary", "secondary"} {
			t.Run(ack.String()+"/"+down, func(t *testing.T) {
				members := map[string]*kvtest.Faulty{
					"primary":   kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{}),
					"secondary": kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{}),
				}
				s := mirror.New(members["primary"], members["secondary"], mirror.WithAcknowledgement(ack))
				defer func() { _ = s.Close() }()
				if err := s.Ping(t.Context()); err != nil {
					t.Errorf("two healthy members: %v", err)
				}
				members[down].Partition()
				if err := s.Ping(t.Context()); !errors.Is(err, iqkvs.ErrUnavailable) {
					t.Errorf("Ping returned %v with the %s down", err, down)
				}
				if n := s.SecondaryFailures(); n != 0 {
					t.Errorf("a ping was counted as %d failed writes", n)
				}
			})
		}
	}
}

// failingSet answers every Set with one error.
type failingSet struct {
	*kvtest.Fake
	err error
}

func (f *failingSet) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(f) }

func (f *failingSet) Set(context.Context, string, []byte) error { return f.err }

func TestAnAmbiguousMemberIsNotHiddenByTheOther(t *testing.T) {
	refused := &iqkvs.OpError{Operation: iqkvs.OpSet, Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff, Err: iqkvs.ErrUnavailable}
	lost := &iqkvs.OpError{Operation: iqkvs.OpSet, Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryUnsafe, Ambiguous: true, Err: iqkvs.ErrTimeout}
	for name, errs := range map[string][2]error{
		"on the primary":   {lost, refused},
		"on the secondary": {refused, lost},
	} {
		t.Run(name, func(t *testing.T) {
			s := mirror.New(
				&failingSet{kvtest.NewFake(kvtest.FakeOptions{}), errs[0]},
				&failingSet{kvtest.NewFake(kvtest.FakeOptions{}), errs[1]},
			)
			defer func() { _ = s.Close() }()
			err := s.Set(t.Context(), "k", []byte("v"))
			if !iqkvs.IsAmbiguous(err) || iqkvs.IsRetryable(err) {
				t.Errorf("ambiguous=%v retryable=%v: %v", iqkvs.IsAmbiguous(err), iqkvs.IsRetryable(err), err)
			}
			if !errors.Is(err, iqkvs.ErrTimeout) || !errors.Is(err, iqkvs.ErrUnavailable) {
				t.Errorf("a member's failure was dropped: %v", err)
			}
		})
	}
}
