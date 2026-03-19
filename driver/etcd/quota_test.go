package etcd

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.etcd.io/etcd/server/v3/embed"

	"github.com/iqhive/iqkvs"
)

// TestAWriteRefusedForTheQuotaMayHaveBeenApplied decides the classification of
// the refusal etcd gives a write once its backend quota is exhausted.
//
// etcd refuses a write for its quota in three places, and the client sees the
// same error from each: before proposing it, while applying it once the alarm
// is raised, and after applying it, for the write that crossed the quota, which
// the server's applier stores and then reports as refused (quotaApplierV3 in
// server/etcdserver/apply/apply.go at v3.6.14). So a write that was sent and
// met the refusal may have been applied, which is what ambiguous means, and it
// must not be retried automatically: it was classified as full, never to be
// retried and not ambiguous, which told a caller the write had certainly not
// happened.
//
// A write that never left is not in doubt: it certainly was not applied, and
// the same write succeeds once an operator has given the cluster room, so it
// is full and to be retried after a pause. That is the write whose lease the
// cluster refused to grant, which the driver asks for before it sends the
// write; see the test below. A read never meets the refusal, and keeps full and
// never to be retried.
func TestAWriteRefusedForTheQuotaMayHaveBeenApplied(t *testing.T) {
	for _, native := range []error{rpctypes.ErrNoSpace, rpctypes.ErrGRPCNoSpace} {
		for _, row := range []struct {
			name          string
			isWrite, sent bool
			retry         iqkvs.RetryClass
			ambiguous     bool
		}{
			{"SentWrite", true, true, iqkvs.RetryUnsafe, true},
			{"UnsentWrite", true, false, iqkvs.RetryBackoff, false},
			{"Read", false, true, iqkvs.RetryNever, false},
		} {
			t.Run(fmt.Sprintf("%T/%s", native, row.name), func(t *testing.T) {
				got := classify(native, row.isWrite, row.sent)
				if got.Kind != iqkvs.KindCapacity || got.Retry != row.retry || got.Ambiguous != row.ambiguous {
					t.Errorf("classified as %v, retry class %v, ambiguous %v; want %v, %v, ambiguous %v",
						got.Kind, got.Retry, got.Ambiguous, iqkvs.KindCapacity, row.retry, row.ambiguous)
				}
			})
		}
	}
}

// TestAClusterOutOfQuotaRefusesAWriteAsOneThatMayHaveBeenApplied drives the
// refusal from a real member whose quota is smaller than anything it could
// store, so that every write that stores data is refused for it.
//
// The refusal here is the one made before the write is proposed, so this
// write was not applied; what the test decides is that the refusal reaches a
// caller as the classification above, through the client library and the
// store, and not that etcd applied it. The write the server applies and then
// refuses is the one that crosses the quota while another is in flight, which
// is a race nothing here can make happen on demand.
func TestAClusterOutOfQuotaRefusesAWriteAsOneThatMayHaveBeenApplied(t *testing.T) {
	t.Parallel()
	store := openOutOfQuota(t)
	ctx := t.Context()

	err := store.Set(ctx, "k", []byte("v"))
	if !errors.Is(err, rpctypes.ErrNoSpace) {
		t.Fatalf("a write to a member whose quota is exhausted came back as %v rather than the quota's refusal", err)
	}
	var opErr *iqkvs.OpError
	ok := errors.As(err, &opErr)
	if !ok {
		t.Fatalf("the refusal is not an *OpError: %v", err)
	}
	if opErr.Kind != iqkvs.KindCapacity {
		t.Errorf("the refusal is classified as %v, want %v", opErr.Kind, iqkvs.KindCapacity)
	}
	if !iqkvs.IsAmbiguous(err) {
		t.Error("a write the cluster may have applied before refusing it is reported as one that certainly did not happen")
	}
	if iqkvs.IsRetryable(err) {
		t.Error("a write that may have been applied is reported as one to retry")
	}
	if opErr.Retry != iqkvs.RetryUnsafe {
		t.Errorf("the refusal carries retry class %v, want %v", opErr.Retry, iqkvs.RetryUnsafe)
	}

	// A read is not a write, and the quota refuses no read.
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Errorf("a read of a member whose quota is exhausted failed: %v", err)
	}
}

// TestAWriteWhoseLeaseTheQuotaRefusedMayBeRetried drives the refusal of a
// write with an expiry from a member whose quota is exhausted.
//
// The driver grants the write's lease before it sends the write, and the
// cluster refuses the grant for its quota, so the write never left: it is
// certainly not applied, and the same write succeeds once an operator has
// given the cluster room. It was classified as full and never to be retried,
// which had a write-back tier drop a write it had acknowledged and a retrying
// wrapper give up on one it could have made. A grant refused for the quota may
// still have created a lease, which carries no key and expires on its own.
func TestAWriteWhoseLeaseTheQuotaRefusedMayBeRetried(t *testing.T) {
	t.Parallel()
	store := openOutOfQuota(t)
	ctx := t.Context()

	for _, row := range []struct {
		name  string
		write func() error
	}{
		{"SetTTL", func() error { return store.SetTTL(ctx, "ttl", []byte("v"), time.Minute) }},
		{"CreateWithAnExpiry", func() error {
			_, err := store.Create(ctx, "created", []byte("v"), iqkvs.WriteOptions{TTL: time.Minute})
			return err
		}},
		{"SetManyWithAnExpiry", func() error {
			return store.SetMany(ctx, []iqkvs.SetItem{{Key: "many", Value: []byte("v"), TTL: time.Minute}})
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			err := row.write()
			if !errors.Is(err, rpctypes.ErrNoSpace) {
				t.Fatalf("a write with an expiry to a member whose quota is exhausted came back as %v rather than the quota's refusal", err)
			}
			var opErr *iqkvs.OpError
			ok := errors.As(err, &opErr)
			if !ok {
				t.Fatalf("the refusal is not an *OpError: %v", err)
			}
			if opErr.Kind != iqkvs.KindCapacity || opErr.Retry != iqkvs.RetryBackoff || opErr.Ambiguous {
				t.Errorf("the refusal is classified as %v, retry class %v, ambiguous %v; want %v, %v, not ambiguous",
					opErr.Kind, opErr.Retry, opErr.Ambiguous, iqkvs.KindCapacity, iqkvs.RetryBackoff)
			}
			if !iqkvs.IsRetryable(err) {
				t.Error("a write that was never sent, and that the cluster takes once it has room, is reported as not worth retrying")
			}
		})
	}

	for _, key := range []string{"ttl", "created", "many"} {
		if _, found, err := store.Get(ctx, key); err != nil || found {
			t.Errorf("a write whose lease was refused is found (%v) or its read failed (%v), so it was not refused before it was sent", found, err)
		}
	}
}

// openOutOfQuota starts a member whose quota is smaller than anything it could
// store, so that every write that stores data, and every lease grant, is
// refused for it, and opens a store over it.
func openOutOfQuota(tb testing.TB) *Store {
	tb.Helper()
	node, err := startMemberWith(fmt.Sprintf("quota-%d", prefixCounter.Add(1)), freePorts(2), "",
		func(cfg *embed.Config) { cfg.QuotaBackendBytes = 1 })
	if err != nil {
		tb.Skipf("a member with a quota of its own would not start: %v", err)
	}
	tb.Cleanup(node.close)
	h := &harness{endpoints: []string{node.Endpoint()}}
	return h.open(tb)
}
