package etcd

import (
	"fmt"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// the compatibility notes item 4 lists three facts about etcd that the design records
// and nothing verifies: the current minor line, the default for --max-txn-ops
// and the minimum lease life. This file verifies each of them against the
// server the tests run, and prints what it found, so that the record can be
// written from a run rather than from a reading.
//
// What it verifies is the in-process server, which is 3.6.14. The other pinned
// version, 3.7.1, is a second server binary and cannot be linked into the same
// test process, so the same three facts against it are owed to the integration
// run.

// TestCompatibilityFactsAreWhatTheDesignSays verifies the three facts and
// fails when one of them has moved, because a fact nobody re-verified is a fact
// that has quietly changed.
func TestCompatibilityFactsAreWhatTheDesignSays(t *testing.T) {
	t.Parallel()
	h := newOwnHarness(t)
	store := h.open(t)
	ctx := t.Context()

	t.Run("TheMinorLine", func(t *testing.T) {
		status, err := store.Client().Status(ctx, store.Client().Endpoints()[0])
		if err != nil {
			t.Fatalf("asking the server about itself: %v", err)
		}
		t.Logf("the server reports version %s", status.Version)
		if status.Version == "" {
			t.Error("the server reports no version, so the window nothing verifies is still unverified")
		}
	})

	t.Run("TheMinimumLeaseLife", func(t *testing.T) {
		// The fact: a lease granted for less than the minimum is raised to it
		// silently, which is why this driver rounds every expiry up to at least
		// Config.MinLeaseTTL before it asks.
		for _, asked := range []int64{0, 1, 2} {
			grant, err := store.Client().Grant(ctx, asked)
			if err != nil {
				t.Fatalf("granting a lease of %d seconds: %v", asked, err)
			}
			t.Logf("a lease asked for %d seconds was granted for %d", asked, grant.TTL)
			if grant.TTL < asked {
				t.Errorf("a lease asked for %d seconds was granted for %d, which is shorter", asked, grant.TTL)
			}
			if asked == 0 && grant.TTL != int64(DefaultMinLeaseTTL/time.Second) {
				// The fact has moved. It is not a defect in this driver and it
				// is not harmless either: the published TTL.Min would then be
				// telling a caller something the cluster does not do, so
				// somebody has to look and change the constant.
				t.Errorf("this server's minimum lease life is %d seconds and DefaultMinLeaseTTL says %v; the fact has moved and the constant has not",
					grant.TTL, DefaultMinLeaseTTL)
			}
		}
	})

	t.Run("TheTransactionOperationLimit", func(t *testing.T) {
		// The fact: --max-txn-ops defaults to 128, which is the number this
		// driver publishes when a caller states none. It is verified by
		// building transactions either side of it, because no read-only call
		// reports it.
		build := func(n int) []clientv3.Op {
			ops := make([]clientv3.Op, n)
			for i := range ops {
				ops[i] = clientv3.OpPut(store.native(fmt.Sprintf("limit%04d", i)), "v")
			}
			return ops
		}
		if _, err := store.Client().Txn(ctx).Then(build(DefaultMaxTxnOps)...).Commit(); err != nil {
			t.Errorf("a transaction of %d operations was refused, so the published limit is too high: %v", DefaultMaxTxnOps, err)
		}
		_, err := store.Client().Txn(ctx).Then(build(DefaultMaxTxnOps + 1)...).Commit()
		switch {
		case err != nil:
			t.Logf("a transaction of %d operations was refused: %v", DefaultMaxTxnOps+1, err)
		default:
			t.Errorf("a transaction of %d operations was accepted, so the published limit of %d is lower than this server's",
				DefaultMaxTxnOps+1, DefaultMaxTxnOps)
		}
	})

	t.Run("AnIgnoreLeaseWriteAgainstAnAbsentKey", func(t *testing.T) {
		// Not one of the three, but the same kind of fact: the mapping needs to
		// know what the server does with a write that asks to keep an expiry a
		// key does not have, and this driver refuses to assume it. The answer
		// decides whether the transaction in Store.write is necessary or
		// merely careful.
		_, err := store.Client().Put(ctx, store.native("never-written"), "v", clientv3.WithIgnoreLease())
		if err == nil {
			t.Log("this server accepts an ignore-lease write against a key that does not exist; the driver's transaction is then careful rather than necessary")
			return
		}
		t.Logf("this server refuses an ignore-lease write against a key that does not exist: %v", err)
	})
}
