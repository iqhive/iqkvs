package sqlkvtest

import (
	"context"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// batchInvokers are the batches-txn group's core operations as the retry
// audit calls them: the batches, the atomic batches and Txn.
func batchInvokers() []AuditInvoker {
	items := []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2"), TTL: time.Minute}}
	txn := func(tx iqkvs.Tx) error {
		if _, _, err := tx.Get("a"); err != nil {
			return err
		}
		if err := tx.Set("b", []byte("2"), iqkvs.WriteOptions{TTL: time.Minute}); err != nil {
			return err
		}
		return tx.Delete("c")
	}
	return []AuditInvoker{
		{Op: "GetMany", Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.GetMany(ctx, []string{"a", "b"}, nil)
			return err
		}},
		{Op: "SetMany", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.SetMany(ctx, items) }},
		{Op: "DeleteMany", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.DeleteMany(ctx, []string{"a", "b"}) }},
		{Op: "AtomicSetMany", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.AtomicSetMany(ctx, items) }},
		{Op: "AtomicDeleteMany", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			return s.AtomicDeleteMany(ctx, []string{"a", "b"})
		}},
		{Op: "Txn", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.Txn(ctx, txn) }},
		{Op: "TxnWithOptions", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			return s.TxnWithOptions(ctx, iqkvs.TxnOptions{MaxAttempts: 2}, txn)
		}},
	}
}
