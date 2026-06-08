package sqlite

import (
	"context"

	"github.com/iqhive/iqkvs"
)

// Txn runs fn in a transaction: BEGIN IMMEDIATE on the one writer, fn's reads
// on that connection and its writes buffered, then applied in key order and
// committed. Every transaction runs alone, so the descriptor publishes
// Serializable. fn runs again only when the attempt conflicted, bounded by
// Config.TxnAttempts; it must reach the store only through its Tx, because a
// write through the store itself waits for the writer the transaction holds.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error { return s.core.Txn(ctx, fn) }

// TxnWithOptions runs fn in a transaction as Txn does, bounded by
// o.MaxAttempts.
func (s *Store) TxnWithOptions(ctx context.Context, o iqkvs.TxnOptions, fn func(iqkvs.Tx) error) error {
	return s.core.TxnWithOptions(ctx, o, fn)
}

// AtomicSetMany writes every item or none, in one BEGIN IMMEDIATE
// transaction. An invalid item, or a batch beyond Config.MaxBatchOps or
// MaxBatchBytes, refuses the whole batch before anything is written.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return s.core.AtomicSetMany(ctx, items)
}

// AtomicDeleteMany removes every key or none, as AtomicSetMany writes.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	return s.core.AtomicDeleteMany(ctx, keys)
}
