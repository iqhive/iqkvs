package sqlkvtest

import (
	"context"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// scanInvokers are the scans group's core operations as the retry audit
// calls them.
func scanInvokers() []AuditInvoker {
	walk := func(o iqkvs.ScanOptions) func(ctx context.Context, s *sqlkv.Store) error {
		return func(ctx context.Context, s *sqlkv.Store) error {
			for _, err := range s.Scan(ctx, o) {
				if err != nil {
					return err
				}
			}
			return nil
		}
	}
	return []AuditInvoker{
		{Op: "Scan", Run: walk(iqkvs.ScanOptions{Prefix: "k", Values: true, Limit: 10})},
		{Op: "ScanConsistent", Run: walk(iqkvs.ScanOptions{Prefix: "k", Values: true, Limit: 10, Consistent: true})},
		{Op: "Keys", Run: func(ctx context.Context, s *sqlkv.Store) error {
			for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Start: "a", End: "z", Direction: iqkvs.Reverse, Unbounded: true}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
		{Op: "Len", Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.Len(ctx); return err }},
		{Op: "Bytes", Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.Bytes(ctx); return err }},
		{Op: "LenPrefix", Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.LenPrefix(ctx, "k"); return err }},
		{Op: "Clear", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.Clear(ctx) }},
		{Op: "DeletePrefix", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.DeletePrefix(ctx, "k") }},
	}
}
