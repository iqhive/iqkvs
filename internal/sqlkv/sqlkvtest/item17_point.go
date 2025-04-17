package sqlkvtest

import (
	"context"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// pointInvokers are the foundation's operations as the retry audit calls
// them.
func pointInvokers() []AuditInvoker {
	return []AuditInvoker{
		{Op: "Get", Run: func(ctx context.Context, s *sqlkv.Store) error { _, _, err := s.Get(ctx, "k"); return err }},
		{Op: "View", Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.View(ctx, "k", func([]byte) error { return nil })
			return err
		}},
		{Op: "Set", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.Set(ctx, "k", []byte("v")) }},
		{Op: "Delete", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.Delete(ctx, "k") }},
		{Op: "Ping", Run: func(ctx context.Context, s *sqlkv.Store) error { return s.Ping(ctx) }},
	}
}
