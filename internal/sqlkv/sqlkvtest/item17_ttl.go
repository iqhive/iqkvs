package sqlkvtest

import (
	"context"
	"time"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// ttlInvokers are the ttl-point group's core operations as the retry audit
// calls them.
func ttlInvokers() []AuditInvoker {
	return []AuditInvoker{
		{Op: "SetTTL", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			return s.SetTTL(ctx, "k", []byte("v"), time.Minute)
		}},
		{Op: "Exists", Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.Exists(ctx, "k"); return err }},
		{Op: "Expiration", Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.Expiration(ctx, "k"); return err }},
		{Op: "Touch", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.Touch(ctx, "k", time.Minute)
			return err
		}},
		{Op: "GetAndTouch", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, _, err := s.GetAndTouch(ctx, "k", time.Minute)
			return err
		}},
		{Op: "Persist", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.Persist(ctx, "k"); return err }},
		{Op: "Sweep", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.Sweep(ctx, 10); return err }},
	}
}
