package sqlkvtest

import (
	"context"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// versionsInvokers are the versions group's core operations as the retry
// audit calls them.
func versionsInvokers() []AuditInvoker {
	version := func(s *sqlkv.Store) iqkvs.Version {
		return iqkvs.Version{Driver: s.Spec().Driver, Token: sqlkv.AppendToken(nil, s.Tag(), 7, 1)}
	}
	return []AuditInvoker{
		{Op: "GetVersioned", Run: func(ctx context.Context, s *sqlkv.Store) error { _, _, err := s.GetVersioned(ctx, "k"); return err }},
		{Op: "Revision", Run: func(ctx context.Context, s *sqlkv.Store) error { _, _, err := s.Revision(ctx, "k"); return err }},
		{Op: "Create", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.Create(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{Op: "Replace", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.Replace(ctx, "k", []byte("v"), iqkvs.WriteOptions{PreserveTTL: true})
			return err
		}},
		{Op: "CompareAndSwap", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, _, err := s.CompareAndSwap(ctx, "k", version(s), []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{Op: "CompareAndSwapValue", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.CompareAndSwapValue(ctx, "k", []byte("old"), []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{Op: "CompareAndDelete", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.CompareAndDelete(ctx, "k", version(s))
			return err
		}},
		{Op: "Increment", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.Increment(ctx, "k", 1, 0)
			return err
		}},
		{Op: "Swap", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, _, err := s.Swap(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
	}
}
