package sqlite_test

import (
	"context"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
)

// ttlHooks sets the ttl-point group's hooks on the suite's subject: Sweep,
// and Hold, a raw connection that rewrites a row inside BEGIN IMMEDIATE and
// holds the write lock until it commits.
func ttlHooks(h *sqlkvtest.Hooks) {
	h.Sweep = func(ctx context.Context, st iqkvs.Store, limit int) (int, error) {
		return st.(*sqlite.Store).Sweep(ctx, limit)
	}
	h.Hold = func(tb testing.TB, st iqkvs.Store, key string, value []byte) func() error {
		tb.Helper()
		ctx := tb.Context()
		ses, err := raw{path: st.(*sqlite.Store).Path()}.Session(ctx)
		if err != nil {
			tb.Fatal(err)
		}
		if _, err := ses.Exec(ctx, "BEGIN IMMEDIATE"); err != nil {
			_ = ses.Close()
			tb.Fatal(err)
		}
		if _, err := ses.Exec(ctx, `UPDATE "`+sqlite.DefaultTable+`" SET v = ?, ver = ver + 1, exp = NULL WHERE k = ?`,
			value, []byte(key)); err != nil {
			_ = ses.Close()
			tb.Fatal(err)
		}
		return func() error {
			_, err := ses.Exec(ctx, "COMMIT")
			return errors.Join(err, ses.Close())
		}
	}
}
