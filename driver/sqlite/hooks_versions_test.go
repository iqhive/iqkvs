package sqlite_test

import (
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
)

// versionsHooks sets the versions group's hooks on the suite's subject: the
// counter's fallback count, for the guard's differential.
func versionsHooks(h *sqlkvtest.Hooks) {
	h.CounterFallbacks = func(st iqkvs.Store) int64 { return sqlite.CounterFallbacks(st.(*sqlite.Store)) }
}
