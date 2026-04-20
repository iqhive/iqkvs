package sqlite_test

import "github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"

// scanHooks sets the scans group's hooks on the suite's subject. The
// foundation sets none.
func scanHooks(*sqlkvtest.Hooks) {}
