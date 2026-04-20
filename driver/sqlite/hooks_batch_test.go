package sqlite_test

import "github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"

// batchHooks sets the batches-txn group's hooks on the suite's subject. The
// foundation sets none.
func batchHooks(*sqlkvtest.Hooks) {}
