package sqlite

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ncruces/go-sqlite3"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// The pragmas every connection sets and then reads back. Each is a constant:
// the values are this driver's, not the caller's.
const (
	// synchronous=FULL makes every commit an fsync, which is what the
	// descriptor's Fsynced says. ncruces compiles SQLite with WAL
	// synchronous defaulting to NORMAL, so a connection that did not set it
	// would read back 1.
	sqlSetSynchronous = "PRAGMA synchronous = FULL"
	sqlGetSynchronous = "PRAGMA synchronous"
	wantSynchronous   = "2"

	// journal_size_limit truncates the WAL back to 64 MiB after a
	// checkpoint, so that one burst of writes does not leave the file at
	// its largest for the life of the process.
	sqlSetJournalSizeLimit = "PRAGMA journal_size_limit = 67108864"
	sqlGetJournalSizeLimit = "PRAGMA journal_size_limit"
	wantJournalSizeLimit   = "67108864"

	// trusted_schema=OFF stops a schema somebody else wrote from running
	// functions with side effects through a view or a trigger.
	sqlSetTrustedSchema = "PRAGMA trusted_schema = OFF"
	sqlGetTrustedSchema = "PRAGMA trusted_schema"
	wantTrustedSchema   = "0"

	// query_only=ON makes a reader refuse to write, so a defect that sends a
	// write to a reader fails rather than taking a second writer's lock.
	sqlSetQueryOnly = "PRAGMA query_only = ON"
	sqlGetQueryOnly = "PRAGMA query_only"
	wantQueryOnly   = "1"

	sqlGetBusyTimeout = "PRAGMA busy_timeout"
	sqlGetJournalMode = "PRAGMA journal_mode"
	sqlSetJournalWAL  = "PRAGMA journal_mode = WAL"
)

// configure sets a connection's pragmas and reads each back. A pragma that
// does not read back as set refuses Open, naming it: the descriptor promises
// what these say, and a connection that does not deliver it is not one to
// hand out.
func configure(conn *sqlite3.Conn, role sqlkv.Role, cfg nativeConfig) error {
	if err := conn.BusyTimeout(cfg.busyTimeout); err != nil {
		return err
	}
	if err := conn.Exec(sqlSetSynchronous); err != nil {
		return err
	}
	if err := readBack(conn, sqlGetSynchronousID, sqlGetSynchronous, wantSynchronous); err != nil {
		return err
	}
	if err := conn.Exec(sqlSetJournalSizeLimit); err != nil {
		return err
	}
	if err := readBack(conn, sqlGetJournalSizeLimitID, sqlGetJournalSizeLimit, wantJournalSizeLimit); err != nil {
		return err
	}
	if err := conn.Exec(sqlSetTrustedSchema); err != nil {
		return err
	}
	if err := readBack(conn, sqlGetTrustedSchemaID, sqlGetTrustedSchema, wantTrustedSchema); err != nil {
		return err
	}
	if role == sqlkv.RoleRead {
		if err := conn.Exec(sqlSetQueryOnly); err != nil {
			return err
		}
		if err := readBack(conn, sqlGetQueryOnlyID, sqlGetQueryOnly, wantQueryOnly); err != nil {
			return err
		}
	}
	busy := strconv.FormatInt(int64((cfg.busyTimeout+time.Millisecond-1)/time.Millisecond), 10)
	if err := readBack(conn, sqlGetBusyTimeoutID, sqlGetBusyTimeout, busy); err != nil {
		return err
	}

	mode, err := sqlGetJournalModeID.text(conn)
	if err != nil {
		return err
	}
	want := "wal"
	if cfg.memory {
		want = "memory"
	}
	if !strings.EqualFold(mode, want) {
		return driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: sqlite: the database's journal mode is %q, not %q; open it once with Create, which sets WAL, or run %s as its administrator",
			iqkvs.ErrInvalidArgument, mode, want, sqlSetJournalWAL))
	}
	return nil
}

// readBack reads a pragma and refuses a value other than want, naming the
// pragma.
func readBack(conn *sqlite3.Conn, id internalSQL, name, want string) error {
	got, err := id.text(conn)
	if err != nil {
		return err
	}
	if got != want {
		return driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: sqlite: %s reads back %q, not %q", iqkvs.ErrInvalidArgument, name, got, want))
	}
	return nil
}
