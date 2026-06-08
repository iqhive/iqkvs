package sqlite

import (
	"errors"

	"github.com/ncruces/go-sqlite3"
)

// internalSQL is one of this driver's own statements outside the catalogue:
// the transaction statements every connection prepares, the pragmas it sets
// and reads back, and the layout guard's reads.
//
// They are named rather than passed around as text so that every call that
// hands SQL to ncruces in this package passes a constant, which is the rule
// the lint holds the SQL drivers to: the text a driver runs is a constant, a
// rendered catalogue statement, or the DDL execDDL runs. A name lets a helper
// take "which statement" without taking "which text".
type internalSQL uint8

// The statements.
const (
	sqlBeginID internalSQL = iota + 1
	sqlBeginImmediateID
	sqlCommitID
	sqlRollbackID
	sqlGetSynchronousID
	sqlGetJournalSizeLimitID
	sqlGetTrustedSchemaID
	sqlGetQueryOnlyID
	sqlGetBusyTimeoutID
	sqlGetJournalModeID
	sqlSetJournalWALID
	sqlTableListID
	sqlColumnsID
	sqlIndexesID
	sqlIndexColsID
	sqlIndexSQLID
	sqlTriggersID
	sqlFKOutID
	sqlFKInID
	sqlPageSizeID
	sqlVersionID
)

// errNoSuchStatement reports a name with no statement.
func errNoSuchStatement() error { return errors.New("sqlite: no such internal statement") }

// prepare prepares the statement, to keep when persistent is set.
func (i internalSQL) prepare(conn *sqlite3.Conn, persistent bool) (*sqlite3.Stmt, error) {
	var flags sqlite3.PrepareFlag
	if persistent {
		flags = sqlite3.PREPARE_PERSISTENT
	}
	var (
		st  *sqlite3.Stmt
		err error
	)
	switch i {
	case sqlBeginID:
		st, _, err = conn.PrepareFlags(sqlBegin, flags)
	case sqlBeginImmediateID:
		st, _, err = conn.PrepareFlags(sqlBeginImmediate, flags)
	case sqlCommitID:
		st, _, err = conn.PrepareFlags(sqlCommit, flags)
	case sqlRollbackID:
		st, _, err = conn.PrepareFlags(sqlRollback, flags)
	case sqlGetSynchronousID:
		st, _, err = conn.PrepareFlags(sqlGetSynchronous, flags)
	case sqlGetJournalSizeLimitID:
		st, _, err = conn.PrepareFlags(sqlGetJournalSizeLimit, flags)
	case sqlGetTrustedSchemaID:
		st, _, err = conn.PrepareFlags(sqlGetTrustedSchema, flags)
	case sqlGetQueryOnlyID:
		st, _, err = conn.PrepareFlags(sqlGetQueryOnly, flags)
	case sqlGetBusyTimeoutID:
		st, _, err = conn.PrepareFlags(sqlGetBusyTimeout, flags)
	case sqlGetJournalModeID:
		st, _, err = conn.PrepareFlags(sqlGetJournalMode, flags)
	case sqlSetJournalWALID:
		st, _, err = conn.PrepareFlags(sqlSetJournalWAL, flags)
	case sqlTableListID:
		st, _, err = conn.PrepareFlags(sqlTableList, flags)
	case sqlColumnsID:
		st, _, err = conn.PrepareFlags(sqlColumns, flags)
	case sqlIndexesID:
		st, _, err = conn.PrepareFlags(sqlIndexes, flags)
	case sqlIndexColsID:
		st, _, err = conn.PrepareFlags(sqlIndexCols, flags)
	case sqlIndexSQLID:
		st, _, err = conn.PrepareFlags(sqlIndexSQL, flags)
	case sqlTriggersID:
		st, _, err = conn.PrepareFlags(sqlTriggers, flags)
	case sqlFKOutID:
		st, _, err = conn.PrepareFlags(sqlFKOut, flags)
	case sqlFKInID:
		st, _, err = conn.PrepareFlags(sqlFKIn, flags)
	case sqlPageSizeID:
		st, _, err = conn.PrepareFlags(sqlPageSize, flags)
	case sqlVersionID:
		st, _, err = conn.PrepareFlags(sqlVersion, flags)
	default:
		return nil, errNoSuchStatement()
	}
	if err == nil && st == nil {
		err = errNoSuchStatement()
	}
	return st, err
}

// query runs a read with bound arguments and hands each row to row.
// Arguments are strings.
func (i internalSQL) query(conn *sqlite3.Conn, args []string, row func(st *sqlite3.Stmt)) error {
	st, err := i.prepare(conn, false)
	if err != nil {
		return err
	}
	defer st.Close()
	for n, a := range args {
		if err := st.BindText(n+1, a); err != nil {
			return err
		}
	}
	for st.Step() {
		row(st)
	}
	return st.Err()
}

// text runs a read that returns one value and returns it as text.
func (i internalSQL) text(conn *sqlite3.Conn) (string, error) {
	var out string
	err := i.query(conn, nil, func(st *sqlite3.Stmt) {
		if out == "" {
			out = st.ColumnText(0)
		}
	})
	return out, err
}
