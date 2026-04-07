package sqlite

import (
	"errors"
	"strconv"

	"github.com/ncruces/go-sqlite3"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// classify maps a SQLite result code to the core's class (the write-ambiguity rules). The
// extended code decides where it says more than the primary one: a snapshot
// that went stale under a writer is a conflict, a primary-key or unique
// violation is a lost race, and a value of the wrong type or a NULL where
// none can be is a row this driver could not have written.
func classify(err error) sqlkv.Class {
	var x sqlite3.ExtendedErrorCode
	if !errors.As(err, &x) {
		return sqlkv.ClassUnknown
	}
	switch x {
	case sqlite3.BUSY_SNAPSHOT:
		return sqlkv.ClassConflict
	case sqlite3.CONSTRAINT_PRIMARYKEY, sqlite3.CONSTRAINT_UNIQUE:
		return sqlkv.ClassUniqueViolation
	case sqlite3.CONSTRAINT_DATATYPE, sqlite3.CONSTRAINT_NOTNULL:
		return sqlkv.ClassCorrupt
	default:
		// Every other extended code means what its primary code means.
	}
	switch x.Code() {
	case sqlite3.BUSY, sqlite3.LOCKED:
		return sqlkv.ClassLockTimeout
	case sqlite3.READONLY, sqlite3.PERM:
		return sqlkv.ClassReadOnly
	case sqlite3.INTERRUPT:
		return sqlkv.ClassInterrupted
	case sqlite3.IOERR:
		return sqlkv.ClassIO
	case sqlite3.CORRUPT, sqlite3.NOTADB, sqlite3.FORMAT:
		return sqlkv.ClassCorrupt
	case sqlite3.FULL, sqlite3.NOMEM:
		return sqlkv.ClassCapacity
	case sqlite3.CANTOPEN, sqlite3.PROTOCOL, sqlite3.NOLFS:
		return sqlkv.ClassUnavailable
	case sqlite3.TOOBIG:
		return sqlkv.ClassTooLarge
	case sqlite3.SCHEMA:
		return sqlkv.ClassSchemaDrift
	case sqlite3.ERROR:
		return sqlkv.ClassSchema
	case sqlite3.AUTH:
		return sqlkv.ClassAuth
	case sqlite3.CONSTRAINT, sqlite3.MISMATCH, sqlite3.RANGE:
		return sqlkv.ClassInvalidInput
	default:
		return sqlkv.ClassUnknown
	}
}

// code is the extended result code as a number, which is what an error's
// text carries in place of SQLite's message.
func code(err error) string {
	var x sqlite3.ExtendedErrorCode
	if !errors.As(err, &x) {
		return ""
	}
	return strconv.Itoa(int(x))
}
