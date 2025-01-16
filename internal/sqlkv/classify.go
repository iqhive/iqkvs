package sqlkv

import (
	"strconv"

	"github.com/iqhive/iqkvs"
)

// Class is what an engine error means to the core. The engine module maps
// its own codes to a class (Spec.Classify); the core decides from the class,
// the phase the error arose in and the write strategy what the caller is
// told: the kind, whether a retry can help, and whether a write may have
// been applied.
type Class uint8

// The classes, with the codes each engine maps to them.
const (
	// ClassUnknown is anything the engine does not recognise.
	ClassUnknown Class = iota
	// ClassConflict is a serialization failure or a deadlock: PostgreSQL
	// 40001 and 40P01, SQLite 517 (BUSY_SNAPSHOT). Not applied.
	ClassConflict
	// ClassLockTimeout is a lock the server gave up waiting for:
	// PostgreSQL 55P03, 57014 and 25P03, SQLite BUSY after busy_timeout.
	// Not applied.
	ClassLockTimeout
	// ClassReadOnly is a write refused by a read-only server, as after a
	// failover: PostgreSQL 25006, SQLite READONLY. Not applied.
	ClassReadOnly
	// ClassStatementMissing is a prepared statement the server no longer
	// has: PostgreSQL 26000 and 42P05. Not applied.
	ClassStatementMissing
	// ClassUnavailable is a backend that cannot be reached or is going
	// away: PostgreSQL class 08, 57P01 to 57P03 and 53300, SQLite CANTOPEN.
	ClassUnavailable
	// ClassCapacity is a full disk or exhausted memory: PostgreSQL 53100
	// and 53200, SQLite FULL and NOMEM, and ncruces' out-of-memory panic.
	ClassCapacity
	// ClassTooLarge is a key or value past an engine limit: PostgreSQL
	// 54000 and 22001, SQLite TOOBIG. Not applied.
	ClassTooLarge
	// ClassSchemaDrift is a cached plan invalidated by DDL: PostgreSQL
	// 0A000, SQLite SCHEMA. Not applied.
	ClassSchemaDrift
	// ClassSchema is a table, column or privilege that is not what the
	// store needs: PostgreSQL 42P01, 42703 and 42501, SQLite ERROR. Not
	// applied.
	ClassSchema
	// ClassAuth is an authentication or TLS failure: PostgreSQL 28000 and
	// 28P01. Not applied, and not worth retrying.
	ClassAuth
	// ClassInvalidInput is input the server refused: PostgreSQL 22P02 and
	// 23502. Not applied; the error carries no data.
	ClassInvalidInput
	// ClassCorrupt is data the engine reports as damaged, or a row this
	// driver could not have written: PostgreSQL XX001 and XX002, SQLite
	// CORRUPT, NOTADB, CONSTRAINT_DATATYPE (3091) and CONSTRAINT_NOTNULL
	// (1299).
	ClassCorrupt
	// ClassUniqueViolation is a duplicate key: PostgreSQL 23505 on the
	// primary key, SQLite 1555 and 2067. Create lost a race. Not applied.
	ClassUniqueViolation
	// ClassNumericOverflow is an arithmetic overflow: PostgreSQL 22003. Not
	// applied.
	ClassNumericOverflow
	// ClassInterrupted is SQLite's INTERRUPT: the caller's context ended or
	// the store was closed.
	ClassInterrupted
	// ClassIO is SQLite's IOERR family.
	ClassIO
	// ClassHandshake is a TLS exchange one end refused, on a connection
	// the pool dialled after Open: an alert over the protocol version, the
	// cipher suites, a certificate or a name, or a record that is not TLS
	// (driverutil.HandshakeFailed), however the client library wraps it.
	// The core recognises it before the engine's classifier is asked, as
	// it does a TransportError. The same configuration is refused the same
	// way however long a caller waits, so it is never retried, and it is
	// KindInvalid, as Open reports a refused handshake and the pool's floor
	// a connection that cannot reach it. It is not definite: an alert can
	// arrive after a statement was sent, so a write that may have been
	// applied stays ambiguous.
	ClassHandshake
)

// String returns the class's name, which is what an error's text carries in
// place of the engine's message.
func (c Class) String() string {
	switch c {
	case ClassConflict:
		return "conflict"
	case ClassLockTimeout:
		return "lock timeout"
	case ClassReadOnly:
		return "read-only"
	case ClassStatementMissing:
		return "prepared statement missing"
	case ClassUnavailable:
		return "unavailable"
	case ClassCapacity:
		return "capacity"
	case ClassTooLarge:
		return "too large"
	case ClassSchemaDrift:
		return "schema drift"
	case ClassSchema:
		return "schema"
	case ClassAuth:
		return "authentication"
	case ClassInvalidInput:
		return "invalid input"
	case ClassCorrupt:
		return "corrupt"
	case ClassUniqueViolation:
		return "unique violation"
	case ClassNumericOverflow:
		return "numeric overflow"
	case ClassInterrupted:
		return "interrupted"
	case ClassIO:
		return "i/o"
	case ClassHandshake:
		return "tls handshake"
	case ClassUnknown:
		return "unknown"
	default:
		return "class(" + strconv.Itoa(int(c)) + ")"
	}
}

// definite reports the classes an engine reports only for a statement it
// refused: whatever the phase, nothing was applied. A server that answers
// with one of these has rolled the statement back, so the answer is never
// ambiguous, which is what lets the caller retry the ones worth retrying.
func (c Class) definite() bool {
	switch c {
	case ClassConflict, ClassLockTimeout, ClassReadOnly, ClassStatementMissing,
		ClassUniqueViolation, ClassNumericOverflow, ClassInvalidInput,
		ClassSchemaDrift, ClassSchema, ClassAuth, ClassTooLarge:
		return true
	default:
		return false
	}
}

// meaning is what a class tells a caller when the outcome is known: the
// kind, whether retrying can help, and the sentinel the error wraps.
func (c Class) meaning() (iqkvs.ErrorKind, iqkvs.RetryClass, error) {
	switch c {
	case ClassConflict, ClassUniqueViolation:
		return iqkvs.KindConflict, iqkvs.RetryImmediate, iqkvs.ErrConflict
	case ClassLockTimeout:
		return iqkvs.KindTimeout, iqkvs.RetryBackoff, iqkvs.ErrTimeout
	case ClassReadOnly, ClassStatementMissing, ClassUnavailable, ClassIO:
		return iqkvs.KindNotAvailable, iqkvs.RetryBackoff, iqkvs.ErrUnavailable
	case ClassCapacity:
		return iqkvs.KindCapacity, iqkvs.RetryBackoff, iqkvs.ErrCapacity
	case ClassTooLarge:
		return iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrValueTooLarge
	case ClassSchemaDrift, ClassSchema, ClassAuth, ClassInvalidInput, ClassHandshake:
		return iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrInvalidArgument
	case ClassCorrupt:
		return iqkvs.KindCorrupt, iqkvs.RetryNever, iqkvs.ErrCorrupt
	case ClassNumericOverflow:
		return iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrOverflow
	case ClassUnknown, ClassInterrupted:
		return iqkvs.KindUnknown, iqkvs.RetryNever, nil
	default:
		return iqkvs.KindUnknown, iqkvs.RetryNever, nil
	}
}

// ambiguous decides whether a failed write may have been applied (plan
// the ownership contract). It is a function of what is known at the call site and nothing else:
//
//   - A read is never ambiguous, and neither is anything that was not sent.
//   - A class only a refused statement produces is never ambiguous (definite).
//   - A statement that failed inside an open transaction left nothing
//     applied: the transaction cannot commit after it.
//   - Under WriteImmediate (SQLite) a write is applied if and only if COMMIT
//     returned success, so only COMMIT can be ambiguous, and only when it
//     failed in I/O or for want of memory or space, where SQLite cannot say
//     whether the commit record reached the log.
//   - Under WriteAutocommit (PostgreSQL) an autocommit statement or a COMMIT
//     that was sent and failed for any other reason may have been applied:
//     the connection can be lost after the server committed.
func ambiguous(strategy WriteStrategy, class Class, phase Phase, write, sent, inTxn bool) bool {
	if !write || !sent || class.definite() {
		return false
	}
	switch phase {
	case PhaseStatement:
		return !inTxn && strategy == WriteAutocommit
	case PhaseCommit:
		if strategy == WriteImmediate {
			return class == ClassIO || class == ClassCapacity
		}
		return true
	case PhaseAcquire, PhaseBegin, PhaseRollback:
		return false
	default:
		return false
	}
}
