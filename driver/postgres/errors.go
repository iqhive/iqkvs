package postgres

import (
	"database/sql/driver"
	"errors"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// sqlState is the error's SQLSTATE, from pgx or from any database/sql driver
// whose error reports one through a SQLState method (lib/pq's does).
func sqlState(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	var s interface {
		error
		SQLState() string
	}
	if errors.As(err, &s) {
		return s.SQLState()
	}
	return ""
}

// classify maps an engine error to the core's class by its SQLSTATE.
func classify(err error) sqlkv.Class {
	switch st := sqlState(err); {
	case st == "40001", st == "40P01":
		return sqlkv.ClassConflict
	case st == "55P03", st == "57014", st == "25P03":
		return sqlkv.ClassLockTimeout
	case st == "25006":
		return sqlkv.ClassReadOnly
	case st == "26000", st == "42P05":
		return sqlkv.ClassStatementMissing
	case strings.HasPrefix(st, "08"), st == "57P01", st == "57P02", st == "57P03", st == "53300":
		return sqlkv.ClassUnavailable
	case st == "53100", st == "53200":
		return sqlkv.ClassCapacity
	case st == "54000", st == "22001", st == "54001":
		return sqlkv.ClassTooLarge
	case st == "0A000":
		return sqlkv.ClassSchemaDrift
	case st == "42P01", st == "42703", st == "42501", st == "3F000", st == "3D000":
		return sqlkv.ClassSchema
	case st == "28000", st == "28P01":
		return sqlkv.ClassAuth
	case st == "22P02", st == "23502", st == "22021":
		return sqlkv.ClassInvalidInput
	case st == "XX001", st == "XX002":
		return sqlkv.ClassCorrupt
	case st == "23505":
		return sqlkv.ClassUniqueViolation
	case st == "22003":
		return sqlkv.ClassNumericOverflow
	case st != "":
		return sqlkv.ClassUnknown
	}
	if noTLSOffered(err) {
		// A server that answers that it offers no TLS, to a connection
		// that demands it: one the pool Open made dials at a TLS floor,
		// which its executor reports as the floor's refusal, or one of a
		// borrowed pgx pool whose caller set TLS without a fallback. The
		// same configuration meets the same refusal however long a caller
		// waits, so it is an authentication failure, never retried, as
		// the SQL driver design has a connection below the floor fail. pgx meets it
		// before it sends its startup message, so nothing was applied.
		return sqlkv.ClassAuth
	}
	if errors.Is(err, driver.ErrBadConn) {
		return sqlkv.ClassUnavailable
	}
	if errors.As(err, new(net.Error)) {
		return sqlkv.ClassUnavailable
	}
	if errors.As(err, new(*pgconn.ConnectError)) {
		return sqlkv.ClassUnavailable
	}
	return sqlkv.ClassUnknown
}

// code is the error's SQLSTATE, for an error's text.
func code(err error) string { return sqlState(err) }

// constraint is the constraint a pgx error names.
func constraint(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.ConstraintName
	}
	return ""
}
