package mysql

import (
	"database/sql/driver"
	"errors"
	"net"
	"strconv"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// classify maps a server or client error to the core's class. The numbers
// are MySQL's and MariaDB's own; both flavours share every one used here.
func classify(err error) sqlkv.Class {
	var me *gomysql.MySQLError
	if errors.As(err, &me) {
		switch me.Number {
		case 1213, 1020, 1180:
			return sqlkv.ClassConflict
		case 1205, 3024:
			return sqlkv.ClassLockTimeout
		case 1062, 1586:
			return sqlkv.ClassUniqueViolation
		case 1290, 1792, 1836:
			return sqlkv.ClassReadOnly
		case 1243, 1615:
			return sqlkv.ClassSchemaDrift
		case 1146, 1054, 1142, 1143, 1044, 1049:
			return sqlkv.ClassSchema
		case 1045, 1251, 3159:
			return sqlkv.ClassAuth
		case 1406, 1153, 1301:
			return sqlkv.ClassTooLarge
		case 1690:
			return sqlkv.ClassNumericOverflow
		case 1048, 1366, 1292:
			return sqlkv.ClassInvalidInput
		case 1114, 1021, 1041, 1461, 1135:
			return sqlkv.ClassCapacity
		case 1040, 1053, 1077, 1152, 1158, 1159, 1160, 1161, 1927:
			return sqlkv.ClassUnavailable
		}
		return sqlkv.ClassUnknown
	}
	// ErrNoTLS is a server whose greeting offers no TLS to a connection that
	// demands it, which fails rather than step down: a connection Open's pool
	// dials at a TLS floor, which floorConnector reports as the floor's
	// refusal, or one of a borrowed pool whose caller set TLS without a
	// fallback. The same configuration meets the same refusal however long a
	// caller waits, so it is an authentication failure, never retried, as
	// the SQL driver design has a connection below the floor fail. go-sql-driver returns
	// it while it reads the greeting, before anything is sent, so no write it
	// fails was applied.
	if errors.Is(err, gomysql.ErrNoTLS) {
		return sqlkv.ClassAuth
	}
	if errors.Is(err, gomysql.ErrInvalidConn) || errors.Is(err, driver.ErrBadConn) || errors.Is(err, gomysql.ErrPktSync) ||
		errors.Is(err, gomysql.ErrPktSyncMul) || errors.Is(err, gomysql.ErrBusyBuffer) {
		return sqlkv.ClassUnavailable
	}
	if errors.As(err, new(net.Error)) {
		return sqlkv.ClassUnavailable
	}
	return sqlkv.ClassUnknown
}

// code is the server's error number, for an error's text.
func code(err error) string {
	var me *gomysql.MySQLError
	if errors.As(err, &me) {
		return strconv.Itoa(int(me.Number))
	}
	return ""
}

// prepareRefused recognises the server's refusal to prepare a statement for
// want of room (max_prepared_stmt_count), raised at PREPARE before anything
// runs.
func prepareRefused(err error) bool {
	var me *gomysql.MySQLError
	ok := errors.As(err, &me)
	return ok && me.Number == 1461
}
