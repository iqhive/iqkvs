package fakedb

import (
	"database/sql/driver"
	"errors"
	"io"
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// FakeSpec returns a spec that runs every catalogue statement against the
// fake, with the engine's strategies, bind style and error classification.
//
// Every statement's text is "fake:<name>" followed by every parameter, so
// each parameter has a placeholder in every statement, numbered in the
// order of [sqlkv.Params], and a test reads an argument by its parameter
// through [Call.Arg] and [sqlkv.Rendered.Pos]. A parameter a statement was
// not given is nil in the call, which is how a test tells an unbound
// parameter from an empty value.
//
// The group strategies come from the per-group functions in spec_<group>.go,
// which each group fills in with its own values, so that the retry audit
// runs every engine's strategies over the fake.
func FakeSpec(e sqlkv.Engine) sqlkv.Spec {
	sp := sqlkv.Spec{
		Engine:   e,
		Driver:   "fake",
		Names:    sqlkv.Names{Table: "kv"},
		Classify: func(err error) sqlkv.Class { return classify(e, err) },
		Code:     code,
		Limits:   iqkvs.Limits{MaxKeyBytes: 1024, MaxValueBytes: 1 << 20},
	}
	switch e {
	case sqlkv.EngineSQLite:
		sp.BindStyle = sqlkv.BindQuestion
		sp.Quote = sqlkv.QuoteDouble
		sp.Write = sqlkv.WriteImmediate
		sp.Clock = sqlkv.ClockBoundNow
		sp.Arrays = sqlkv.ArrayNone
	case sqlkv.EnginePostgres:
		sp.BindStyle = sqlkv.BindDollar
		sp.Quote = sqlkv.QuoteDouble
		sp.Write = sqlkv.WriteAutocommit
		sp.Clock = sqlkv.ClockServerOffset
		sp.Arrays = sqlkv.ArrayNative
		sp.ReplaySafe = true
	case sqlkv.EngineMySQL:
		// MySQL and MariaDB over go-sql-driver: positional
		// placeholders, backtick quoting, no arrays and the row buckets
		// multi-row statements are rendered at; autocommit writes judged by
		// the server's clock plus @off; and a pool go-sql-driver never
		// replays a sent statement on (M2g).
		sp.BindStyle = sqlkv.BindQuestionPositional
		sp.Quote = sqlkv.QuoteBacktick
		sp.Write = sqlkv.WriteAutocommit
		sp.Clock = sqlkv.ClockServerOffset
		sp.Arrays = sqlkv.ArrayNone
		sp.ReplaySafe = true
		sp.MaxParams = 65535
		sp.RowBuckets = []int{1, 4, 16, 64, 256}
	}
	sp.SQL = statements(len(sp.RowBuckets) > 0)
	sp.TTL = ttlSpec(e)
	sp.Versions = versionsSpec(e)
	sp.Scan = scanSpec(e)
	sp.Batch = batchSpec(e)
	sp.Txn = txnSpec(e)
	sp.Durability = durabilitySpec(e)
	return sp
}

// statements gives every catalogue entry its fake text. A row-group entry's
// parameters are all inside its group, one set per row; an engine with no
// row buckets supplies no text for it, which withdraws it, as a real engine
// without multi-row statements does.
func statements(rowGroups bool) []sqlkv.Statement {
	var params strings.Builder
	for _, p := range sqlkv.Params() {
		params.WriteString(" @")
		params.WriteString(p.String())
	}
	catalog := sqlkv.Catalog()
	out := make([]sqlkv.Statement, 0, len(catalog))
	for _, e := range catalog {
		switch {
		case !e.RowGroup:
			out = append(out, sqlkv.Statement{ID: e.ID, SQL: "fake:" + e.Name + params.String()})
		case rowGroups:
			out = append(out, sqlkv.Statement{ID: e.ID, SQL: "fake:" + e.Name + " {rows}(" + params.String() + "){/rows}"})
		}
	}
	return out
}

// CodeClasses supplies mappings for fake errors so core tests can exercise
// engine outcomes without importing a client module.
func CodeClasses(e sqlkv.Engine) map[string]sqlkv.Class {
	switch e {
	case sqlkv.EnginePostgres:
		return map[string]sqlkv.Class{
			"40001": sqlkv.ClassConflict, "40P01": sqlkv.ClassConflict,
			"55P03": sqlkv.ClassLockTimeout, "57014": sqlkv.ClassLockTimeout, "25P03": sqlkv.ClassLockTimeout,
			"25006": sqlkv.ClassReadOnly,
			"26000": sqlkv.ClassStatementMissing, "42P05": sqlkv.ClassStatementMissing,
			"08000": sqlkv.ClassUnavailable, "08006": sqlkv.ClassUnavailable, "57P01": sqlkv.ClassUnavailable,
			"57P02": sqlkv.ClassUnavailable, "57P03": sqlkv.ClassUnavailable, "53300": sqlkv.ClassUnavailable,
			"53100": sqlkv.ClassCapacity, "53200": sqlkv.ClassCapacity,
			"54000": sqlkv.ClassTooLarge, "22001": sqlkv.ClassTooLarge,
			"0A000": sqlkv.ClassSchemaDrift,
			"42P01": sqlkv.ClassSchema, "42703": sqlkv.ClassSchema, "42501": sqlkv.ClassSchema,
			"28000": sqlkv.ClassAuth, "28P01": sqlkv.ClassAuth,
			"22P02": sqlkv.ClassInvalidInput, "23502": sqlkv.ClassInvalidInput,
			"XX001": sqlkv.ClassCorrupt, "XX002": sqlkv.ClassCorrupt,
			"23505": sqlkv.ClassUniqueViolation,
			"22003": sqlkv.ClassNumericOverflow,
		}
	case sqlkv.EngineSQLite:
		return map[string]sqlkv.Class{
			"517": sqlkv.ClassConflict,
			"5":   sqlkv.ClassLockTimeout,
			"8":   sqlkv.ClassReadOnly,
			"14":  sqlkv.ClassUnavailable,
			"13":  sqlkv.ClassCapacity, "7": sqlkv.ClassCapacity,
			"18": sqlkv.ClassTooLarge,
			"17": sqlkv.ClassSchemaDrift,
			"1":  sqlkv.ClassSchema,
			"23": sqlkv.ClassAuth,
			"11": sqlkv.ClassCorrupt, "26": sqlkv.ClassCorrupt, "3091": sqlkv.ClassCorrupt, "1299": sqlkv.ClassCorrupt,
			"1555": sqlkv.ClassUniqueViolation, "2067": sqlkv.ClassUniqueViolation,
			"9":  sqlkv.ClassInterrupted,
			"10": sqlkv.ClassIO, "266": sqlkv.ClassIO,
		}
	case sqlkv.EngineMySQL:
		// MySQL and MariaDB server error numbers. 1205 rolls
		// back only the statement; the core rolls the transaction back on
		// any error. 1020 is MariaDB's "record has changed" in a REPEATABLE
		// READ transaction. 1461 is a PREPARE refused for want of room.
		return map[string]sqlkv.Class{
			"1213": sqlkv.ClassConflict, "1020": sqlkv.ClassConflict,
			"1205": sqlkv.ClassLockTimeout, "3024": sqlkv.ClassLockTimeout,
			"1290": sqlkv.ClassReadOnly, "1836": sqlkv.ClassReadOnly, "1792": sqlkv.ClassReadOnly,
			"1243": sqlkv.ClassStatementMissing,
			"1040": sqlkv.ClassUnavailable, "1053": sqlkv.ClassUnavailable, "1927": sqlkv.ClassUnavailable,
			"1114": sqlkv.ClassCapacity, "1021": sqlkv.ClassCapacity, "1037": sqlkv.ClassCapacity,
			"1038": sqlkv.ClassCapacity, "1041": sqlkv.ClassCapacity, "1461": sqlkv.ClassCapacity,
			"1406": sqlkv.ClassTooLarge, "1153": sqlkv.ClassTooLarge, "1118": sqlkv.ClassTooLarge,
			"1615": sqlkv.ClassSchemaDrift,
			"1146": sqlkv.ClassSchema, "1054": sqlkv.ClassSchema, "1142": sqlkv.ClassSchema,
			"1143": sqlkv.ClassSchema, "1044": sqlkv.ClassSchema,
			"1045": sqlkv.ClassAuth, "1698": sqlkv.ClassAuth,
			"1048": sqlkv.ClassInvalidInput, "1292": sqlkv.ClassInvalidInput, "1366": sqlkv.ClassInvalidInput,
			"1265": sqlkv.ClassInvalidInput,
			"1062": sqlkv.ClassUniqueViolation,
			"1690": sqlkv.ClassNumericOverflow, "1264": sqlkv.ClassNumericOverflow,
			"1317": sqlkv.ClassInterrupted,
		}
	default:
		return nil
	}
}

// classify maps a fake error to a class: a code by CodeClasses, and a lost
// connection to the engine's class for one, I/O on SQLite and unavailable on
// PostgreSQL and MySQL.
func classify(e sqlkv.Engine, err error) sqlkv.Class {
	var ce *CodeError
	if errors.As(err, &ce) {
		return CodeClasses(e)[ce.Code]
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, driver.ErrBadConn) || errors.As(err, new(beforeSendError)) {
		if e == sqlkv.EngineSQLite {
			return sqlkv.ClassIO
		}
		return sqlkv.ClassUnavailable
	}
	return sqlkv.ClassUnknown
}

// code returns a fake error's code.
func code(err error) string {
	var ce *CodeError
	if errors.As(err, &ce) {
		return ce.Code
	}
	return ""
}
