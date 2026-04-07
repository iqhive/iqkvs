package sqlite

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/ncruces/go-sqlite3"
	"strings"
	"sync"
	"time"
)

// The layout guard's statements. Every name is a bound parameter of a
// table-valued pragma function, so every text here is a constant and nothing
// a caller configured is ever spliced into SQL.
const (
	sqlTableList = `SELECT type, wr, strict FROM pragma_table_list WHERE schema = 'main' AND lower(name) = lower(?1)`
	sqlColumns   = `SELECT name, upper(type), "notnull", pk, hidden FROM pragma_table_xinfo(?1) ORDER BY cid`
	sqlIndexes   = `SELECT name, "unique", origin, partial FROM pragma_index_list(?1)`
	sqlIndexCols = `SELECT name FROM pragma_index_info(?1) ORDER BY seqno`
	sqlIndexSQL  = `SELECT sql FROM sqlite_schema WHERE type = 'index' AND lower(name) = lower(?1)`
	sqlTriggers  = `SELECT count(*) FROM sqlite_schema WHERE type = 'trigger' AND lower(tbl_name) IN (lower(?1), lower(?2))`
	sqlFKOut     = `SELECT count(*) FROM pragma_foreign_key_list(?1)`
	sqlFKIn      = `SELECT count(*) FROM sqlite_schema AS s, pragma_foreign_key_list(s.name) AS f ` +
		`WHERE s.type = 'table' AND lower(f."table") IN (lower(?1), lower(?2))`
	sqlPageSize = `PRAGMA page_size`
	sqlVersion  = `SELECT sqlite_version()`
)

// column is one column the layout requires.
type column struct {
	name, typ string
	notNull   bool
	pk        int64
}

// dataColumns is the data table's layout.
func dataColumns() []column {
	return []column{
		{"k", "BLOB", true, 1},
		{"v", "BLOB", true, 0},
		{"life", "INTEGER", true, 0},
		{"ver", "INTEGER", true, 0},
		{"exp", "INTEGER", false, 0},
	}
}

// metaColumns is the meta table's layout.
func metaColumns() []column {
	return []column{
		{"id", "INTEGER", true, 1},
		{"schema_version", "INTEGER", true, 0},
		{"store_id", "BLOB", true, 0},
		{"layout", "TEXT", true, 0},
	}
}

// layout is what the guard learnt beyond yes or no.
type layout struct {
	pageSize int64
	version  string
}

// guard checks, read-only, that the tables are the layout this driver reads
// and writes, and refuses anything else naming the object, never data:
// another kind of object under the name, a WITHOUT ROWID table (the layout
// is a rowid table), a table
// that is not STRICT, a column missing, extra, of another type or
// nullability, a primary key other than k, an index other than the primary
// key's and the partial expiry index, a trigger, and a foreign key in either
// direction. It also reads back the page size and SQLite's version for the
// descriptor.
func guard(conn *sqlite3.Conn, table string) (layout, error) {
	meta := table + "_meta"
	exp := table + "_exp"
	var l layout

	for _, t := range []struct {
		name string
		cols []column
	}{{table, dataColumns()}, {meta, metaColumns()}} {
		if err := guardTable(conn, t.name, t.cols); err != nil {
			return l, err
		}
	}

	// The data table: the primary key's index and the expiry index, and
	// nothing else; the expiry index on exp alone, partial on exp IS NOT
	// NULL. The meta table: no index at all.
	var pkIndex, expIndex, other int
	var otherName string
	err := sqlIndexesID.query(conn, []string{table}, func(st *sqlite3.Stmt) {
		name, unique, origin, partial := st.ColumnText(0), st.ColumnInt64(1), st.ColumnText(2), st.ColumnInt64(3)
		switch {
		case origin == "pk" && unique == 1 && partial == 0:
			pkIndex++
		case strings.EqualFold(name, exp) && origin == "c" && unique == 0 && partial == 1:
			expIndex++
		default:
			other++
			otherName = name
		}
	})
	if err != nil {
		return l, err
	}
	switch {
	case other > 0:
		return l, refused(fmt.Sprintf("the table %q has an index %q that the layout does not have", table, otherName))
	case pkIndex != 1:
		return l, refused(fmt.Sprintf("the table %q has no index on its primary key k", table))
	case expIndex != 1:
		return l, refused(fmt.Sprintf("the table %q has no partial index %q on exp WHERE exp IS NOT NULL", table, exp))
	}
	var cols []string
	if err := sqlIndexColsID.query(conn, []string{exp}, func(st *sqlite3.Stmt) { cols = append(cols, st.ColumnText(0)) }); err != nil {
		return l, err
	}
	if len(cols) != 1 || cols[0] != "exp" {
		return l, refused(fmt.Sprintf("the index %q is not on exp alone", exp))
	}
	var def string
	if err := sqlIndexSQLID.query(conn, []string{exp}, func(st *sqlite3.Stmt) { def = st.ColumnText(0) }); err != nil {
		return l, err
	}
	if !strings.HasSuffix(strings.ToLower(strings.Join(strings.Fields(def), " ")), "where exp is not null") {
		return l, refused(fmt.Sprintf("the index %q is not partial on exp IS NOT NULL", exp))
	}
	var metaIndexes int
	if err := sqlIndexesID.query(conn, []string{meta}, func(*sqlite3.Stmt) { metaIndexes++ }); err != nil {
		return l, err
	}
	if metaIndexes != 0 {
		return l, refused(fmt.Sprintf("the table %q has an index the layout does not have", meta))
	}

	for _, c := range []struct {
		id   internalSQL
		args []string
		what string
	}{
		{sqlTriggersID, []string{table, meta}, fmt.Sprintf("a trigger on %q or %q", table, meta)},
		{sqlFKOutID, []string{table}, fmt.Sprintf("a foreign key from %q", table)},
		{sqlFKOutID, []string{meta}, fmt.Sprintf("a foreign key from %q", meta)},
		{sqlFKInID, []string{table, meta}, fmt.Sprintf("a foreign key to %q or %q", table, meta)},
	} {
		var n int64
		if err := c.id.query(conn, c.args, func(st *sqlite3.Stmt) { n = st.ColumnInt64(0) }); err != nil {
			return l, err
		}
		if n != 0 {
			return l, refused("the database has " + c.what + ", which the layout does not have")
		}
	}

	if err := sqlPageSizeID.query(conn, nil, func(st *sqlite3.Stmt) { l.pageSize = st.ColumnInt64(0) }); err != nil {
		return l, err
	}
	if err := sqlVersionID.query(conn, nil, func(st *sqlite3.Stmt) { l.version = st.ColumnText(0) }); err != nil {
		return l, err
	}
	return l, nil
}

// guardTable checks one table's kind and columns.
func guardTable(conn *sqlite3.Conn, name string, want []column) error {
	var found int
	var typ string
	var wr, strict int64
	err := sqlTableListID.query(conn, []string{name}, func(st *sqlite3.Stmt) {
		found++
		typ, wr, strict = st.ColumnText(0), st.ColumnInt64(1), st.ColumnInt64(2)
	})
	if err != nil {
		return err
	}
	switch {
	case found == 0:
		return refused(fmt.Sprintf("the table %q does not exist; create it with Config.Create or with the statements DDL returns", name))
	case typ != "table":
		return refused(fmt.Sprintf("%q is a %s, not a table", name, typ))
	case wr != 0:
		return refused(fmt.Sprintf("the table %q is WITHOUT ROWID; the layout is a rowid table", name))
	case strict != 1:
		return refused(fmt.Sprintf("the table %q is not STRICT", name))
	}

	type got struct {
		name, typ   string
		notNull, pk int64
		hidden      int64
	}
	var cols []got
	err = sqlColumnsID.query(conn, []string{name}, func(st *sqlite3.Stmt) {
		cols = append(cols, got{st.ColumnText(0), st.ColumnText(1), st.ColumnInt64(2), st.ColumnInt64(3), st.ColumnInt64(4)})
	})
	if err != nil {
		return err
	}
	if len(cols) != len(want) {
		return refused(fmt.Sprintf("the table %q has %d columns; the layout has %d", name, len(cols), len(want)))
	}
	for i, w := range want {
		g := cols[i]
		switch {
		case g.name != w.name:
			return refused(fmt.Sprintf("the table %q has the column %q where the layout has %q", name, g.name, w.name))
		case g.typ != w.typ:
			return refused(fmt.Sprintf("the column %s.%s is %s; the layout has %s", name, w.name, g.typ, w.typ))
		case (g.notNull == 1) != w.notNull:
			return refused(fmt.Sprintf("the column %s.%s does not have the layout's nullability", name, w.name))
		case g.pk != w.pk:
			return refused(fmt.Sprintf("the column %s.%s is not where the layout's primary key is", name, w.name))
		case g.hidden != 0:
			return refused(fmt.Sprintf("the column %s.%s is generated or hidden", name, w.name))
		}
	}
	return nil
}

// refused is a layout the guard will not open.
func refused(what string) error {
	return driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf("%w: sqlite: %s", iqkvs.ErrInvalidArgument, what))
}

// One process owns a database file. The operating-system lock is released
// even after a crash, so ownership never depends on breaking a stale file.

// lockSuffix names the lock file beside the database.
const lockSuffix = "-iqkvs.lck"

// lockPoll is how often a wait for the lock tries again.
const lockPoll = 10 * time.Millisecond

// acquireLock takes the store's lock on the database at path, the path
// already resolved, waiting up to timeout for another holder to let it go,
// and returns what releases it. A lock still held at the timeout is
// ErrConflict, definite: nothing was opened.
func acquireLock(path string, timeout time.Duration) (release func(), err error) {
	name := path + lockSuffix
	deadline := time.Now().Add(timeout)
	for {
		release, held, err := tryLock(name)
		switch {
		case errors.Is(err, iqkvs.ErrUnsupported):
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
		case err != nil:
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
		case !held:
			return release, nil
		case !time.Now().Before(deadline):
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, fmt.Errorf(
				"%w: sqlite: the database is open in another store, in this process or another, which holds its lock file; a second Open waited %v for it",
				iqkvs.ErrConflict, timeout),
				driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff})
		}
		time.Sleep(min(lockPoll, time.Until(deadline)))
	}
}

// semaphore bounds how many holders hold a place at once. It is a mutex and a
// count rather than a buffered channel, because the house rules keep channels
// to signals: a waiter waits on a channel of its own, which is closed when a
// place is handed to it, and no channel ever holds more than that signal.
//
// A place given back while somebody waits goes to the longest waiter, and the
// count does not move, so a waiter queued behind the bound is never overtaken
// by an arrival that found the count below it.
type semaphore struct {
	mu      sync.Mutex
	size    int
	held    int
	waiters []chan struct{}
}

// newSemaphore returns a semaphore with size places.
func newSemaphore(size int) *semaphore { return &semaphore{size: size} }

// acquire takes a place, waiting for one to be given back if none is free. It
// returns false, holding nothing, when ctx ends or stop is closed before a
// place is handed over.
func (s *semaphore) acquire(ctx context.Context, stop <-chan struct{}) bool {
	s.mu.Lock()
	if s.held < s.size {
		s.held++
		s.mu.Unlock()
		return true
	}
	ready := make(chan struct{})
	s.waiters = append(s.waiters, ready)
	s.mu.Unlock()

	select {
	case <-ready:
		return true
	case <-ctx.Done():
	case <-stop:
	}
	s.mu.Lock()
	for i, w := range s.waiters {
		if w == ready {
			s.waiters = append(s.waiters[:i], s.waiters[i+1:]...)
			s.mu.Unlock()
			return false
		}
	}
	s.mu.Unlock()
	// The place was handed over between the wait ending and the lock being
	// taken, so it is this caller's to give back.
	s.release()
	return false
}

// release gives a place back, to the longest waiter if there is one.
func (s *semaphore) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.waiters) > 0 {
		ready := s.waiters[0]
		s.waiters = s.waiters[1:]
		close(ready)
		return
	}
	s.held--
}
