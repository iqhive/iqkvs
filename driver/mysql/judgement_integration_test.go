package mysql_test

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/driver/mysql"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// TestAnUpsertJudgesTheRowItMetOnce runs each upsert that judges the row it
// met in several assignments over a row whose deadline falls while the
// statement runs, with the clock held back between the first assignment and
// the second: the statement's own text with a SLEEP put in front of the
// second judgement. The row keeps its life and moves its version, or is
// reclaimed with a new life at version 1, and never keeps its life at
// version 1: that is a token the row issued when it was created, which a
// compare-and-swap that read it then would match. Two readings of
// SYSDATE(6), one an assignment, judged such a row live and then lapsed.
func TestAnUpsertJudgesTheRowItMetOnce(t *testing.T) {
	const (
		oldLife, oldVer, newLife = 7, 5, 99
		// The row lapses this long after it is written, and the second
		// assignment runs this long after the first, which is sure to put
		// the deadline between them.
		lapseAfter = 1500 * time.Millisecond
		hold       = 3 * time.Second
	)
	each(t, func(t *testing.T, sv server, addr string) {
		db := rawPool(t, addr, nil)
		table := provisionOn(t, db, sv.flavour)
		sp := mysql.SpecFor(true)
		sp.Names = sqlkv.Names{Table: table}
		rendered, err := sqlkv.Render(sp.Dialect(), sp.Names, sp.SQL)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range []struct {
			name string
			r    *sqlkv.Rendered
		}{
			{"Set", rendered.Lookup(sqlkv.StmtSet)},
			{"SetTTL", rendered.Lookup(sqlkv.StmtSetTTL)},
			{"SetMany", rendered.LookupRows(sqlkv.StmtSetManyRows, 1)},
			{"Increment", rendered.Lookup(sqlkv.StmtIncrementInsertID)},
		} {
			t.Run(c.name, func(t *testing.T) {
				t.Parallel()
				held := strings.Replace(c.r.Text, ", ver = IF(",
					", ver = IF(SLEEP("+strconv.FormatFloat(hold.Seconds(), 'f', -1, 64)+") = 0 AND ", 1)
				if held == c.r.Text {
					t.Fatalf("the statement has no second judgement to hold back: %s", c.r.Text)
				}
				ctx, cancel := context.WithTimeout(testutil.CleanupContext(t), time.Minute)
				defer cancel()
				key := []byte(c.name)
				if _, err := db.ExecContext(ctx, "INSERT INTO `"+table+"` (k, v, life, ver, exp) "+
					"VALUES (?, '5', ?, ?, FLOOR(UNIX_TIMESTAMP(SYSDATE(6)) * 1000) + ?)",
					key, oldLife, oldVer, lapseAfter.Milliseconds()); err != nil {
					t.Fatal(err)
				}
				args := sqlkvtest.ExplainArgs(c.r, func(p sqlkv.Param) any {
					switch p {
					case sqlkv.ParamKey:
						return key
					case sqlkv.ParamValue:
						return []byte("1")
					case sqlkv.ParamLife:
						return int64(newLife)
					case sqlkv.ParamTTL:
						return time.Hour.Milliseconds()
					case sqlkv.ParamDelta:
						return int64(1)
					default:
						// The server's clock, as in production.
						return nil
					}
				})
				if _, err := db.ExecContext(ctx, held, args...); err != nil {
					t.Fatal(err)
				}
				var life, ver int64
				if err := db.QueryRowContext(ctx, "SELECT life, ver FROM `"+table+"` WHERE k = ?", key).Scan(&life, &ver); err != nil {
					t.Fatal(err)
				}
				switch {
				case life == oldLife && ver == oldVer+1:
				case life == oldLife && ver == 1:
					t.Errorf("the row kept its life %d and started its versions again at 1, which re-issues "+
						"the token (%d, 1) it issued when it was created", life, life)
				case life == newLife && ver == 1:
					t.Errorf("the row was judged lapsed in its first assignment, which ran more than %v after "+
						"the row was written, so this run did not hold the clock across the deadline", lapseAfter)
				default:
					t.Errorf("the row is (%d, %d), which is neither (%d, %d), live, nor (%d, 1), reclaimed",
						life, ver, oldLife, oldVer+1, newLife)
				}
			})
		}
	})
}

// TestExpirationReadsTheClockOnce runs Expiration's statement over a row
// whose deadline falls while the statement runs, with its columns held back
// after the row was judged: the statement's own text with a SLEEP as its
// first column, which MySQL and MariaDB evaluate after the condition that
// judged the row and before the columns after it. A row judged live must be
// reported with a now before its deadline, because the remaining time is the
// deadline less that now and a hit never has none left. Two readings of
// SYSDATE(6), one in the condition and one in the select list, judged the
// row live and then reported a now after its deadline.
func TestExpirationReadsTheClockOnce(t *testing.T) {
	const (
		// The row lapses this long after it is written, and the columns
		// are read this long after the row was judged, which is sure to put
		// the deadline between them.
		lapseAfter = 1500 * time.Millisecond
		hold       = 3 * time.Second
	)
	each(t, func(t *testing.T, sv server, addr string) {
		db := rawPool(t, addr, nil)
		table := provisionOn(t, db, sv.flavour)
		sp := mysql.SpecFor(true)
		sp.Names = sqlkv.Names{Table: table}
		rendered, err := sqlkv.Render(sp.Dialect(), sp.Names, sp.SQL)
		if err != nil {
			t.Fatal(err)
		}
		r := rendered.Lookup(sqlkv.StmtExpiration)
		held := strings.Replace(r.Text, "SELECT ", "SELECT SLEEP("+strconv.FormatFloat(hold.Seconds(), 'f', -1, 64)+"), ", 1)
		if held == r.Text {
			t.Fatalf("the statement has no select list to hold back: %s", r.Text)
		}
		ctx, cancel := context.WithTimeout(testutil.CleanupContext(t), time.Minute)
		defer cancel()
		key := []byte("k")
		if _, err := db.ExecContext(ctx, "INSERT INTO `"+table+"` (k, v, life, ver, exp) "+
			"VALUES (?, 'v', 1, 1, FLOOR(UNIX_TIMESTAMP(SYSDATE(6)) * 1000) + ?)", key, lapseAfter.Milliseconds()); err != nil {
			t.Fatal(err)
		}
		args := sqlkvtest.ExplainArgs(r, func(p sqlkv.Param) any {
			if p == sqlkv.ParamKey {
				return key
			}
			// The server's clock, as in production.
			return nil
		})
		var slept, exp, now int64
		switch err := db.QueryRowContext(ctx, held, args...).Scan(&slept, &exp, &now); {
		case errors.Is(err, sql.ErrNoRows):
			t.Errorf("the row was judged lapsed, so its condition ran more than %v after the row was written "+
				"and this run did not hold the clock across the deadline", lapseAfter)
		case err != nil:
			t.Fatal(err)
		case exp-now <= 0:
			t.Errorf("the row was judged live and reported with %v left: its now was read again, after its deadline",
				time.Duration(exp-now)*time.Millisecond)
		default:
			t.Logf("judged live with %v left", time.Duration(exp-now)*time.Millisecond)
		}
	})
}
