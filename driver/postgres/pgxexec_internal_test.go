package postgres

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// TestOnlyAnErrorIsARefusal: a batch the server answered with an ERROR was
// refused and rolled back, but one it answered by ending the session, a
// FATAL such as a terminated backend's 57P01, may have committed first, and
// neither a cut connection nor an error with no severity says it did not.
func TestOnlyAnErrorIsARefusal(t *testing.T) {
	for _, c := range []struct {
		err  error
		want bool
	}{
		{&pgconn.PgError{Severity: "ERROR", SeverityUnlocalized: "ERROR", Code: "23505"}, true},
		{&pgconn.PgError{Severity: "ERREUR", SeverityUnlocalized: "ERROR", Code: "40001"}, true},
		{&pgconn.PgError{Severity: "ERROR", Code: "40001"}, true},
		{&pgconn.PgError{Severity: "FATAL", SeverityUnlocalized: "FATAL", Code: "57P01"}, false},
		{&pgconn.PgError{Severity: "PANIC", SeverityUnlocalized: "PANIC", Code: "XX000"}, false},
		{&pgconn.PgError{Code: "57P01"}, false},
		{errors.New("unexpected EOF"), false},
	} {
		if got := refused(c.err); got != c.want {
			t.Errorf("%v: refused is %v, want %v", c.err, got, c.want)
		}
	}
}
