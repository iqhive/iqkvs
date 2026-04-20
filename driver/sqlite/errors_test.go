package sqlite

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ncruces/go-sqlite3"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// TestAnErrorCarriesNoKeyOrValue provokes engine errors through statements
// of the test's own whose messages carry data, and holds the error a caller
// sees to carrying none of it: SQLite's message for a file it
// cannot open quotes the file's name, which is the key here; its unique and
// datatype failures name the column. The engine's own error stays reachable.
func TestAnErrorCarriesNoKeyOrValue(t *testing.T) {
	const secretKey = "/nonexistent-dir/SECRETKEY.db"
	const secretValue = "SECRETVALUE"
	cases := []struct {
		name  string
		id    sqlkv.StmtID
		text  string
		run   func(s *Store) error
		class error
	}{
		{
			"a file SQLite cannot open, named by the key",
			sqlkv.StmtGet, `ATTACH @k AS other`,
			func(s *Store) error { _, _, err := s.Get(context.Background(), secretKey); return err },
			iqkvs.ErrUnavailable,
		},
		{
			"a unique violation",
			sqlkv.StmtSet, `INSERT INTO {t} (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, NULL)`,
			func(s *Store) error {
				if err := s.Set(context.Background(), secretKey, []byte(secretValue)); err != nil {
					return err
				}
				return s.Set(context.Background(), secretKey, []byte(secretValue))
			},
			iqkvs.ErrConflict,
		},
		{
			"a value of the wrong type",
			sqlkv.StmtSet, `INSERT INTO {t} (k, v, life, ver, exp) VALUES (@k, CAST(@v AS TEXT), @life, 1, @now)`,
			func(s *Store) error { return s.Set(context.Background(), secretKey, []byte(secretValue)) },
			iqkvs.ErrCorrupt,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := assemble(t, nil, func(sp *sqlkv.Spec) { replaceText(sp, c.id, c.text) })
			err := c.run(s.Store)
			if err == nil {
				t.Fatal("the statement succeeded")
			}
			text := err.Error()
			if strings.Contains(text, "SECRETKEY") || strings.Contains(text, secretValue) {
				t.Errorf("the error's text, %d bytes, carries the key or the value it was given", len(text))
			}
			if !errors.Is(err, c.class) {
				t.Errorf("the error does not wrap %v", c.class)
			}
			if !errors.As(err, new(*sqlite3.Error)) {
				t.Error("SQLite's own error is not reachable through errors.As")
			}
			if iqkvs.IsAmbiguous(err) {
				t.Error("a statement SQLite refused inside BEGIN IMMEDIATE is ambiguous")
			}
		})
	}
}

// TestAContextErrorWrapsTheContext: whether the context ended before the
// operation or interrupted it, errors.Is finds the context's error and the
// write is not ambiguous, because SQLite applies nothing an interrupted
// transaction did.
func TestAContextErrorWrapsTheContext(t *testing.T) {
	s := assemble(t, nil, func(sp *sqlkv.Spec) { replaceText(sp, sqlkv.StmtGet, longGet) })
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Set(cancelled, "k", nil); !errors.Is(err, context.Canceled) || iqkvs.IsAmbiguous(err) {
		t.Errorf("a context ended before the call: %v", err)
	}
	ctx, cancelSoon := context.WithCancel(t.Context())
	go func() { cancelSoon() }()
	_, _, err := s.Get(ctx, "k")
	if !errors.Is(err, context.Canceled) {
		t.Errorf("a context cancelled during a statement: %v", err)
	}
	var oe *iqkvs.OpError
	ok := errors.As(err, &oe)
	if !ok || oe.Kind != iqkvs.KindTimeout {
		t.Errorf("the interrupted read is %v", err)
	}
}
