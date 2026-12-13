package redis

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"
	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
)

// scriptedExec answers MULTI and EXEC in place of the emulator.
//
// MULTI is answered here as well as EXEC, because an emulator whose EXEC was
// taken from it is an emulator left inside a transaction it can never leave,
// and the next command on that connection brings the whole thing down. With
// both ends answered the emulator never opens one: the writes between them
// reach the keyspace as they arrive, which is what a transaction that applied
// some of its commands leaves behind anyway.
func scriptedExec(exec func(*server.Peer)) func(*server.Peer, string, []string) bool {
	return func(c *server.Peer, cmd string, _ []string) bool {
		switch cmd {
		case "MULTI":
			c.WriteOK()
			return true
		case "EXEC":
			exec(c)
			return true
		default:
			return false
		}
	}
}

// TestAPartiallyAppliedTransactionIsNotReportedAsSuccess is the promise
// AtomicSetMany makes, checked where Redis can break it.
//
// EXEC answers with one reply per queued command, and a command that queued
// successfully can still fail when it runs: a write refused at the server's
// memory limit, or an access rule changed between MULTI and EXEC, which Redis
// re-checks. EXEC itself succeeds in both cases, so a driver that read only
// EXEC's own reply reports that every item was stored while some of them were
// not. That is precisely the behaviour this driver refuses to implement Txn
// over, and the indivisible batch had the same exposure.
//
// No server does this to order, so the reply is scripted. What is decided here
// is that this driver reads the per-command results at all; what a real server
// answers at its memory limit is a question for a run against one.
func TestAPartiallyAppliedTransactionIsNotReportedAsSuccess(t *testing.T) {
	for _, row := range []struct {
		name string
		// exec writes the scripted EXEC reply.
		exec      func(*server.Peer)
		sentinel  error
		ambiguous bool
		kind      iqkvs.ErrorKind
	}{
		{
			name: "OneCommandRefusedWhenItRan",
			exec: func(c *server.Peer) {
				c.WriteLen(2)
				c.WriteOK()
				c.WriteError("OOM command not allowed when used memory > 'maxmemory'")
			},
			sentinel:  iqkvs.ErrCorrupt,
			ambiguous: true,
			kind:      iqkvs.KindCapacity,
		},
		{
			name: "AReplyThatCannotBeAttributed",
			exec: func(c *server.Peer) {
				c.WriteLen(1)
				c.WriteOK()
			},
			sentinel:  iqkvs.ErrCorrupt,
			ambiguous: true,
			kind:      iqkvs.KindCorrupt,
		},
		{
			name:     "ATransactionTheServerDiscarded",
			exec:     func(c *server.Peer) { c.WriteNull() },
			sentinel: iqkvs.ErrConflict,
			kind:     iqkvs.KindConflict,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			store := h.open(t)
			h.recordAnswering(t, scriptedExec(row.exec))

			items := []iqkvs.SetItem{
				{Key: "{t}a", Value: []byte("1"), TTL: time.Minute},
				{Key: "{t}b", Value: []byte("2"), TTL: time.Minute},
			}
			err := store.AtomicSetMany(t.Context(), items)
			if err == nil {
				t.Fatal("a transaction whose commands did not all succeed was reported as success")
			}
			if !errors.Is(err, row.sentinel) {
				t.Errorf("the error does not carry %v: %v", row.sentinel, err)
			}
			var opErr *iqkvs.OpError
			if !errors.As(err, &opErr) {
				t.Fatalf("the error is not an *OpError: %v", err)
			}
			if opErr.Kind != row.kind {
				t.Errorf("the failure is classified %v, want %v", opErr.Kind, row.kind)
			}
			if opErr.Ambiguous != row.ambiguous {
				t.Errorf("the failure is marked ambiguous=%v, want %v", opErr.Ambiguous, row.ambiguous)
			}
		})
	}
}

// TestAPartiallyAppliedTransactionCarriesTheServersOwnRefusal is the other half
// of the same error.
//
// A caller who has to know exactly why one command of their batch was refused
// reaches for errors.As, and the portable sentinel alone would leave them
// parsing text. The message says what happened to the batch and the chain says
// what the server said.
func TestAPartiallyAppliedTransactionCarriesTheServersOwnRefusal(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.recordAnswering(t, scriptedExec(func(c *server.Peer) {
		c.WriteLen(2)
		c.WriteOK()
		c.WriteError("NOPERM this user has no permissions to run the 'set' command")
	}))

	err := store.AtomicSetMany(t.Context(), []iqkvs.SetItem{
		{Key: "{t}a", Value: []byte("1"), TTL: time.Minute},
		{Key: "{t}b", Value: []byte("2"), TTL: time.Minute},
	})
	if err == nil {
		t.Fatal("a transaction one of whose commands was refused was reported as success")
	}
	if !errors.As(err, new(*rueidis.RedisError)) {
		t.Errorf("the server's own refusal did not survive: %v", err)
	}
	if !strings.Contains(err.Error(), "every item or none") {
		t.Errorf("the error does not say which promise did not hold: %v", err)
	}
	// And it carries no key, because an error reaches a log and a key is the
	// caller's data.
	for _, key := range []string{"{t}a", "{t}b"} {
		if strings.Contains(err.Error(), key) {
			t.Errorf("the error names a key: %v", err)
		}
	}
}

// TestATransactionThatSucceededIsStillSuccess keeps the check above from being
// one that refuses everything.
//
// It is the row that would catch a reading of the EXEC reply that treated an
// ordinary success as a failure, which is the way this fix could have gone
// wrong.
func TestATransactionThatSucceededIsStillSuccess(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	items := []iqkvs.SetItem{
		{Key: "{ok}a", Value: []byte("1"), TTL: time.Minute},
		{Key: "{ok}b", Value: []byte("2")},
	}
	if err := store.AtomicSetMany(ctx, items); err != nil {
		t.Fatalf("an ordinary indivisible batch was reported as a failure: %v", err)
	}
	for _, item := range items {
		value, found, err := store.Get(ctx, item.Key)
		if err != nil || !found || string(value) != string(item.Value) {
			t.Errorf("%q is %q, found=%v, err=%v", item.Key, value, found, err)
		}
	}
}

// loseExec reads EXEC and never answers it, and ends the connection at once when
// asked to.
//
// It is what a caller sees when a server ran the transaction and the reply was
// lost, and what they see when it did not run, which is why the error has to say
// nobody knows. MULTI is answered here for the reason [scriptedExec] gives.
func loseExec(hangUp bool) func(*server.Peer, string, []string) bool {
	var queuing, lost atomic.Bool
	return func(c *server.Peer, cmd string, _ []string) bool {
		switch {
		case cmd == "EXEC":
			lost.Store(true)
			if hangUp {
				c.Close()
			}
		case lost.Load():
			// The client library tidies the connection before giving it back,
			// and would wait minutes for a server that never answered that.
			c.Close()
		case cmd == "MULTI":
			queuing.Store(true)
			c.WriteOK()
		case queuing.Load():
			c.WriteInline("QUEUED")
		default:
			return false
		}
		return true
	}
}

// TestALostExecIsAmbiguous is the write a caller must not be told is safe to
// repeat.
//
// The client library answers every command of a batch with the connection's
// error, MULTI included, so a driver that reads the first of them as a refusal
// to queue calls a transaction that may have run one that certainly did not. How
// many of them it gives that error to depends on how the reply was lost, so a
// connection that ended and a caller who stopped waiting are both here.
func TestALostExecIsAmbiguous(t *testing.T) {
	transactional := casSubject{mode: CASTransaction, versioning: true}
	rows := []struct {
		name string
		call func(context.Context, *Store, CASStore, iqkvs.Version) error
	}{
		{"AtomicSetMany", func(ctx context.Context, s *Store, _ CASStore, _ iqkvs.Version) error {
			return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v"), TTL: time.Minute}})
		}},
		{"IncrementCarryingAnExpiry", func(ctx context.Context, s *Store, _ CASStore, _ iqkvs.Version) error {
			_, err := s.Increment(ctx, "k", 1, time.Minute)
			return err
		}},
		{"VersionedSet", func(ctx context.Context, _ *Store, c CASStore, _ iqkvs.Version) error {
			return c.Set(ctx, "held", []byte("v"))
		}},
		{"VersionedSetMany", func(ctx context.Context, _ *Store, c CASStore, _ iqkvs.Version) error {
			return c.(iqkvs.BatchWriter).SetMany(ctx, []iqkvs.SetItem{{Key: "held", Value: []byte("v")}})
		}},
		{"CompareAndSwap", func(ctx context.Context, _ *Store, c CASStore, held iqkvs.Version) error {
			_, _, err := c.(iqkvs.CompareAndSwapper).CompareAndSwap(ctx, "held", held, []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"CompareAndDelete", func(ctx context.Context, _ *Store, c CASStore, held iqkvs.Version) error {
			_, err := c.(iqkvs.CompareAndSwapper).CompareAndDelete(ctx, "held", held)
			return err
		}},
	}
	for _, loss := range []struct {
		name   string
		wait   time.Duration
		hangUp bool
	}{
		{"TheConnectionEnded", time.Minute, true},
		{"TheCallerStoppedWaiting", 100 * time.Millisecond, false},
	} {
		for _, row := range rows {
			t.Run(loss.name+"/"+row.name, func(t *testing.T) {
				h := newHarness(t, configAnswers, defaultSettings())
				store, versioned := h.open(t), transactional.openCAS(t, h)
				if err := versioned.Set(t.Context(), "held", []byte("before")); err != nil {
					t.Fatal(err)
				}
				held, _, err := versioned.(iqkvs.VersionedReader).GetVersioned(t.Context(), "held")
				if err != nil {
					t.Fatal(err)
				}
				h.recordAnswering(t, loseExec(loss.hangUp))

				ctx, cancel := context.WithTimeout(t.Context(), loss.wait)
				defer cancel()
				err = row.call(ctx, store, versioned, held.Version)
				if err == nil {
					t.Fatal("a transaction whose reply was lost was reported as success")
				}
				var opErr *iqkvs.OpError
				if !errors.As(err, &opErr) {
					t.Fatalf("the failure is %T: %v", err, err)
				}
				if !opErr.Ambiguous || iqkvs.IsRetryable(err) {
					t.Errorf("ambiguous=%v retryable=%v, and the server may have run it: %v",
						opErr.Ambiguous, iqkvs.IsRetryable(err), err)
				}
			})
		}
	}
}

// TestACommandTheServerWouldNotQueueIsNotAmbiguous is the other side of it: the
// server answered, and discarded the transaction.
func TestACommandTheServerWouldNotQueueIsNotAmbiguous(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.recordAnswering(t, func(c *server.Peer, cmd string, _ []string) bool {
		switch cmd {
		case "MULTI":
			c.WriteOK()
		case "SET", "INCRBY":
			c.WriteError("OOM command not allowed when used memory > 'maxmemory'")
		case "EXEC":
			c.WriteError("EXECABORT Transaction discarded because of previous errors.")
		default:
			return false
		}
		return true
	})
	for name, call := range map[string]func() error{
		"AtomicSetMany": func() error {
			return store.AtomicSetMany(t.Context(), []iqkvs.SetItem{{Key: "k", Value: []byte("v"), TTL: time.Minute}})
		},
		"Increment": func() error {
			_, err := store.Increment(t.Context(), "k", 1, time.Minute)
			return err
		},
	} {
		var opErr *iqkvs.OpError
		if err := call(); !errors.As(err, &opErr) || opErr.Ambiguous || opErr.Kind != iqkvs.KindCapacity {
			t.Errorf("%s: a transaction the server discarded is reported as %v", name, err)
		}
	}
}
