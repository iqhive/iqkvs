package goredis

import (
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"
	"github.com/redis/go-redis/v9"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/rediswire"
)

// openCluster opens a store in cluster mode against the in-process server, which
// answers the topology commands as one node owning every slot.
func openCluster(tb testing.TB, h *harness) *Store {
	tb.Helper()
	cfg := h.config()
	cfg.Cluster = true
	store, err := Open(tb.Context(), cfg)
	if err != nil {
		tb.Fatalf("opening a store in cluster mode: %v", err)
	}
	tb.Cleanup(func() { _ = store.Close() })
	return store
}

// clusterWrite is one write and the command whose arrival says it was sent.
type clusterWrite struct {
	name    string
	command string
	call    func(*testing.T, *Store) error
}

// clusterWrites is every way this driver changes something, by the three routes
// the client library has: one command, a pipeline and a transaction.
func clusterWrites() []clusterWrite {
	one := []iqkvs.SetItem{{Key: "k", Value: []byte("v")}}
	expiring := []iqkvs.SetItem{{Key: "k", Value: []byte("v"), TTL: time.Minute}}
	return []clusterWrite{
		{"Set", "SET", func(t *testing.T, s *Store) error { return s.Set(t.Context(), "k", []byte("v")) }},
		{"SetTTL", "SET", func(t *testing.T, s *Store) error { return s.SetTTL(t.Context(), "k", []byte("v"), time.Minute) }},
		{"Create", "SET", func(t *testing.T, s *Store) error {
			_, err := s.Create(t.Context(), "k", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Swap", "SET", func(t *testing.T, s *Store) error {
			_, _, err := s.Swap(t.Context(), "k", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Increment", "INCRBY", func(t *testing.T, s *Store) error {
			_, err := s.Increment(t.Context(), "k", 1, 0)
			return err
		}},
		{"IncrementCarryingAnExpiry", "EXEC", func(t *testing.T, s *Store) error {
			_, err := s.Increment(t.Context(), "k", 1, time.Minute)
			return err
		}},
		{"Touch", "PEXPIRE", func(t *testing.T, s *Store) error {
			_, err := s.Touch(t.Context(), "k", time.Minute)
			return err
		}},
		{"Persist", "PERSIST", func(t *testing.T, s *Store) error {
			_, err := s.Persist(t.Context(), "k")
			return err
		}},
		{"GetAndTouch", "GETEX", func(t *testing.T, s *Store) error {
			_, _, err := s.GetAndTouch(t.Context(), "k", time.Minute)
			return err
		}},
		{"Delete", "UNLINK", func(t *testing.T, s *Store) error { return s.Delete(t.Context(), "k") }},
		{"SetMany", "MSET", func(t *testing.T, s *Store) error { return s.SetMany(t.Context(), one) }},
		{"SetManyCarryingAnExpiry", "SET", func(t *testing.T, s *Store) error { return s.SetMany(t.Context(), expiring) }},
		{"DeleteMany", "UNLINK", func(t *testing.T, s *Store) error { return s.DeleteMany(t.Context(), []string{"k"}) }},
		{"AtomicSetMany", "MSET", func(t *testing.T, s *Store) error { return s.AtomicSetMany(t.Context(), one) }},
		{"AtomicSetManyCarryingAnExpiry", "EXEC", func(t *testing.T, s *Store) error { return s.AtomicSetMany(t.Context(), expiring) }},
		{"AtomicDeleteMany", "UNLINK", func(t *testing.T, s *Store) error { return s.AtomicDeleteMany(t.Context(), []string{"k"}) }},
	}
}

// requireAmbiguous fails unless an error says nobody knows whether the write
// happened and nothing may repeat it unasked.
func requireAmbiguous(t *testing.T, err error) {
	t.Helper()
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("a write whose reply was lost gave %v", err)
	}
	if !opErr.Ambiguous || iqkvs.IsRetryable(err) {
		t.Errorf("ambiguous=%v retryable=%v for a write whose reply was lost: %v", opErr.Ambiguous, iqkvs.IsRetryable(err), err)
	}
}

// TestAClusterWriteWhoseReplyIsLostIsSentOnce is the increment that was applied
// twice.
//
// The cluster client resends a command whose connection ended, up to
// MaxRedirects times and whatever MaxRetries says. The server here reads every
// write and hangs up on it, which is what a caller sees when the write was
// applied and the reply was lost, so a second arrival is a second application.
func TestAClusterWriteWhoseReplyIsLostIsSentOnce(t *testing.T) {
	for _, row := range clusterWrites() {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			store := openCluster(t, h)
			rec := h.recordAnswering(t, func(c *server.Peer, cmd string, _ []string) bool {
				if cmd != row.command {
					return false
				}
				c.Close()
				return true
			})
			err := row.call(t, store)
			if got := rec.count(row.command); got != 1 {
				t.Errorf("one call sent %d %s commands", got, row.command)
			}
			requireAmbiguous(t, err)
		})
	}
}

// TestAClusterWriteThatTimesOutIsSentOnce is the same for a server that is slow
// rather than gone, where the first attempt is the likeliest of all to be
// applied.
func TestAClusterWriteThatTimesOutIsSentOnce(t *testing.T) {
	for _, row := range clusterWrites() {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			cfg := h.config()
			cfg.Cluster = true
			cfg.ReadTimeout = 100 * time.Millisecond
			store, err := Open(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			stalled := atomic.Bool{}
			rec := h.recordAnswering(t, func(_ *server.Peer, cmd string, _ []string) bool {
				// Read and not answered, and neither is anything behind it: the
				// next reply on the connection would be taken for this one's.
				if cmd == row.command {
					stalled.Store(true)
				}
				return stalled.Load()
			})
			err = row.call(t, store)
			if got := rec.count(row.command); got != 1 {
				t.Errorf("one call sent %d %s commands", got, row.command)
			}
			requireAmbiguous(t, err)
		})
	}
}

// movedTo makes a server send every command that names a key to another one, as
// the old owner of a slot does, and says whether it ever did.
func (h *harness) movedTo(t *testing.T, owner *harness) func() bool {
	t.Helper()
	moved := "MOVED " + strconv.Itoa(int(rediswire.SlotOf("k"))) + " " + owner.server.Addr()
	rec := h.recordAnswering(t, func(c *server.Peer, cmd string, _ []string) bool {
		switch cmd {
		case "MULTI":
			c.WriteOK()
		case "EXEC":
			c.WriteError("EXECABORT Transaction discarded because of previous errors.")
		case "SET", "MSET", "GET", "INCRBY", "PEXPIRE", "PERSIST", "EXISTS", "GETEX", "UNLINK":
			c.WriteError(moved)
		default:
			return false
		}
		return true
	})
	return func() bool {
		for _, cmd := range rec.take() {
			if cmd[0] != "CLUSTER" {
				return true
			}
		}
		return false
	}
}

// TestAClusterWriteStillFollowsAMovedSlot is what turning the cluster's loop off
// would have broken.
func TestAClusterWriteStillFollowsAMovedSlot(t *testing.T) {
	for _, row := range clusterWrites() {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			store := openCluster(t, h)
			owner := newHarness(t, configAnswers, defaultSettings())
			arrived := owner.record(t)
			redirected := h.movedTo(t, owner)

			if err := row.call(t, store); err != nil {
				t.Errorf("a write whose slot had moved failed: %v", err)
			}
			if !redirected() {
				t.Fatal("nothing was redirected, so this decided nothing")
			}
			if got := arrived.count(row.command); got != 1 {
				t.Errorf("the slot's owner was sent %d %s commands, want one", got, row.command)
			}
		})
	}
}

// TestAClusterWriteLostAfterARedirectIsAmbiguous holds the classification to the
// last thing that happened.
//
// The library leaves the redirection on a pipeline's commands when the node they
// were redirected to hangs up, and a redirection is a write that certainly did
// not happen.
func TestAClusterWriteLostAfterARedirectIsAmbiguous(t *testing.T) {
	for _, row := range clusterWrites() {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			store := openCluster(t, h)
			owner := newHarness(t, configAnswers, defaultSettings())
			arrived := owner.recordAnswering(t, func(c *server.Peer, cmd string, _ []string) bool {
				if cmd != row.command {
					return false
				}
				c.Close()
				return true
			})
			h.movedTo(t, owner)

			err := row.call(t, store)
			if got := arrived.count(row.command); got != 1 {
				t.Errorf("the slot's owner was sent %d %s commands, want one", got, row.command)
			}
			requireAmbiguous(t, err)
		})
	}
}

// TestAClusterPipelineIsNotResentForOneRefusal is the batch that was applied
// twice because its first command was refused.
func TestAClusterPipelineIsNotResentForOneRefusal(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := openCluster(t, h)
	rec := h.recordAnswering(t, func(c *server.Peer, cmd string, args []string) bool {
		if cmd != "SET" || args[0] != "{s}refused" {
			return false
		}
		c.WriteError("LOADING Redis is loading the dataset in memory")
		return true
	})
	err := store.SetMany(t.Context(), []iqkvs.SetItem{
		{Key: "{s}refused", Value: []byte("1"), TTL: time.Minute},
		{Key: "{s}applied", Value: []byte("2"), TTL: time.Minute},
	})
	var batch *iqkvs.BatchError
	if !errors.As(err, &batch) || len(batch.Indexes) != 1 || batch.Indexes[0] != 0 {
		t.Errorf("the batch reports %v, want its first item alone", err)
	}
	if got := rec.count("SET"); got != 2 {
		t.Errorf("a batch of two sent %d SETs", got)
	}
}

// TestAStoreOverAClusterReportsWhatItsClientDoes holds the report to the loop a
// cluster client really has.
func TestAStoreOverAClusterReportsWhatItsClientDoes(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	if policy := openCluster(t, h).RetryPolicy(); policy.Retries || !policy.Known {
		t.Errorf("a store Open built reports %+v, and it resends no write", policy)
	}

	for _, row := range []struct {
		name      string
		retries   int
		redirects int
		want      int
	}{
		{"Defaults", 0, 0, 3},
		{"RetriesOff", -1, 0, 3},
		{"RetriesOnTopOfRedirects", 2, 1, 5},
		{"RedirectsOff", 0, -1, 0},
	} {
		t.Run(row.name, func(t *testing.T) {
			client := redis.NewClusterClient(&redis.ClusterOptions{
				Addrs:        []string{h.server.Addr()},
				MaxRetries:   row.retries,
				MaxRedirects: row.redirects,
			})
			t.Cleanup(func() { _ = client.Close() })
			store, err := New(t.Context(), client, Config{Name: "lent"})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })

			policy := store.RetryPolicy()
			if policy.Retries != (row.want > 0) || policy.Attempts != row.want {
				t.Errorf("the store reports %+v, want %d further attempts", policy, row.want)
			}
			if noted := hasNoteMentioning(store.Descriptor().Notes, "MaxRedirects"); noted != (row.want > 0) {
				t.Errorf("a note naming MaxRedirects is %v for a client that resends %d times", noted, row.want)
			}

			// The count is held to what arrives, because a number read off the
			// options is a claim about the library.
			rec := h.recordAnswering(t, func(c *server.Peer, cmd string, _ []string) bool {
				if cmd != "INCRBY" {
					return false
				}
				c.Close()
				return true
			})
			if _, err := store.Increment(t.Context(), "k", 1, 0); err == nil {
				t.Fatal("a write nobody answered succeeded")
			}
			if got := rec.count("INCRBY"); got != row.want+1 {
				t.Errorf("the borrowed client sent %d commands and the store reports %d further attempts", got, policy.Attempts)
			}
		})
	}
}
