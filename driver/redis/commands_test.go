package redis

import (
	"context"
	"errors"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errutil"
	"github.com/redis/rueidis"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestSetCarriesTheModifiersTheMappingClaims pins the commands the conformance
// mapping document says each write becomes.
//
// The mapping's native column is prose, and prose about a command is checked by
// building the command. Every row here is a distinction a caller depends on and
// that a behavioural test cannot see: KEEPTTL against no expiry looks the same
// on a key that has none, and NX against XX looks the same on a key in the
// state the condition happens to want.
func TestSetCarriesTheModifiersTheMappingClaims(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)

	for _, row := range []struct {
		name    string
		options setOptions
		want    []string
	}{
		{
			name: "PlainWriteClearsAnyExpiry",
			want: []string{"SET", "k", "v"},
		},
		{
			name:    "WriteWithAnExpiry",
			options: setOptions{expiryMillis: 1500},
			want:    []string{"SET", "k", "v", "PX", "1500"},
		},
		{
			name:    "CreateIfAbsent",
			options: setOptions{onlyIfAbsent: true},
			want:    []string{"SET", "k", "v", "NX"},
		},
		{
			name:    "ReplaceIfPresent",
			options: setOptions{onlyIfPresent: true},
			want:    []string{"SET", "k", "v", "XX"},
		},
		{
			name:    "ReplaceKeepingTheExistingExpiry",
			options: setOptions{onlyIfPresent: true, keepExpiry: true},
			want:    []string{"SET", "k", "v", "XX", "KEEPTTL"},
		},
		{
			name:    "SwapReturnsThePreviousValue",
			options: setOptions{returnPrevious: true},
			want:    []string{"SET", "k", "v", "GET"},
		},
		{
			name:    "AnExpiryWinsOverKeepingOne",
			options: setOptions{expiryMillis: 10, keepExpiry: true},
			want:    []string{"SET", "k", "v", "PX", "10"},
		},
		{
			name:    "CreateWithAnExpiry",
			options: setOptions{onlyIfAbsent: true, expiryMillis: 60000},
			want:    []string{"SET", "k", "v", "NX", "PX", "60000"},
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			cmd := store.setCommand("k", []byte("v"), row.options)
			got := cmd.Commands()
			if !slices.Equal(got, row.want) {
				t.Errorf("the command is %v, want %v", got, row.want)
			}
		})
	}
}

// TestDeleteIsUnlink pins criterion 37's one call site.
//
// UNLINK returns as soon as the key is unlinked from the keyspace and frees the
// value elsewhere; DEL frees it before returning. Which is faster depends on the
// size of the value, which is what criterion 37 measures. The point of the single call
// site is that the answer changes one line and is inherited by DeleteMany and by
// Clear, so this pins what that line currently says.
func TestDeleteIsUnlink(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)

	single := store.deleteCommand("k")
	if got, want := single.Commands(), []string{"UNLINK", "k"}; !slices.Equal(got, want) {
		t.Errorf("the delete command is %v, want %v", got, want)
	}
	batched := store.deleteCommand("a", "b")
	if got, want := batched.Commands(), []string{"UNLINK", "a", "b"}; !slices.Equal(got, want) {
		t.Errorf("the batched delete command is %v, want %v", got, want)
	}
}

// TestExpiryRoundsUpToAMillisecond checks the direction every conversion in
// this repository rounds.
//
// Up, always. A key that disappears before the caller asked for it is data
// loss; one that lingers for a fraction of a millisecond is untidiness. PX takes
// whole milliseconds, so anything finer has to go somewhere.
func TestExpiryRoundsUpToAMillisecond(t *testing.T) {
	for _, row := range []struct {
		name     string
		ttl      time.Duration
		required bool
		want     int64
		refuses  bool
	}{
		{name: "Exact", ttl: 2 * time.Millisecond, want: 2},
		{name: "RoundsUp", ttl: 1500 * time.Microsecond, want: 2},
		{name: "NeverRoundsToNothing", ttl: time.Nanosecond, want: 1},
		{name: "ZeroMeansNoExpiry", ttl: 0, want: 0},
		{name: "ZeroIsRefusedWhereAnExpiryIsTheWholePoint", ttl: 0, required: true, refuses: true},
		{name: "NegativeIsRefused", ttl: -time.Second, refuses: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			got, err := expiryFor(iqkvs.OpSet, row.ttl, row.required)
			if row.refuses {
				if err == nil {
					t.Fatalf("an expiry of %v was accepted as %d", row.ttl, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("an expiry of %v was refused: %v", row.ttl, err)
			}
			if got != row.want {
				t.Errorf("an expiry of %v became %d milliseconds, want %d", row.ttl, got, row.want)
			}
		})
	}
}

// TestIncrementCreatesWithItsExpiryAndDoesNotRefreshOne is the behaviour the
// two-command path exists for.
//
// The portable contract says the expiry applies only where the call created the
// key. Redis has no single command for that, and the obvious arrangement,
// INCRBY followed by PEXPIRE, cannot tell a key this call created from one that
// already held zero. Getting that wrong gives a permanent key an expiry, so the
// counter is written conditionally instead and this is the difference in
// behaviour that decides which arrangement is in the code.
func TestIncrementCreatesWithItsExpiryAndDoesNotRefreshOne(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	t.Run("AnExistingPermanentKeyStaysPermanent", func(t *testing.T) {
		// The key holds zero, which is what makes the naive arrangement fail:
		// after an increment of five it holds five, exactly as a key this call
		// created would.
		if err := store.Set(ctx, "permanent", []byte("0")); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Increment(ctx, "permanent", 5, time.Minute); err != nil {
			t.Fatal(err)
		}
		info, err := store.Expiration(ctx, "permanent")
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationPersistent {
			t.Errorf("a permanent counter became %v after an increment that carried an expiry", info.State)
		}
	})

	t.Run("ACreatedKeyGetsTheExpiry", func(t *testing.T) {
		value, err := store.Increment(ctx, "created", 5, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if value != 5 {
			t.Errorf("the counter was created holding %d, want 5", value)
		}
		info, err := store.Expiration(ctx, "created")
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationScheduled {
			t.Errorf("a counter created with an expiry is %v", info.State)
		}
		// And it reads back as the portable encoding, so an ordinary Get of a
		// counter is text a caller can parse.
		if raw, _, _ := store.Get(ctx, "created"); string(raw) != "5" {
			t.Errorf("the counter reads back as %q, and the declared encoding is decimal text", raw)
		}
	})
}

// TestAppendFillsTheCallersBuffer checks the conformance criteria's requirement of this
// backend.
//
// It is the allocation-aware read: with a buffer pool a read costs nothing per
// operation, which is only true if the value goes into the buffer the caller
// brought rather than into a new one.
func TestAppendFillsTheCallersBuffer(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "k", []byte("value")); err != nil {
		t.Fatal(err)
	}

	buffer := make([]byte, 0, 64)
	out, found, err := store.Append(ctx, "k", buffer)
	if err != nil || !found {
		t.Fatalf("found=%v err=%v", found, err)
	}
	if string(out) != "value" {
		t.Errorf("the buffer holds %q", out)
	}
	if cap(out) != cap(buffer) {
		t.Errorf("the value did not go into the caller's buffer: capacity went from %d to %d", cap(buffer), cap(out))
	}

	// A prefix already in the buffer is kept, which is what makes it an
	// append rather than a read into a buffer.
	out, _, err = store.Append(ctx, "k", append(buffer, "prefix:"...))
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != "prefix:value" {
		t.Errorf("appending to a buffer with a prefix gave %q", out)
	}

	// A miss leaves the buffer exactly as it was.
	out, found, err = store.Append(ctx, "absent", append(buffer, "kept"...))
	if err != nil || found {
		t.Fatalf("a miss reported found=%v err=%v", found, err)
	}
	if string(out) != "kept" {
		t.Errorf("a miss changed the caller's buffer to %q", out)
	}
}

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
	if _, ok := errutil.AsType[*rueidis.RedisError](err); !ok {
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

// TestPrefixScanReturnsExactlyItsOwnKeys is the assertion the conformance suite
// cannot make about this driver.
//
// The descriptor says an enumeration may miss a key and may yield one twice, so
// the suite stops comparing the result of a prefix scan with what was written.
// Those two claims are about a cluster whose slots move and about a server
// whose hash table rehashes, and neither happens on the server in front of this
// test. So the comparison the suite gave up is made here, where it holds.
func TestPrefixScanReturnsExactlyItsOwnKeys(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	under := []string{"a:1", "a:2", "a:3"}
	outside := []string{"b:1", "b:2", "ab:1", "", "a"}
	for _, key := range append(slices.Clone(under), outside...) {
		if key == "" {
			continue
		}
		if err := store.Set(ctx, key, []byte(key)); err != nil {
			t.Fatal(err)
		}
	}

	var keys []string
	values := map[string]string{}
	for entry, err := range store.Scan(ctx, iqkvs.ScanOptions{Prefix: "a:", Limit: 100, Values: true}) {
		if err != nil {
			t.Fatalf("scanning: %v", err)
		}
		keys = append(keys, entry.Key)
		values[entry.Key] = string(entry.Value)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, under) {
		t.Errorf("the prefix scan returned %v, want %v", keys, under)
	}
	for _, key := range under {
		if values[key] != key {
			t.Errorf("the entry for %q carried the value %q", key, values[key])
		}
	}
}

// TestScanPagesAndDeduplicates drives the parts of an enumeration that no
// in-process Redis reaches.
//
// The emulator answers every SCAN in one page with a zero cursor, so the cursor
// loop, the bound across pages, the duplicate suppression and the walk over
// several nodes are all dead code against it. They are what this driver's
// descriptor promises about, so they are driven here by page sources that
// behave the way a cluster does, which decides this driver's walk rather than
// any server's cursor.
func TestScanPagesAndDeduplicates(t *testing.T) {
	pagesOf := func(pages ...[]string) pager {
		at := 0
		return func(context.Context, uint64) ([]string, uint64, error) {
			page := pages[at]
			at++
			if at < len(pages) {
				// Any non-zero cursor means "ask again"; the value itself is
				// the server's and is never interpreted here.
				return page, uint64(at), nil
			}
			return page, 0, nil
		}
	}

	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)

	t.Run("EveryPageIsYielded", func(t *testing.T) {
		got := collect(t, store, iqkvs.ScanOptions{Limit: 100}, []pager{
			pagesOf([]string{"a", "b"}, []string{"c"}, nil, []string{"d"}),
		})
		if want := []string{"a", "b", "c", "d"}; !slices.Equal(got, want) {
			t.Errorf("the walk yielded %v, want %v", got, want)
		}
	})

	t.Run("EveryNodeIsWalked", func(t *testing.T) {
		got := collect(t, store, iqkvs.ScanOptions{Limit: 100}, []pager{
			pagesOf([]string{"a"}, []string{"b"}),
			pagesOf([]string{"c"}),
		})
		if want := []string{"a", "b", "c"}; !slices.Equal(got, want) {
			t.Errorf("the walk yielded %v, want %v", got, want)
		}
	})

	t.Run("TheBoundHoldsAcrossPages", func(t *testing.T) {
		got := collect(t, store, iqkvs.ScanOptions{Limit: 3}, []pager{
			pagesOf([]string{"a", "b"}, []string{"c", "d"}, []string{"e"}),
		})
		if want := []string{"a", "b", "c"}; !slices.Equal(got, want) {
			t.Errorf("a scan limited to three yielded %v, want %v", got, want)
		}
	})

	t.Run("WithoutDedupADuplicateIsYieldedTwice", func(t *testing.T) {
		// This is what the descriptor's MayDuplicate means, and a caller who
		// has not asked for the memory gets it rather than paying for a map.
		got := collect(t, store, iqkvs.ScanOptions{Limit: 100}, []pager{
			pagesOf([]string{"a", "b"}, []string{"a", "c"}),
		})
		if want := []string{"a", "b", "a", "c"}; !slices.Equal(got, want) {
			t.Errorf("the walk yielded %v, want %v", got, want)
		}
	})

	t.Run("DedupYieldsNoKeyTwice", func(t *testing.T) {
		got := collect(t, store, iqkvs.ScanOptions{Limit: 100, Dedup: true}, []pager{
			pagesOf([]string{"a", "b"}, []string{"a", "c"}, []string{"b", "a"}),
		})
		if want := []string{"a", "b", "c"}; !slices.Equal(got, want) {
			t.Errorf("a deduplicated walk yielded %v, want %v", got, want)
		}
	})

	t.Run("DedupSpansNodes", func(t *testing.T) {
		// A key that moved between two nodes while the enumeration ran is the
		// case the descriptor's MayDuplicate is really about.
		got := collect(t, store, iqkvs.ScanOptions{Limit: 100, Dedup: true}, []pager{
			pagesOf([]string{"moved", "a"}),
			pagesOf([]string{"moved", "b"}),
		})
		if want := []string{"moved", "a", "b"}; !slices.Equal(got, want) {
			t.Errorf("a deduplicated walk over two nodes yielded %v, want %v", got, want)
		}
	})

	t.Run("AFailingPageStopsTheWalk", func(t *testing.T) {
		boom := errors.New("the node stopped answering")
		var got []string
		var failure error
		store.walk(t.Context(), iqkvs.ScanOptions{Limit: 100}, []pager{
			func(context.Context, uint64) ([]string, uint64, error) { return nil, 0, boom },
			pagesOf([]string{"never-reached"}),
		}, func(key string, _ []byte, _ bool) bool {
			got = append(got, key)
			return true
		}, func(err error) { failure = err })

		if !errors.Is(failure, boom) {
			t.Errorf("the walk reported %v, want the node's own failure", failure)
		}
		if len(got) != 0 {
			t.Errorf("the walk yielded %v after a page failed", got)
		}
	})

	t.Run("BreakingOutStopsTheWalk", func(t *testing.T) {
		var got []string
		store.walk(t.Context(), iqkvs.ScanOptions{Limit: 100}, []pager{
			pagesOf([]string{"a", "b"}, []string{"c"}),
		}, func(key string, _ []byte, _ bool) bool {
			got = append(got, key)
			return false
		}, func(err error) { t.Errorf("the walk failed: %v", err) })

		if want := []string{"a"}; !slices.Equal(got, want) {
			t.Errorf("the walk yielded %v after the consumer stopped, want %v", got, want)
		}
	})
}

// collect runs a walk over scripted pages and returns the keys it yielded.
func collect(t *testing.T, store *Store, o iqkvs.ScanOptions, sources []pager) []string {
	t.Helper()
	var got []string
	store.walk(t.Context(), o, sources, func(key string, _ []byte, _ bool) bool {
		got = append(got, key)
		return true
	}, func(err error) { t.Fatalf("the walk failed: %v", err) })
	return got
}

// TestDedupCostsTheSameAnswerOnAServerThatDoesNotDuplicate checks the option
// end to end.
//
// The option's whole point is that a caller pays memory for a guarantee. On a
// server that does not duplicate, paying it must change nothing, which is what
// says the suppression removes duplicates rather than keys.
func TestDedupCostsTheSameAnswerOnAServerThatDoesNotDuplicate(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	for _, key := range []string{"k:1", "k:2", "k:3", "k:4"} {
		if err := store.Set(ctx, key, []byte(key)); err != nil {
			t.Fatal(err)
		}
	}

	read := func(dedup bool) []string {
		var keys []string
		for key, err := range store.Keys(ctx, iqkvs.ScanOptions{Prefix: "k:", Limit: 100, Dedup: dedup}) {
			if err != nil {
				t.Fatalf("scanning: %v", err)
			}
			keys = append(keys, key)
		}
		slices.Sort(keys)
		return keys
	}
	if plain, deduplicated := read(false), read(true); !slices.Equal(plain, deduplicated) {
		t.Errorf("deduplicating changed the answer: %v against %v", plain, deduplicated)
	}
}

// TestScanCommandCarriesThePrefixAndTheCount pins the command an enumeration
// sends.
//
// Two of its arguments are the whole of what makes a prefix scan cheap, and
// neither shows in the result: MATCH is why a prefix scan does not transfer the
// keys it discards, and COUNT is why it is not one round trip per key. A driver
// that dropped either would return the same answer and cost a great deal more,
// which is exactly the sort of defect that survives a conformance suite.
func TestScanCommandCarriesThePrefixAndTheCount(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	node := store.client

	for _, row := range []struct {
		name    string
		options iqkvs.ScanOptions
		count   string
	}{
		{"TheConfiguredDefault", iqkvs.ScanOptions{Limit: 10}, "256"},
		{"TheCallersOwn", iqkvs.ScanOptions{Limit: 10, BatchSize: 7}, "7"},
	} {
		t.Run(row.name, func(t *testing.T) {
			cmd := store.scanCommand(node, matchPattern("user:"), 42, store.scanCount(row.options))
			got := cmd.Commands()
			want := []string{"SCAN", "42", "MATCH", "user:*", "COUNT", row.count}
			if !slices.Equal(got, want) {
				t.Errorf("the scan command is %v, want %v", got, want)
			}
		})
	}

	if DefaultScanBatchSize != 256 {
		t.Errorf("the default batch size is %d and this test pins 256 into the command above", DefaultScanBatchSize)
	}
}

// TestScanWithValuesDropsAKeyWhoseValueIsGone checks what an enumeration does
// with a key that is deleted while it runs.
//
// The keys come back from SCAN and the values from a later MGET, so a key can
// be present in the first and absent from the second. Yielding it with no value
// would read as an empty value, which is a thing a caller acts on; dropping it
// is one of the ways the descriptor's MayMiss is true.
func TestScanWithValuesDropsAKeyWhoseValueIsGone(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "kept", []byte("v")); err != nil {
		t.Fatal(err)
	}

	// The scripted page names a key that is not in the keyspace, which is what
	// a key deleted between the two commands looks like from here.
	var withValues []string
	store.walk(ctx, iqkvs.ScanOptions{Limit: 10, Values: true}, []pager{
		func(context.Context, uint64) ([]string, uint64, error) {
			return []string{"kept", "vanished"}, 0, nil
		},
	}, func(key string, _ []byte, found bool) bool {
		if !found {
			return true
		}
		withValues = append(withValues, key)
		return true
	}, func(err error) { t.Fatalf("the walk failed: %v", err) })

	if want := []string{"kept"}; !slices.Equal(withValues, want) {
		t.Errorf("the walk yielded %v with values, want %v", withValues, want)
	}

	// The sequence a caller uses drops it too, rather than handing over a key
	// with an empty value.
	var got []string
	for entry, err := range store.Scan(ctx, iqkvs.ScanOptions{Limit: 10, Values: true}) {
		if err != nil {
			t.Fatalf("scanning: %v", err)
		}
		if string(entry.Value) != "v" {
			t.Errorf("the entry for %q carried %q", entry.Key, entry.Value)
		}
		got = append(got, entry.Key)
	}
	if want := []string{"kept"}; !slices.Equal(got, want) {
		t.Errorf("the scan yielded %v, want %v", got, want)
	}
}
