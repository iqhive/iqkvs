package redis

import (
	"slices"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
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
// value elsewhere; DEL frees it before returning. Which of the two a deployment
// wants depends on the size of its values, which is what criterion 37 measures, so the
// command is a setting and this pins what the setting's default sends.
// deletecommand_test.go drives the other value of it, and drives every removal
// this driver performs rather than this one.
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
