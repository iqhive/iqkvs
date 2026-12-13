package goredis

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// TestSetCarriesTheModifiersTheMappingClaims pins the commands the conformance
// mapping document says each write becomes.
//
// The mapping's native column is prose, and prose about a command is checked by
// building the command. Every row here is a distinction a caller depends on and
// that a behavioural test cannot see: KEEPTTL against no expiry looks the same
// on a key that has none, and NX against XX looks the same on a key in the
// state the condition happens to want.
//
// The argument order is part of what is pinned, and it is the other Redis
// driver's order. It does not have to be that order for the server to accept
// it, and it does have to be one order for the two drivers to be sending the
// same command: B-RD-01 compares its arms on the bytes that went over the wire,
// and two spellings of one SET are two different numbers of bytes for the same
// work.
func TestSetCarriesTheModifiersTheMappingClaims(t *testing.T) {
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
			got := renderArgs(setArgs("k", []byte("v"), row.options))
			if !slices.Equal(got, row.want) {
				t.Errorf("the command is %v, want %v", got, row.want)
			}
		})
	}
}

// TestDeleteIsUnlinkUnlessTheConfigurationSaysOtherwise pins criterion
// criterion 37's one call site.
//
// The two commands differ in which thread frees the value, and the server
// chooses that thread by the object's free effort rather than by the bytes it
// holds; a string's free effort is one however long the string is, so for the
// values this driver writes both free in the thread that answered. It is a
// setting rather than a line somebody chose because the keyspace may hold
// values this driver did not write, and the default here is the other Redis
// driver's default: the choice is a property of the server rather than of the
// client library, and a deployment that moved between the two drivers must not
// find a different command reaching its server. What the pinned servers said
// about the freeing is in TestIntegrationUnlinkDefersNoValueThisDriverWrites.
func TestDeleteIsUnlinkUnlessTheConfigurationSaysOtherwise(t *testing.T) {
	for _, row := range []struct {
		name     string
		blocking bool
		want     []string
	}{
		{name: "TheDefaultSendsUnlink", want: []string{"UNLINK", "a", "b"}},
		{name: "BlockingDeleteSendsDel", blocking: true, want: []string{"DEL", "a", "b"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			store := &Store{cfg: driverutil.KeepConfig(Config{BlockingDelete: row.blocking})}
			got := renderArgs(store.deleteArgs("a", "b"))
			if !slices.Equal(got, row.want) {
				t.Errorf("the command is %v, want %v", got, row.want)
			}
		})
	}
}

// TestTheCounterEncodingIsTheSharedOne decides that a counter written here is
// one the other Redis driver increments.
func TestTheCounterEncodingIsTheSharedOne(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	if _, err := store.Increment(ctx, "counter", 7, 0); err != nil {
		t.Fatalf("creating a counter: %v", err)
	}
	value, found, err := store.Get(ctx, "counter")
	if err != nil || !found {
		t.Fatalf("reading the counter back: found=%v err=%v", found, err)
	}
	if string(value) != "7" {
		t.Errorf("the counter is stored as %q; the shared encoding is decimal text", value)
	}
	if store.Descriptor().CounterEncoding != iqkvs.DecimalASCII {
		t.Errorf("the descriptor reports %v for the counter encoding", store.Descriptor().CounterEncoding)
	}
}

// renderArgs turns the arguments of a command into the text a reader compares.
//
// The value travels as a byte slice, because the client library writes it
// straight into the connection buffer without copying or interpreting it, so
// rendering it is what a table of expected arguments needs and is not what goes
// on the wire.
func renderArgs(args []any) []string {
	out := make([]string, 0, len(args))
	for _, arg := range args {
		switch v := arg.(type) {
		case string:
			out = append(out, v)
		case []byte:
			out = append(out, string(v))
		default:
			out = append(out, fmt.Sprint(v))
		}
	}
	return out
}

// TestACounterThatExpiresUnderAnIncrementKeepsAnExpiry is the key that used to
// live for ever.
//
// The key is there when the increment arrives and expires before it is applied.
// Whatever the increment then creates has to carry the expiry the caller gave,
// because a rate limit that never expires is a caller locked out for good.
func TestACounterThatExpiresUnderAnIncrementKeepsAnExpiry(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()
	if _, err := store.Increment(ctx, "window", 7, time.Minute); err != nil {
		t.Fatal(err)
	}
	expired := false
	h.recordAnswering(t, func(_ *server.Peer, cmd string, _ []string) bool {
		if cmd == "INCRBY" && !expired {
			expired = true
			h.server.Del("window")
		}
		return false
	})

	value, err := store.Increment(ctx, "window", 1, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !expired {
		t.Fatal("the key never expired, so this decided nothing")
	}
	if value != 1 {
		t.Errorf("the counter answered %d after the key had gone, want 1", value)
	}
	if left := h.server.TTL("window"); left <= 0 {
		t.Error("the counter was created again with no expiry")
	}
}

// TestARefusedIncrementCarryingAnExpiryChangesNothing holds the transaction to
// the errors the single command gives and to leaving the key as it was.
func TestARefusedIncrementCarryingAnExpiryChangesNothing(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()
	for _, row := range []struct {
		name, held string
		want       error
	}{
		{"Overflow", "9223372036854775807", iqkvs.ErrOverflow},
		{"NotAnInteger", "words", iqkvs.ErrNotAnInteger},
	} {
		t.Run(row.name, func(t *testing.T) {
			if err := store.SetTTL(ctx, "held", []byte(row.held), time.Hour); err != nil {
				t.Fatal(err)
			}
			_, err := store.Increment(ctx, "held", 1, time.Minute)
			if !errors.Is(err, row.want) {
				t.Errorf("the refusal is %v, want %v", err, row.want)
			}
			var opErr *iqkvs.OpError
			if errors.As(err, &opErr) && opErr.Ambiguous {
				t.Errorf("a refusal that changed nothing is ambiguous: %v", err)
			}
			if value, err := h.server.Get("held"); err != nil || value != row.held {
				t.Errorf("the key holds %q after a refusal: %v", value, err)
			}
			if left := h.server.TTL("held"); left != time.Hour {
				t.Errorf("the key's expiry is %v after a refusal, want the hour it had", left)
			}
		})
	}
}
