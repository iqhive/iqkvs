package redis

import (
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestTheNativeColumnIsWhatArrives holds the mapping document's Native column
// to the commands the server received.
//
// The gate in kvtest.CheckMapping compares capability bits, support levels and
// refusals, all of which are the descriptor's. The Native column is the mapping
// itself and is prose, so until something counts it a row can say EXISTS while
// the code sends a GET whose value is thrown away: both leave the keyspace
// exactly as they found it, both answer the caller identically, and only the
// server's record of what arrived tells them apart. That substitution is the
// one the checkpoint singles out, and the same is true of GETEX becoming a GET
// and a PEXPIRE.
//
// Each row therefore decides two things at once. What arrived must be what the
// row expects, and the document's cell for that capability must name each of
// them, so a change to the code that is not made in the document fails here and
// so does the reverse.
func TestTheNativeColumnIsWhatArrives(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	ctx := t.Context()
	native := nativeColumn(t)

	keys := []string{"a", "b"}
	seed := func() {
		for _, key := range keys {
			if err := store.Set(ctx, key, []byte(key)); err != nil {
				t.Fatal(err)
			}
		}
	}

	for _, row := range []struct {
		// capability is the row of the document this is about.
		capability string
		name       string
		call       func()
		// want is the commands the server must receive, in order.
		want []string
		// alsoNamed are arguments the document must name beside the commands,
		// where the modifier is the whole of what makes the mapping right.
		alsoNamed []string
		// never are commands this operation must not send, which is how an
		// emulation over a read is told from the command that answers.
		never []string
	}{
		{
			capability: "exists", name: "Exists",
			call: func() { _, _ = store.Exists(ctx, "a") },
			want: []string{"EXISTS"}, never: []string{"GET"},
		},
		{
			capability: "ttl", name: "SetTTL",
			call:      func() { _ = store.SetTTL(ctx, "a", []byte("v"), time.Minute) },
			want:      []string{"SET"},
			alsoNamed: []string{"PX"},
		},
		{
			capability: "ttl", name: "Touch",
			call: func() { _, _ = store.Touch(ctx, "a", time.Minute) },
			want: []string{"PEXPIRE"},
		},
		{
			capability: "ttl", name: "GetAndTouch",
			call: func() { _, _, _ = store.GetAndTouch(ctx, "a", time.Minute) },
			want: []string{"GETEX"}, never: []string{"GET", "PEXPIRE"},
		},
		{
			capability: "ttl", name: "Expiration",
			call: func() { _, _ = store.Expiration(ctx, "a") },
			want: []string{"PTTL"}, never: []string{"TTL"},
		},
		{
			capability: "ttl", name: "Persist",
			call: func() { _, _ = store.Persist(ctx, "a") },
			want: []string{"PERSIST", "EXISTS"},
		},
		{
			capability: "batch", name: "GetMany",
			call: func() { _, _ = store.GetMany(ctx, keys, nil) },
			want: []string{"MGET"}, never: []string{"GET"},
		},
		{
			capability: "batch", name: "SetMany",
			call: func() {
				_ = store.SetMany(ctx, []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")}})
			},
			want: []string{"MSET"},
		},
		{
			capability: "batch", name: "DeleteMany",
			call: func() { _ = store.DeleteMany(ctx, keys) },
			want: []string{"UNLINK"}, never: []string{"DEL"},
		},
		{
			capability: "atomic_batch", name: "AtomicSetManyWithoutExpiries",
			call: func() {
				_ = store.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "{s}a", Value: []byte("1")}, {Key: "{s}b", Value: []byte("2")}})
			},
			want: []string{"MSET"},
		},
		{
			capability: "atomic_batch", name: "AtomicSetManyWithAnExpiry",
			call: func() {
				_ = store.AtomicSetMany(ctx, []iqkvs.SetItem{
					{Key: "{s}a", Value: []byte("1"), TTL: time.Minute},
					{Key: "{s}b", Value: []byte("2")},
				})
			},
			want: []string{"MULTI", "SET", "SET", "EXEC"},
		},
		{
			capability: "atomic_batch", name: "AtomicDeleteMany",
			call: func() { _ = store.AtomicDeleteMany(ctx, []string{"{s}a", "{s}b"}) },
			want: []string{"UNLINK"},
		},
		{
			capability: "conditional", name: "Create",
			call:      func() { _, _ = store.Create(ctx, "fresh", []byte("v"), iqkvs.WriteOptions{}) },
			want:      []string{"SET"},
			alsoNamed: []string{"NX"},
		},
		{
			capability: "conditional", name: "Replace",
			call:      func() { _, _ = store.Replace(ctx, "a", []byte("v"), iqkvs.WriteOptions{}) },
			want:      []string{"SET"},
			alsoNamed: []string{"XX"},
		},
		{
			capability: "swap", name: "Swap",
			call:      func() { _, _, _ = store.Swap(ctx, "a", []byte("v"), iqkvs.WriteOptions{}) },
			want:      []string{"SET"},
			alsoNamed: []string{"GET"},
		},
		{
			capability: "counter", name: "IncrementWithoutAnExpiry",
			call: func() { _, _ = store.Increment(ctx, "counter", 1, 0) },
			want: []string{"INCRBY"},
		},
		{
			capability: "counter", name: "IncrementCarryingAnExpiry",
			call:      func() { _, _ = store.Increment(ctx, "counter", 1, time.Minute) },
			want:      []string{"MULTI", "SET", "INCRBY", "EXEC"},
			alsoNamed: []string{"NX", "PX"},
		},
		{
			capability: "scan", name: "Keys",
			call: func() {
				for range store.Keys(ctx, iqkvs.ScanOptions{Prefix: "a", Unbounded: true}) {
				}
			},
			want:      []string{"SCAN"},
			alsoNamed: []string{"MATCH", "COUNT"},
			never:     []string{"KEYS", "MGET"},
		},
		{
			capability: "scan", name: "ScanWithValues",
			call: func() {
				for range store.Scan(ctx, iqkvs.ScanOptions{Prefix: "a", Unbounded: true, Values: true}) {
				}
			},
			want: []string{"SCAN", "MGET"},
		},
		{
			capability: "len", name: "Len",
			call: func() { _, _ = store.Len(ctx) },
			want: []string{"DBSIZE"},
		},
		{
			capability: "prefix_delete", name: "DeletePrefix",
			call: func() { _ = store.DeletePrefix(ctx, "a") },
			want: []string{"SCAN", "UNLINK"},
		},
		{
			capability: "bytes", name: "Bytes",
			call: func() { _, _ = store.Bytes(ctx) },
			want: nil,
		},
	} {
		t.Run(row.capability+"/"+row.name, func(t *testing.T) {
			seed()
			sent := h.record(t)
			row.call()
			got := commandNames(sent.take())

			if !slices.Equal(got, row.want) {
				t.Errorf("the server received %v, and the mapping says %v", got, row.want)
			}
			for _, forbidden := range row.never {
				if slices.Contains(got, forbidden) {
					t.Errorf("the server received %s, which is the emulation this row exists to refuse: %v", forbidden, got)
				}
			}

			cell, ok := native[row.capability]
			if !ok {
				t.Fatalf("the mapping document has no %q row, and this operation is one", row.capability)
			}
			for _, token := range append(append([]string{}, row.want...), row.alsoNamed...) {
				if !strings.Contains(cell, token) {
					t.Errorf("the document's %s row does not name %s: %q", row.capability, token, cell)
				}
			}
		})
	}
}

// nativeColumn reads the Native column of the mapping document's table of
// portable operations.
//
// It is read here rather than in kvtest because the column is prose about
// commands, and commands are the one thing a toolkit that knows no backend
// cannot check. The parsing is deliberately literal: a table row is a line
// beginning with a pipe, its first cell is the capability and its third is the
// mapping.
func nativeColumn(tb testing.TB) map[string]string {
	tb.Helper()
	data, err := os.ReadFile("MAPPING.md")
	if err != nil {
		tb.Fatalf("reading the mapping document: %v", err)
	}
	out := map[string]string{}
	for line := range strings.SplitSeq(string(data), "\n") {
		if !strings.HasPrefix(line, "|") {
			continue
		}
		cells := strings.Split(strings.Trim(line, "|"), "|")
		if len(cells) < 5 {
			continue
		}
		capability := strings.TrimSpace(cells[0])
		if capability == "Capability" || strings.HasPrefix(capability, "-") {
			continue
		}
		out[capability] = strings.TrimSpace(cells[2])
	}
	if len(out) == 0 {
		tb.Fatal("the mapping document has no table of portable operations, so this test decides nothing")
	}
	return out
}

// libraryCommands are the ones the client library issues to manage a
// connection, which are not part of any mapping.
//
// rueidis opens a connection when it first needs one, which for the transaction
// is inside the call being measured, and hands it a handshake; when it gives a
// dedicated connection back it clears any subscription on it and checks that it
// still answers. None of that is a portable operation becoming a command, and a
// test that counted it would be measuring the library's connection pool.
// Everything not on this list stays, so a command this driver sent and did not
// mean to fails a row rather than passing as a line nobody looks at.
var libraryCommands = []string{
	"HELLO", "AUTH", "CLIENT", "SELECT",
	"UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE", "DISCARD", "RESET", "PING",
}

// commandNames reduces a record to the commands this driver issued.
func commandNames(recorded [][]string) []string {
	var out []string
	for _, cmd := range recorded {
		if slices.Contains(libraryCommands, cmd[0]) {
			continue
		}
		out = append(out, cmd[0])
	}
	return out
}

// TestTheMappingDocumentDescribesTheDeploymentItNames decides the sentence the
// document's front matter is written on.
//
// A mapping document describes a store, and this backend has more than one: the
// persistence settings decide whether the store outlives its process, so a
// server with neither an append-only file nor a snapshot does not advertise the
// capability at all and the document's row for it describes a deployment that
// is not running. The document says so in as many words, and this is what holds
// it to that: the default deployment agrees with the document exactly, and the
// one the document names as the exception disagrees in exactly the one row it
// names and in no other.
func TestTheMappingDocumentDescribesTheDeploymentItNames(t *testing.T) {
	data, err := os.ReadFile("MAPPING.md")
	if err != nil {
		t.Fatalf("reading the mapping document: %v", err)
	}
	document, err := kvtest.ParseMapping(data)
	if err != nil {
		t.Fatalf("parsing the mapping document: %v", err)
	}

	t.Run("TheDeploymentTheDocumentIsWrittenFor", func(t *testing.T) {
		h := newHarness(t, configAnswers, defaultSettings())
		store := h.open(t)
		if problems := document.Disagreements("MAPPING.md", store.Descriptor()); len(problems) != 0 {
			t.Errorf("the document and the store disagree: %v", problems)
		}
	})

	t.Run("AServerThatWritesTheDataNowhere", func(t *testing.T) {
		volatile := defaultSettings()
		volatile.appendOnly, volatile.save = "no", ""
		h := newHarness(t, configAnswers, volatile)
		store := h.open(t)

		desc := store.Descriptor()
		if desc.Capabilities.Has(iqkvs.CapPersistent) {
			t.Fatal("a server with neither an append-only file nor a snapshot advertises persistence")
		}
		problems := document.Disagreements("MAPPING.md", desc)
		if len(problems) != 1 || !strings.Contains(problems[0], "persistent") {
			t.Errorf("the document disagrees with this deployment in %v, want the persistent row alone", problems)
		}
	})
}
