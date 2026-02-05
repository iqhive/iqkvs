package redis

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/iqhive/iqkvs"
)

// casPortableTable reads the table of portable operations under a
// compare-and-swap store out of the mapping document.
//
// It is keyed by the operation cell and the representation cell together,
// because one operation becomes different commands under the two
// representations and a table keyed by the operation alone could only describe
// one of them.
//
// The table is found by its heading and ends at the first line that is not one
// of its rows, rather than being every row of three cells in the file. A
// document is prose with tables in it and an author may write another table of
// three columns for something else entirely; reading those as operations makes
// the next person's paragraph fail this test with a message about a row that
// decides nothing, which is a gate that punishes writing rather than one that
// checks the mapping.
func casPortableTable(tb testing.TB) map[string]string {
	tb.Helper()
	data, err := os.ReadFile("MAPPING.md")
	if err != nil {
		tb.Fatalf("reading the mapping document: %v", err)
	}
	out := map[string]string{}
	inside := false
	for line := range strings.SplitSeq(string(data), "\n") {
		if !strings.HasPrefix(line, "|") {
			inside = false
			continue
		}
		cells := strings.Split(strings.Trim(line, "|"), "|")
		if len(cells) != 3 {
			continue
		}
		for i := range cells {
			cells[i] = strings.TrimSpace(cells[i])
		}
		if cells[0] == "Operation" && cells[1] == "Representation" {
			inside = true
			continue
		}
		if !inside || strings.HasPrefix(cells[0], "-") {
			continue
		}
		out[cells[0]+"/"+cells[1]] = cells[2]
	}
	if len(out) == 0 {
		tb.Fatal("the mapping document has no table of portable operations under a compare-and-swap store, so this test decides nothing")
	}
	return out
}

// TestThePortableRowsOfACASStoreAreWhatArrives is the gate the compare-and-swap
// half of the mapping was missing.
//
// The table of portable operations is true of the store Open returns, and the
// gate in kvtest.CheckMapping and the check in mapping_test.go both run against
// that store. A versioned compare-and-swap store sends different commands for
// several of those rows, and until this existed nothing held the document to
// them: seven rows could be wrong about a store a caller opens with one line,
// and every check in the package would pass.
//
// Each row is driven both ways round. What arrived must be exactly what the row
// expects, and the document's cell must name each of them, so a change to the
// code that is not made in the document fails here and so does the reverse.
func TestThePortableRowsOfACASStoreAreWhatArrives(t *testing.T) {
	table := casPortableTable(t)
	covered := map[string]bool{}

	for _, representation := range []struct {
		name    string
		subject casSubject
	}{
		{"envelope", casSubject{mode: CASEnvelope, versioning: true}},
		{"sidecar", casSubject{mode: CASSidecar, versioning: true}},
	} {
		h := newHarness(t, configAnswers, defaultSettings())
		recorder := h.double(t).record(t)
		store := representation.subject.openCAS(t, h)
		ctx := t.Context()

		keys := []string{"a", "b"}
		seed := func(tb testing.TB) {
			tb.Helper()
			for _, key := range keys {
				if err := store.Set(ctx, key, []byte(key)); err != nil {
					tb.Fatal(err)
				}
			}
			for _, key := range []string{"{s}a", "{s}b"} {
				if err := store.Set(ctx, key, []byte(key)); err != nil {
					tb.Fatal(err)
				}
			}
		}

		for _, row := range casPortableRows(t, store, ctx, keys, representation.name) {
			t.Run(representation.name+"/"+row.name, func(t *testing.T) {
				if row.sidecarOnly && representation.name != "sidecar" {
					// The envelope keeps no key of its own, so these operations
					// are the ones the store underneath sends and the table of
					// portable operations already describes them.
					return
				}
				// A first call warms the server's script cache, so that what
				// is recorded is the steady state rather than a program being
				// loaded. The recovery is the other table's row and is decided
				// beside it.
				seed(t)
				row.call()
				seed(t)
				recorder.takeOutermost()
				row.call()
				arrived := commandNames(recorder.takeOutermost())

				if !slices.Equal(arrived, row.want) {
					t.Errorf("the server received %v, and the document says %v", arrived, row.want)
				}
				for _, forbidden := range row.never {
					if slices.Contains(arrived, forbidden) {
						t.Errorf("the server received %s, which this row exists to refuse: %v", forbidden, arrived)
					}
				}

				key := row.documented + "/" + representation.name
				cell, ok := table[key]
				if !ok {
					t.Fatalf("the document has no %q row", key)
				}
				covered[key] = true
				for _, token := range append(slices.Clone(row.want), row.alsoNamed...) {
					if !namesCommand(cell, token) {
						t.Errorf("the document's %q row does not name %s: %q", key, token, cell)
					}
				}

				// The other way round. A cell that names a command this driver
				// never sends reads exactly like a mapping and is not one, and
				// until this was here the whole of that direction was missing
				// from this table: a cell could gain a MULTI, a WATCH or a
				// GETSET and every check in the package would still pass.
				//
				// The call is repeated with the server's script cache emptied
				// first, because a cell that names the recovery is naming a
				// command the steady state does not send and would otherwise be
				// read as over-claiming.
				seed(t)
				flushScripts(t, store, ctx)
				recorder.take()
				row.call()
				// The recovery is read from the whole record rather than from
				// the connection the call went out on, because the client
				// library answers a lost script on whichever connection it has
				// and the reload arrives on a fresh one often enough that a
				// per-connection window would miss it. Only the words that tell
				// one strategy from another are read from it, and a program
				// running inside the server issues none of them.
				recovery := tokensIn(recorder.take())
				for _, token := range portableCommands() {
					if !namesCommandInCapitals(cell, token) {
						continue
					}
					if slices.Contains(arrived, token) || slices.Contains(recovery, token) || slices.Contains(row.alsoNamed, token) {
						continue
					}
					t.Errorf("the document's %q row names %s and no call sent it, in the steady state or after a script flush: %q sent %v and then %v",
						key, token, cell, arrived, recovery)
				}
			})
		}

		if representation.name == "sidecar" {
			t.Run("TheVersionKeyTravelsWithTheValue", func(t *testing.T) {
				// The rows above decide which commands are sent and this
				// decides what they carry, which is the half of the sidecar
				// that the command names cannot show: a PEXPIRE for the value
				// and a PEXPIRE for something else would look the same here.
				seed(t)
				companion := companionKey("a")
				for _, call := range []struct {
					name string
					run  func()
				}{
					{"Touch", func() { _, _ = store.(iqkvs.Toucher).Touch(ctx, "a", time.Minute) }},
					{"Persist", func() { _, _ = store.(iqkvs.Persister).Persist(ctx, "a") }},
					{"GetAndTouch", func() { _, _, _ = store.(iqkvs.GetToucher).GetAndTouch(ctx, "a", time.Minute) }},
					{"Delete", func() { _ = store.Delete(ctx, "a") }},
				} {
					seed(t)
					recorder.takeOutermost()
					call.run()
					if !carriesKey(recorder.takeOutermost(), companion) {
						t.Errorf("%s sent nothing carrying the version key, so the pair can drift apart", call.name)
					}
				}
			})
		}
	}

	for key := range table {
		if !covered[key] {
			t.Errorf("the document's %q row is driven by nothing, so it decides nothing", key)
		}
	}
}

// casPortableRow is one operation of a compare-and-swap store, the commands it
// must send and the row of the document that must name them.
type casPortableRow struct {
	// name is what the subtest is called.
	name string
	// documented is the document's spelling of the operation, which is one cell
	// for several operations that become the same commands.
	documented string
	// sidecarOnly marks an operation the envelope leaves exactly as the store
	// underneath sends it, which the other table already describes.
	sidecarOnly bool
	call        func()
	// want is the commands this driver must send, in order, without the ones a
	// program issues once the server is running it.
	want []string
	// alsoNamed are words the cell must carry beside the commands, where the
	// modifier is what makes the mapping right.
	alsoNamed []string
	// never are commands this operation must not send.
	never []string
}

// carriesKey reports whether any recorded command carries this key.
func carriesKey(recorded [][]string, key string) bool {
	for _, cmd := range recorded {
		if slices.Contains(cmd[1:], key) {
			return true
		}
	}
	return false
}

// casPortableRows are the operations whose commands a versioned store changes.
//
// An operation that is not here sends what the store underneath sends, which
// the other table describes and mapping_test.go decides. Putting one here that
// does not change would be a row that passes because two tables agree rather
// than because either is right.
func casPortableRows(tb testing.TB, store CASStore, ctx context.Context, keys []string, representation string) []casPortableRow {
	tb.Helper()
	const set = "Set, SetTTL, Create, Replace and Swap"
	const many = "SetMany and AtomicSetMany"
	const versioned = "GetVersioned and Revision"
	const removals = "Delete, DeleteMany and AtomicDeleteMany"

	writer, _ := store.(iqkvs.BatchWriter)
	batcher, _ := store.(iqkvs.AtomicBatcher)
	reader, _ := store.(iqkvs.VersionedReader)
	numbers, _ := store.(iqkvs.NumericVersion)
	swapper, _ := store.(iqkvs.CompareAndSwapper)

	// The versioned read is the one row whose commands differ between the two
	// representations rather than being absent from one of them: the envelope
	// carries the version in the value, so one GET answers both halves, and the
	// sidecar keeps it in a key of its own, which one MGET reads beside the
	// value so that no write can land between them.
	read := []string{"MGET"}
	forbidden := []string{"GET"}
	if representation == "envelope" {
		read, forbidden = []string{"GET"}, []string{"MGET"}
	}

	return []casPortableRow{
		{
			name: "Set", documented: set,
			call: func() { _ = store.Set(ctx, "a", []byte("v")) },
			want: []string{"EVALSHA"}, never: []string{"SET"},
		},
		{
			name: "SetTTL", documented: set,
			call: func() { _ = store.(iqkvs.TTLWriter).SetTTL(ctx, "a", []byte("v"), time.Minute) },
			want: []string{"EVALSHA"}, never: []string{"SET"},
		},
		{
			name: "Create", documented: set,
			call: func() { _, _ = store.(iqkvs.ConditionalWriter).Create(ctx, "fresh", []byte("v"), iqkvs.WriteOptions{}) },
			want: []string{"EVALSHA"},
		},
		{
			name: "Replace", documented: set,
			call: func() { _, _ = store.(iqkvs.ConditionalWriter).Replace(ctx, "a", []byte("v"), iqkvs.WriteOptions{}) },
			want: []string{"EVALSHA"},
		},
		{
			name: "Swap", documented: set,
			call: func() { _, _, _ = store.(iqkvs.Swapper).Swap(ctx, "a", []byte("v"), iqkvs.WriteOptions{}) },
			want: []string{"EVALSHA"}, never: []string{"GETSET"},
		},
		{
			name: "SetMany", documented: many,
			call: func() {
				_ = writer.SetMany(ctx, []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")}})
			},
			want: []string{"EVALSHA"}, never: []string{"MSET"},
		},
		{
			name: "AtomicSetMany", documented: many,
			call: func() {
				_ = batcher.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "{s}a", Value: []byte("1")}, {Key: "{s}b", Value: []byte("2")}})
			},
			want: []string{"EVALSHA"}, never: []string{"MSET", "MULTI"},
		},
		{
			name: "CompareAndDelete", documented: "CompareAndDelete",
			call: func() { _, _ = swapper.CompareAndDelete(ctx, "a", iqkvs.Version{}) },
			want: []string{"EVALSHA"}, never: []string{"UNLINK", "DEL"},
		},
		{
			name: "Touch", documented: "Touch", sidecarOnly: true,
			call: func() { _, _ = store.(iqkvs.Toucher).Touch(ctx, "a", time.Minute) },
			want: []string{"PEXPIRE", "PEXPIRE"},
			// The count is in the cell because naming the command is not enough
			// here: one PEXPIRE and two are the difference between a version key
			// that expires with its value and one that outlives it, and a cell
			// that named the command once would describe both.
			alsoNamed: []string{"two"},
		},
		{
			name: "Persist", documented: "Persist", sidecarOnly: true,
			call: func() { _, _ = store.(iqkvs.Persister).Persist(ctx, "a") },
			want: []string{"PERSIST", "EXISTS", "PERSIST"},
		},
		{
			name: "GetAndTouch", documented: "GetAndTouch", sidecarOnly: true,
			call: func() { _, _, _ = store.(iqkvs.GetToucher).GetAndTouch(ctx, "a", time.Minute) },
			want: []string{"GETEX", "PEXPIRE"}, never: []string{"GET"},
		},
		{
			name: "Delete", documented: removals, sidecarOnly: true,
			call: func() { _ = store.Delete(ctx, "a") },
			want: []string{"UNLINK"}, never: []string{"DEL"},
		},
		{
			name: "DeleteMany", documented: removals, sidecarOnly: true,
			call: func() { _ = writer.DeleteMany(ctx, keys) },
			want: []string{"UNLINK"}, never: []string{"DEL"},
		},
		{
			name: "AtomicDeleteMany", documented: removals, sidecarOnly: true,
			call: func() { _ = batcher.AtomicDeleteMany(ctx, []string{"{s}a", "{s}b"}) },
			want: []string{"UNLINK"}, never: []string{"DEL"},
		},
		{
			name: "GetVersioned", documented: versioned,
			call: func() { _, _, _ = reader.GetVersioned(ctx, "a") },
			want: read, never: append([]string{"EVALSHA"}, forbidden...),
		},
		{
			name: "Revision", documented: versioned,
			call: func() { _, _, _ = numbers.Revision(ctx, "a") },
			want: read, never: append([]string{"EVALSHA"}, forbidden...),
		},
	}
}

// portableCommands is the vocabulary the over-claiming half of the gate reads a
// cell with.
//
// It is the commands this driver has any way of sending for a portable
// operation, so that a cell naming one of them is making a claim a run can
// refute. A modifier such as PX or IFEQ is not here: what arrives is recorded
// by its command name, so a modifier would be demanded of a record that cannot
// carry it, and the cells that turn on one name it through the row's alsoNamed
// instead.
func portableCommands() []string {
	return []string{
		"EVALSHA", "EVAL", "FCALL", "SET", "MSET", "GET", "MGET", "GETSET", "GETEX", "GETDEL",
		"PEXPIRE", "PERSIST", "EXISTS", "PTTL", "UNLINK", "DEL", "INCRBY", "APPEND",
		"MULTI", "EXEC", "WATCH", "SCAN", "DBSIZE", "FLUSHDB",
	}
}

// namesCommandInCapitals reports whether a cell names a command as a command.
//
// It is [namesCommand] without the case folding, because these cells are prose
// and the prose has words in it that are also command names: "EVALSHA of the
// set program" names one command rather than two, and a fold would read the
// English "set" as a SET this driver never sent.
func namesCommandInCapitals(cell, command string) bool {
	words := strings.FieldsFunc(cell, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	return slices.Contains(words, command)
}

// flushScripts empties the server's script cache, which is what a restart, a
// failover and an operator all look like from a store that caches a program by
// its hash.
func flushScripts(tb testing.TB, store CASStore, ctx context.Context) {
	tb.Helper()
	client := store.Client()
	if err := client.Do(ctx, client.B().ScriptFlush().Build()).Error(); err != nil {
		tb.Fatalf("flushing the script cache: %v", err)
	}
}
