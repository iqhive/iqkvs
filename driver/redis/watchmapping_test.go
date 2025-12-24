package redis

import (
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// watchTableRow is one row of the mapping document's table for the watching
// store.
type watchTableRow struct {
	subscription string
	capability   string
	native       string
	support      string
}

// watchTable reads the table of subscriptions out of the mapping document.
//
// It is found by its own heading rather than by position, and its heading is
// deliberately not the one kvtest.ParseMapping looks for: the gate in the
// toolkit reads the first table of portable operations and holds it to the
// store Open returns, which has no watch at all. A second table with the same
// columns would either be read as that store's or would change which table the
// toolkit found, depending on where in the document it was written.
func watchTable(tb testing.TB) []watchTableRow {
	tb.Helper()
	data, err := os.ReadFile("MAPPING.md")
	if err != nil {
		tb.Fatalf("reading the mapping document: %v", err)
	}
	var rows []watchTableRow
	inside := false
	for line := range strings.SplitSeq(string(data), "\n") {
		if !strings.HasPrefix(line, "|") {
			inside = false
			continue
		}
		cells := strings.Split(strings.Trim(line, "|"), "|")
		if len(cells) != 5 {
			continue
		}
		for i := range cells {
			cells[i] = strings.TrimSpace(cells[i])
		}
		if cells[0] == "Subscription" && cells[1] == "Capability" {
			inside = true
			continue
		}
		if !inside || strings.HasPrefix(cells[0], "-") {
			continue
		}
		rows = append(rows, watchTableRow{
			subscription: cells[0], capability: cells[1], native: cells[2], support: cells[3],
		})
	}
	if len(rows) == 0 {
		tb.Fatal("the mapping document has no table for the watching store, so this test decides nothing")
	}
	return rows
}

// TestTheWatchingStoreIsWhatTheDocumentSays holds the document's table to the
// descriptor and to the commands that arrive.
//
// The toolkit's gate cannot do it. kvtest.CheckMapping holds the document to
// one running store, and the store this driver's document is mostly about has
// no watch, so the table for the store that does would either be read as the
// wrong store's claims or be read by nothing at all. This is the gate for it,
// and it runs in both directions: every row's capability must be one this store
// advertises at the level the row states, every capability it advertises must
// have a row, and every command a row names must be one a subscription really
// sent.
func TestTheWatchingStoreIsWhatTheDocumentSays(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store := h.openWatching(t)
	desc := store.Descriptor()
	rows := watchTable(t)

	claimed := map[string]bool{}
	for _, row := range rows {
		capability, ok := watchCapabilityByName(row.capability)
		if !ok {
			t.Errorf("the %q row names %q, which is not a capability this library has", row.subscription, row.capability)
			continue
		}
		claimed[row.capability] = true
		if !desc.Capabilities.Has(capability) {
			t.Errorf("the %q row claims %s and the store does not advertise it", row.subscription, row.capability)
			continue
		}
		if level := desc.SupportFor(capability); !strings.EqualFold(level.String(), row.support) {
			t.Errorf("the %q row says %s is %s and the store reports it as %v",
				row.subscription, row.capability, row.support, level)
		}
	}
	for _, capability := range []struct {
		name string
		bit  iqkvs.Capability
	}{{"watch", iqkvs.CapWatch}, {"watch_values", iqkvs.CapWatchValues}, {"watch_prev", iqkvs.CapWatchPrev}} {
		if desc.Capabilities.Has(capability.bit) && !claimed[capability.name] {
			t.Errorf("the store advertises %s and the table has no row for it", capability.name)
		}
	}

	// The Native column is prose, and prose is what nothing checks unless
	// something drives it. Each subscription shape is run and what arrived is
	// compared with what the rows name, both ways round.
	arrived := watchCommandsSent(t, h, store)
	for _, row := range rows {
		for _, token := range watchCommands() {
			names := namesCommandInCapitals(row.native, token)
			sent := slices.Contains(arrived, token)
			if names && !sent {
				t.Errorf("the %q row names %s and no subscription sent it: %v", row.subscription, token, arrived)
			}
		}
	}
	for _, token := range []string{"PSUBSCRIBE", "SUBSCRIBE", "GET"} {
		if !slices.Contains(arrived, token) {
			t.Errorf("the subscriptions this gate drove never sent %s, so the rows naming it are not being decided: %v",
				token, arrived)
		}
		named := false
		for _, row := range rows {
			if namesCommandInCapitals(row.native, token) {
				named = true
			}
		}
		if !named {
			t.Errorf("a subscription sent %s and no row of the table names it", token)
		}
	}
}

// watchCommands is the vocabulary this gate reads a row with.
//
// It is the commands a subscription can produce, so that a row naming one of
// them is making a claim a run can refute. PUNSUBSCRIBE and UNSUBSCRIBE are
// here because a row that claimed this driver tidied up after itself would be
// claiming something it does not do: the connection is released instead, and
// the client library cleans the subscriptions off it.
func watchCommands() []string {
	return []string{"PSUBSCRIBE", "SUBSCRIBE", "PUNSUBSCRIBE", "UNSUBSCRIBE", "GET", "MGET", "PING"}
}

// watchCapabilityByName maps the document's spelling to the capability bit.
func watchCapabilityByName(name string) (iqkvs.Capability, bool) {
	switch name {
	case "watch":
		return iqkvs.CapWatch, true
	case "watch_values":
		return iqkvs.CapWatchValues, true
	case "watch_prev":
		return iqkvs.CapWatchPrev, true
	default:
		return 0, false
	}
}

// watchCommandsSent drives each shape of subscription the table has a row for
// and returns the commands the server received.
func watchCommandsSent(t *testing.T, h *harness, store *WatchingStore) []string {
	t.Helper()
	ctx := t.Context()
	if err := store.Set(ctx, "watched", []byte("v")); err != nil {
		t.Fatalf("seeding: %v", err)
	}
	recorder := h.record(t)

	prefixed := watchInBackground(t, store, iqkvs.WatchOptions{Prefix: "watch", WithValues: true})
	if event := prefixed.await(t, h, "watched", watchEventSet); string(event.Value) != "v" {
		t.Errorf("the prefix subscription delivered %+v", event)
	}

	named := watchInBackground(t, store, iqkvs.WatchOptions{Keys: []string{"watched"}})
	named.await(t, h, "watched", watchEventSet)

	// The subscriptions are ended before the record is read, so that what is
	// read includes whatever this driver sends on the way out.
	prefixed.cancel()
	named.cancel()
	<-prefixed.done
	<-named.done
	// The client library releases a dedicated connection asynchronously, so a
	// record taken the instant a subscription ends can miss the last command on
	// it. This waits for the record to settle rather than for a duration.
	deadline := time.Now().Add(2 * time.Second)
	var arrived []string
	for {
		arrived = append(arrived, commandNames(recorder.take())...)
		if slices.Contains(arrived, "PSUBSCRIBE") && slices.Contains(arrived, "SUBSCRIBE") &&
			slices.Contains(arrived, "GET") {
			return arrived
		}
		if time.Now().After(deadline) {
			return arrived
		}
		time.Sleep(5 * time.Millisecond)
	}
}
