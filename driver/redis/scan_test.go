package redis

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/iqhive/iqkvs"
)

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
