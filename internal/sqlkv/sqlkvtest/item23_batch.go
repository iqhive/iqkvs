package sqlkvtest

import (
	"errors"
	"fmt"
	"testing"

	"github.com/iqhive/iqkvs"
)

// item23Batch is item 23 (GetMany, SetMany): a value of exactly the
// published limit through GetMany and SetMany.
//
// A batch is the statement most likely to carry more bytes than one value:
// several rows of a row-group INSERT on MySQL, a pipeline on PostgreSQL, one
// write transaction on SQLite. So the batch here holds as many values of the
// limit as the published batch bounds allow, up to four, beside small ones,
// and is read back in one GetMany. A batch that carries them in one packet
// the server refuses fails what the limits promise; one byte past the limit
// is refused for that item alone, before anything is sent.
func item23Batch(t *testing.T, s Subject) {
	st, _ := s.open(t)
	d := iqkvs.Inspect(st)
	limit := d.Limits.MaxValueBytes
	if s.Hooks.MaxValue != nil {
		limit = s.Hooks.MaxValue(st)
	}
	if limit <= 0 {
		t.Skip("item 23: the store publishes no value limit")
	}
	f := iqkvs.FeaturesOf(st)
	bw, okw := f.BatchWriter()
	br, okr := f.BatchReader()
	if !okw || !okr {
		t.Skip("item 23: the store offers no batch read and write")
	}
	big := 4
	if d.Limits.MaxBatchBytes > 0 {
		big = min(big, d.Limits.MaxBatchBytes/(limit+64))
	}
	if d.Limits.MaxBatchOps > 0 {
		big = min(big, d.Limits.MaxBatchOps-2)
	}
	big = max(big, 1)
	// The batch's values of the limit are let go once it is written, and
	// what GetMany returns is compared with the value each should be without
	// building it again; see release.
	ctx := t.Context()
	items := make([]iqkvs.SetItem, 0, big+2)
	keys := make([]string, 0, big+3)
	keys = append(keys, "item23-small-a")
	items = append(items, iqkvs.SetItem{Key: "item23-small-a", Value: []byte("a")})
	fills := make([]byte, 0, big)
	for i := range big {
		k := fmt.Sprintf("item23-big-%d", i)
		fills = append(fills, byte('A'+i))
		items = append(items, iqkvs.SetItem{Key: k, Value: limitValue(limit, fills[i])})
		keys = append(keys, k)
	}
	items = append(items, iqkvs.SetItem{Key: "item23-small-z", Value: []byte("z")})
	keys = append(keys, "item23-small-z", "item23-absent")
	if err := bw.SetMany(ctx, items); err != nil {
		t.Fatalf("item 23: SetMany of %d values of exactly the limit, %d bytes, beside two small ones: %v", big, limit, err)
	}
	release()
	res, err := br.GetMany(ctx, keys, nil)
	if err != nil {
		t.Fatalf("item 23: GetMany of %d values of exactly the limit: %v", big, err)
	}
	intact := func(i int, v []byte) bool {
		switch i {
		case 0:
			return string(v) == "a"
		case big + 1:
			return string(v) == "z"
		}
		return isLimitValue(v, limit, fills[i-1])
	}
	for i, r := range res[:len(res)-1] {
		if !r.Found || !intact(i, r.Value) {
			t.Errorf("item 23: GetMany's %s: found=%v, %d bytes, intact %v", r.Key, r.Found, len(r.Value), intact(i, r.Value))
		}
	}
	if res[len(res)-1].Found {
		t.Error("item 23: GetMany found the absent key")
	}
	release()

	// One byte past the limit is that item's error, before anything is sent;
	// the batch's other items are written.
	over := append(limitValue(limit, 'O'), 0)
	err = bw.SetMany(ctx, []iqkvs.SetItem{{Key: "item23-over", Value: over}, {Key: "item23-beside", Value: []byte("b")}})
	var be *iqkvs.BatchError
	switch {
	case !errors.As(err, &be) || len(be.Indexes) != 1 || be.Indexes[0] != 0 || !errors.Is(be.Err, iqkvs.ErrValueTooLarge):
		t.Errorf("item 23: SetMany with one value a byte past the limit: %v", err)
	case iqkvs.IsAmbiguous(be.Err):
		t.Error("item 23: a value refused before sending is reported ambiguous")
	}
	if _, found, err := st.Get(ctx, "item23-over"); err != nil || found {
		t.Errorf("item 23: the refused value: found=%v err=%v", found, err)
	}
	if v, found, err := st.Get(ctx, "item23-beside"); err != nil || !found || string(v) != "b" {
		t.Errorf("item 23: the item beside the refused one: found=%v err=%v", found, err)
	}
	release()
	CheckInvariants(t, s, st)
}
