package sqlkvtest

import (
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// item12CloseTxn is item 12 (Txn): Close called from inside a transaction's
// function returns at once, without waiting for the transaction that holds
// a connection; the handle refuses everything after it; the transaction
// commits nothing and returns ErrClosed, definitely; and a transaction
// begun after it is refused.
func item12CloseTxn(t *testing.T, s Subject) {
	st, _ := s.open(t)
	tr, ok := iqkvs.FeaturesOf(st).Transactor()
	if !ok {
		t.Skip("item 12: the store offers no transactions")
	}
	closer, ok := st.(interface{ Close() error })
	if !ok {
		t.Skip("item 12: the store cannot be closed")
	}
	ctx := t.Context()
	if err := st.Set(ctx, "item12-k", []byte("before")); err != nil {
		t.Fatal(err)
	}
	var raw Raw
	if s.Raw != nil {
		raw = s.Raw(t, st)
		defer func() { _ = raw.Close() }()
	}
	err := tr.Txn(ctx, func(tx iqkvs.Tx) error {
		if err := tx.Set("item12-k", []byte("inside"), iqkvs.WriteOptions{}); err != nil {
			return err
		}
		start := time.Now()
		if err := closer.Close(); err != nil {
			t.Errorf("item 12: Close inside a transaction: %v", err)
		}
		if took := time.Since(start); took > time.Second {
			t.Errorf("item 12: Close inside a transaction took %v; it must not wait for the transaction", took)
		}
		if _, _, err := tx.Get("item12-other"); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("item 12: a read after Close inside the transaction: %v", err)
		}
		if err := tx.Set("item12-other", []byte("v"), iqkvs.WriteOptions{}); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("item 12: a write after Close inside the transaction: %v", err)
		}
		return nil
	})
	if !errors.Is(err, iqkvs.ErrClosed) || iqkvs.IsAmbiguous(err) {
		t.Errorf("item 12: a transaction whose store closed under it returned %v", err)
	}
	if err := tr.Txn(ctx, func(iqkvs.Tx) error { return nil }); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("item 12: a transaction begun after Close: %v", err)
	}
	if raw == nil {
		t.Log("item 12: the subject has no raw reach, so what the closed store kept is not checked")
		return
	}
	rows, err := raw.Rows(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if string(r.Key) == "item12-k" && string(r.Value) != "before" {
			t.Errorf("item 12: the transaction the store closed under committed %q", r.Value)
		}
		if string(r.Key) == "item12-other" {
			t.Error("item 12: a write refused after Close was committed")
		}
	}
}
