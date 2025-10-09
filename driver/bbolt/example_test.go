package bbolt_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bbolt"
)

// ExampleOpen keeps values in one bbolt file, in key order, with transactions.
func ExampleOpen() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "iqkvs-bbolt-example")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = os.RemoveAll(dir) }()

	// CreateBucket, because construction provisions nothing it was not asked
	// to: a new file has no bucket until somebody says to make one.
	store, err := bbolt.Open(ctx, bbolt.Config{Path: filepath.Join(dir, "data.db"), CreateBucket: true})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = store.Close() }()

	for _, k := range []string{"b", "a", "c"} {
		if err := store.Set(ctx, k, []byte(k)); err != nil {
			fmt.Println(err)
			return
		}
	}

	// A scan is in key order, which is what the descriptor's Bytewise means.
	var keys []string
	for key, err := range store.Keys(ctx, iqkvs.ScanOptions{Limit: 10}) {
		if err != nil {
			fmt.Println(err)
			return
		}
		keys = append(keys, key)
	}
	fmt.Println(keys)

	// Several keys at once, all or nothing, because the whole thing is one
	// bbolt transaction.
	err = store.Txn(ctx, func(tx iqkvs.Tx) error {
		if err := tx.Set("x", []byte("1"), iqkvs.WriteOptions{}); err != nil {
			return err
		}
		return tx.Delete("a")
	})
	fmt.Println(err)
	fmt.Println(iqkvs.Inspect(store).Ordering, iqkvs.Inspect(store).TxnIsolation)

	// Output:
	// [a b c]
	// <nil>
	// bytewise serializable
}
