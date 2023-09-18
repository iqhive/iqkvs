package main

import (
	"context"
	"github.com/iqhive/iqkvs"
	_ "github.com/iqhive/iqkvs/codec"
	_ "github.com/iqhive/iqkvs/driver/file"
	_ "github.com/iqhive/iqkvs/dsn"
	_ "github.com/iqhive/iqkvs/emulate"
	_ "github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	_ "github.com/iqhive/iqkvs/namespace"
	_ "github.com/iqhive/iqkvs/null"
)

type scanner struct{}

func (scanner) Scan(context.Context, iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		yield(iqkvs.ScanEntry{Key: "example"}, nil)
	}
}

func (scanner) Keys(context.Context, iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	return func(yield func(string, error) bool) { yield("example", nil) }
}

var _ iqkvs.Scanner = scanner{}

func main() {
	ctx := context.Background()
	for _, store := range []iqkvs.Store{memory.NewReadMostly(memory.Config{}), memory.NewBalanced(memory.Config{})} {
		if err := store.Set(ctx, "consumer", []byte("value")); err != nil {
			panic(err)
		}
		value, found, err := store.Get(ctx, "consumer")
		if err != nil || !found || string(value) != "value" {
			panic("memory consumer failed")
		}
		if err := iqkvs.Close(store); err != nil {
			panic(err)
		}
	}

	entries, err := iqkvs.Collect(scanner{}.Scan(context.Background(), iqkvs.ScanOptions{Limit: 1}), 1)
	if err != nil || len(entries) != 1 {
		panic("callback consumer failed")
	}
	keys, err := iqkvs.CollectKeys(scanner{}.Keys(context.Background(), iqkvs.ScanOptions{Limit: 1}), 1)
	if err != nil || len(keys) != 1 {
		panic("key callback consumer failed")
	}
}
