package main

import (
	"context"
	"github.com/iqhive/iqkvs"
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
	entries, err := iqkvs.Collect(scanner{}.Scan(context.Background(), iqkvs.ScanOptions{Limit: 1}), 1)
	if err != nil || len(entries) != 1 {
		panic("callback consumer failed")
	}
	keys, err := iqkvs.CollectKeys(scanner{}.Keys(context.Background(), iqkvs.ScanOptions{Limit: 1}), 1)
	if err != nil || len(keys) != 1 {
		panic("key callback consumer failed")
	}
}
