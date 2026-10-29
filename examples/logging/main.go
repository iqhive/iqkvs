// Command logging shows where a store's log records come from.
//
// There are two kinds and they are configured separately. A driver writes
// lifecycle records — open, health check, probe outcome and close — when it is
// given a logger, and nothing else. Per-operation records come from
// middleware/slog, which is a wrapper a program puts in front of a store when
// it wants them.
//
// It runs against a memory engine, so it needs nothing started.
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/iqhive/iqlog"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
	kvslog "github.com/iqhive/iqkvs/middleware/slog"
)

func main() {
	if !run() {
		os.Exit(1)
	}
}

// run is the example, and reports whether every step succeeded. It is apart
// from main so that the store it opens is closed before the process exits.
func run() bool {
	ctx := context.Background()

	// Any slog handler works, and iqlog has one of its own: SlogHandler
	// returns a handler that writes through an iqlog logger, so a program
	// already using iqlog routes this library into the same output without an
	// adapter in between.
	//
	// snippet:begin handler
	log := iqlog.MustNew(iqlog.Config{Format: iqlog.FormatJSON, Writer: os.Stdout})
	logger := slog.New(log.SlogHandler())
	// snippet:end handler

	// A store that logs nothing, which is what every store in this library is
	// until somebody asks otherwise.
	store := memory.NewReadMostly(memory.Config{})
	defer func() { _ = iqkvs.Close(store) }()

	// Per-operation logging, which is a wrapper rather than an option: it is
	// not the core's to do, and a program that does not want it does not link
	// it. No key and no value reaches a record unless a sanitizer is supplied,
	// and the sanitizer is the program's.
	//
	// snippet:begin operations
	logged := kvslog.Wrap(store, logger,
		kvslog.WithLevels(slog.LevelInfo, slog.LevelWarn),
		kvslog.WithKeySanitizer(func(key string) string {
			// A bucket rather than the key. A label or an attribute carrying
			// the key itself is one time series or one field per key, which is
			// how a telemetry backend is brought down.
			if len(key) > 0 && key[0] == 's' {
				return "session"
			}
			return "other"
		}),
	)
	// snippet:end operations

	if err := logged.Set(ctx, "session:1", []byte("a value nothing will print")); err != nil {
		logger.Error("setting", "error", err.Error())
		return false
	}
	if _, _, err := logged.Get(ctx, "session:1"); err != nil {
		logger.Error("reading", "error", err.Error())
		return false
	}
	if _, _, err := logged.Get(ctx, "absent"); err != nil {
		logger.Error("reading an absent key", "error", err.Error())
		return false
	}
	return true
}
