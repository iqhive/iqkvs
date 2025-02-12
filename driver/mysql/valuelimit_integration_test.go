package mysql_test

import (
	"bytes"
	"errors"
	"fmt"
	"runtime/debug"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/mysql"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// TestTheValueLimitIsTheServersPacket is the shared suite's item 23, a value
// of exactly the published limit, at a configured MaxValueBytes past the
// server's max_allowed_packet: twice it, on every server. A store that
// probes the server publishes and enforces the packet, takes a value of
// exactly it and reads it back whole, and refuses one byte more before
// sending, definitely; one that does not probe keeps the configured limit.
// Before the limit was read, a store on MariaDB's 16 MiB packet published
// 32 MiB and sent such a value, which the server refused (1105) after the
// statement was sent, so that Set reported a write it never applied as
// ambiguous.
func TestTheValueLimitIsTheServersPacket(t *testing.T) {
	each(t, func(t *testing.T, sv server, addr string) {
		var packet int64
		if err := rawPool(t, addr, nil).QueryRowContext(testutil.CleanupContext(t), "SELECT @@max_allowed_packet").Scan(&packet); err != nil {
			t.Fatal(err)
		}
		configured := min(2*packet, 1<<30)
		for _, probe := range []bool{true, false} {
			t.Run(fmt.Sprintf("probe=%v", probe), func(t *testing.T) {
				cfg := config(addr, sv.flavour, provision(t, addr, sv.flavour))
				cfg.MaxValueBytes, cfg.ProbeServer = configured, &probe
				s, err := mysql.Open(testutil.CleanupContext(t), cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = s.Close() })
				limit := int64(iqkvs.Inspect(s).Limits.MaxValueBytes)
				if !probe {
					if limit != configured {
						t.Errorf("a store that does not probe publishes a value limit of %d; configured %d", limit, configured)
					}
					return
				}
				if limit != packet {
					t.Fatalf("with MaxValueBytes %d and a max_allowed_packet of %d the store publishes %d", configured, packet, limit)
				}
				// The value is let go once it is written, and what comes back
				// is compared with it without building it again: at MySQL's
				// 64 MiB packet, every value and driver copy held at once
				// raised the peak of the race build's memory, as item 23's
				// release says.
				if err := s.Set(testutil.CleanupContext(t), "limit", sixteen(limit)); err != nil {
					t.Fatalf("Set of a value of exactly the published limit, %d bytes: %v", limit, err)
				}
				debug.FreeOSMemory()
				got, found, err := s.Get(testutil.CleanupContext(t), "limit")
				if err != nil || !found || !isSixteen(got, limit) {
					t.Fatalf("Get of the value of the limit: %d bytes, found=%v, %v", len(got), found, err)
				}
				debug.FreeOSMemory()
				err = s.Set(testutil.CleanupContext(t), "over", sixteen(limit+1))
				switch {
				case !errors.Is(err, iqkvs.ErrValueTooLarge):
					t.Errorf("Set of a value a byte past the published limit: %v, not ErrValueTooLarge", err)
				case iqkvs.IsAmbiguous(err):
					t.Errorf("Set of a value a byte past the published limit is ambiguous: %v", err)
				}
				if _, found, err := s.Get(testutil.CleanupContext(t), "over"); err != nil || found {
					t.Errorf("the value refused for its size: found=%v, %v", found, err)
				}
			})
		}
	})
}

// sixteen is the value of n bytes the test writes: "0123456789abcdef" over
// and over.
func sixteen(n int64) []byte {
	return bytes.Repeat([]byte("0123456789abcdef"), int(n)/16+1)[:n]
}

// isSixteen reports whether v is sixteen(n). It compares a window at a time,
// whose length is a multiple of sixteen, so that no second value of the
// limit is built to compare v with.
func isSixteen(v []byte, n int64) bool {
	if int64(len(v)) != n {
		return false
	}
	window := sixteen(min(n, 64<<10))
	for len(v) > 0 {
		k := min(len(v), len(window))
		if !bytes.Equal(v[:k], window[:k]) {
			return false
		}
		v = v[k:]
	}
	return true
}
