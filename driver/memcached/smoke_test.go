package memcached

import (
	"bytes"
	"testing"
)

// The protocol foundation sends real framed commands to a loopback server.
// The portable Store adapter and its full conformance checks arrive later.
func TestEachProtocolRoundTrips(t *testing.T) {
	for _, protocol := range []Protocol{ProtocolText, ProtocolBinary, ProtocolMeta} {
		t.Run(string(protocol), func(t *testing.T) {
			server := newFakeServer(t)
			cfg := Config{Addrs: []string{server.Addr()}, Protocol: protocol}.normalise()
			d, err := newDialer(cfg)
			if err != nil {
				t.Fatal(err)
			}
			var client transport
			switch protocol {
			case ProtocolText:
				client = newTextClient(cfg, d, newKetamaRing(cfg.Addrs))
			case ProtocolBinary:
				client = newBinaryClient(cfg, d)
			case ProtocolMeta:
				client = newMetaClient(cfg, d)
			}
			t.Cleanup(func() {
				if err := client.close(); err != nil {
					t.Error(err)
				}
			})
			ctx := t.Context()
			if _, found, err := client.get(ctx, "absent", true); err != nil || found {
				t.Fatalf("initial miss: found=%v error=%v", found, err)
			}
			out, err := client.write(ctx, writeRequest{mode: modeSet, key: "item", value: []byte("before")})
			if err != nil || out.result != writeStored {
				t.Fatalf("write: status=%v error=%v", out.result, err)
			}
			got, found, err := client.get(ctx, "item", true)
			if err != nil || !found || !bytes.Equal(got.value, []byte("before")) || got.cas == 0 {
				t.Fatal("read did not return the stored payload and CAS token")
			}
			out, err = client.write(ctx, writeRequest{mode: modeSet, key: "item", value: []byte("after"), cas: got.cas + 1, useCAS: true})
			if err != nil || out.result != writeConflict {
				t.Fatalf("stale CAS: status=%v error=%v", out.result, err)
			}
			out, err = client.write(ctx, writeRequest{mode: modeSet, key: "item", value: []byte("after"), cas: got.cas, useCAS: true})
			if err != nil || out.result != writeStored {
				t.Fatalf("matching CAS: status=%v error=%v", out.result, err)
			}
			seen := 0
			err = client.getMany(ctx, []string{"item", "absent"}, func(it item) {
				seen++
				if !bytes.Equal(it.value, []byte("after")) {
					t.Error("multiget returned another payload")
				}
			})
			if err != nil || seen != 1 {
				t.Fatalf("multiget: count=%d error=%v", seen, err)
			}
			out, err = client.write(ctx, writeRequest{mode: modeSet, key: "number", value: []byte("10")})
			if err != nil || out.result != writeStored {
				t.Fatal("counter setup was not stored")
			}
			number, found, err := client.counter(ctx, counterRequest{key: "number", delta: 3})
			if err != nil || !found || number != 13 {
				t.Fatalf("counter: answer=%d found=%v error=%v", number, found, err)
			}
			result, err := client.remove(ctx, "item", 0, false)
			if err != nil || result != writeStored {
				t.Fatalf("delete: status=%v error=%v", result, err)
			}
			if _, found, err := client.get(ctx, "item", false); err != nil || found {
				t.Fatalf("deleted item: found=%v error=%v", found, err)
			}
			if client.operationDials() != 1 || client.openConnections() != 1 {
				t.Fatal("sequential commands did not reuse a single pooled connection")
			}
			if err := client.close(); err != nil {
				t.Fatal(err)
			}
			if client.openConnections() != 0 {
				t.Fatal("close left a pooled connection open")
			}
		})
	}
}
