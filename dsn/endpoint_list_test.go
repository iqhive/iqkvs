package dsn

import (
	"strings"
	"testing"
)

func TestEndpointListsPreserveAddressesAndRedaction(t *testing.T) {
	for caseIndex, raw := range []string{"etcd://a:2379,b:2379,c:2379/myapp", "etcd://user:secret@a:2379,b:2379/app?timeout=1s", "etcd://[::1]:2379,[::2]:2379/app"} {
		u, err := Parse(raw)
		if err != nil {
			t.Fatal("a valid endpoint list was refused")
		}
		if len(u.Hosts) < 2 {
			t.Fatalf("endpoint list collapsed in case %d: got %d addresses", caseIndex, len(u.Hosts))
		}
		if strings.Contains(u.String(), "secret") {
			t.Fatal("credential appeared in rendering")
		}
	}
	for _, raw := range []string{"etcd://a:2379,b:not-a-port/app", "etcd://user:secret@a:2379,b:2379/%zz"} {
		_, err := Parse(raw)
		if err == nil {
			t.Fatal("invalid endpoint port or escaping accepted")
		}
		if strings.Contains(err.Error(), "secret") {
			t.Fatal("credential appeared in refusal")
		}
	}
}
