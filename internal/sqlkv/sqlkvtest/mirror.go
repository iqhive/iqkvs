package sqlkvtest

import (
	"reflect"
	"slices"
	"testing"

	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
)

// CheckVariant holds one of the fake's variants (fakedb.Variants) to the
// spec its engine module really builds: the same statements, the same
// strategies, the same write and clock strategies and array binding. It is
// what keeps the retry audit (item 17) and the fake-driver faults (item 11)
// running what ships rather than what the fake was once told; each engine
// module's tests call it for its own variants.
func CheckVariant(t *testing.T, name string, real sqlkv.Spec) {
	t.Helper()
	var v fakedb.Variant
	found := false
	for _, c := range fakedb.Variants(real.Engine) {
		if c.Name == name {
			v, found = c, true
		}
	}
	if !found {
		t.Fatalf("the fake has no %v variant named %s", real.Engine, name)
	}
	ids := func(sp sqlkv.Spec) []sqlkv.StmtID {
		out := make([]sqlkv.StmtID, 0, len(sp.SQL))
		for _, st := range sp.SQL {
			out = append(out, st.ID)
		}
		slices.Sort(out)
		return slices.Compact(out)
	}
	if got, want := ids(v.Spec), ids(real); !slices.Equal(got, want) {
		t.Errorf("the fake's %s variant supplies statements %v; the engine supplies %v", name, got, want)
	}
	for _, c := range []struct {
		what      string
		got, want any
	}{
		{"write strategy", v.Spec.Write, real.Write},
		{"clock strategy", v.Spec.Clock, real.Clock},
		{"array binding", v.Spec.Arrays, real.Arrays},
		{"row buckets", v.Spec.RowBuckets, real.RowBuckets},
		{"expiry strategies", v.Spec.TTL, real.TTL},
		{"version strategies", v.Spec.Versions, real.Versions},
		{"scan strategies", v.Spec.Scan, real.Scan},
		{"batch strategies", v.Spec.Batch, real.Batch},
		{"transaction strategies", v.Spec.Txn, real.Txn},
		{"durability strategies", v.Spec.Durability, real.Durability},
	} {
		if !reflect.DeepEqual(c.got, c.want) {
			t.Errorf("the fake's %s variant has %s %+v; the engine has %+v", name, c.what, c.got, c.want)
		}
	}
}
