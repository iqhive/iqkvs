package bigtable_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	bt "cloud.google.com/go/bigtable"
	"google.golang.org/grpc/codes"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bigtable"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

func TestConformance(t *testing.T) {
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return open(t) })
}

// The incumbent's layout, counters in the value column, is a configuration a
// caller can choose, so it is held to the same suite.
func TestConformanceWithIncumbentCounters(t *testing.T) {
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
		return open(t, func(c *bigtable.Config) { c.IncumbentCounters = true })
	})
}

// TestConformanceNested runs the suite under etcd's four nestings: a
// prefixed store, an emulating store, the two composed, and the
// fault-injecting wrapper injecting nothing; and under the timeout wrapper.
func TestConformanceNested(t *testing.T) {
	for name, wrap := range map[string]func(iqkvs.Store) iqkvs.Store{
		"Prefix":           func(s iqkvs.Store) iqkvs.Store { return namespace.Prefix(s, "nested") },
		"Emulate":          func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(s) },
		"PrefixAndEmulate": func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(namespace.Prefix(s, "nested")) },
		"Faulty":           func(s iqkvs.Store) iqkvs.Store { return kvtest.NewFaulty(s, kvtest.FaultConfig{Seed: 1}) },
		"Timeout":          func(s iqkvs.Store) iqkvs.Store { return iqkvs.WithTimeout(s, time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return wrap(open(t)) })
		})
	}
}

// Construction opens what exists and creates nothing, so a table that is not
// there is an error at Open that names the example which provisions one.
func TestOpenCreatesNothing(t *testing.T) {
	e := server(t)
	_, err := bigtable.Open(t.Context(), e.config("no-such-table"))
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("opening a missing table returned %v, want ErrInvalidArgument", err)
	}
	if !strings.Contains(err.Error(), "administration client") {
		t.Errorf("the error does not say what provisions a table: %v", err)
	}
	tables, lerr := e.admin.Tables(t.Context())
	if lerr != nil {
		t.Fatal(lerr)
	}
	for _, name := range tables {
		if name == "no-such-table" {
			t.Error("Open created the table it was asked to open")
		}
	}
}

// A Set replaces every cell of the column, so older versions do not
// accumulate, and the write is one cell at the server's timestamp.
func TestSetLeavesOneCell(t *testing.T) {
	e := server(t)
	s := open(t)
	for i := range 5 {
		if err := s.Set(t.Context(), "k", fmt.Appendf(nil, "v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	row, err := s.Table().ReadRow(t.Context(), "k")
	if err != nil {
		t.Fatal(err)
	}
	if n := len(row[bigtable.DefaultFamily]); n != 1 {
		t.Errorf("five Sets left %d cells", n)
	}
	_ = e
}

// A counter lives in a column of its own and reads back as its eight
// big-endian bytes; a value is refused as a counter; a Set over a counter
// replaces it.
func TestCountersAreNative(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	if n, err := s.Increment(ctx, "c", 41, 0); err != nil || n != 41 {
		t.Fatalf("Increment gave %d, %v", n, err)
	}
	if n, err := s.Increment(ctx, "c", 1, 0); err != nil || n != 42 {
		t.Fatalf("Increment gave %d, %v", n, err)
	}
	v, found, err := s.Get(ctx, "c")
	if err != nil || !found || len(v) != 8 || binary.BigEndian.Uint64(v) != 42 {
		t.Errorf("a counter read back as %x, %v, %v", v, found, err)
	}
	row, err := s.Table().ReadRow(ctx, "c")
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range row[bigtable.DefaultFamily] {
		if item.Column != bigtable.DefaultFamily+":"+bigtable.DefaultCounterQualifier {
			t.Errorf("a counter wrote to %s", item.Column)
		}
	}

	if err := s.Set(ctx, "v", []byte("text")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Increment(ctx, "v", 1, 0); !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Errorf("incrementing a value returned %v, want ErrNotAnInteger", err)
	}

	if err := s.Set(ctx, "c", []byte("now a value")); err != nil {
		t.Fatal(err)
	}
	if v, _, _ := s.Get(ctx, "c"); string(v) != "now a value" {
		t.Errorf("a Set over a counter read back as %q", v)
	}
	if _, err := s.Increment(ctx, "c", 1, 0); !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Errorf("the counter survived a Set: %v", err)
	}
}

// Bigtable's addition wraps. The driver undoes a wrapped increment and says
// so, and the counter is where it was.
func TestOverflowIsUndone(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	const near = 1<<63 - 10
	if _, err := s.Increment(ctx, "c", near, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Increment(ctx, "c", 100, 0); !errors.Is(err, iqkvs.ErrOverflow) {
		t.Fatalf("overflowing returned %v, want ErrOverflow", err)
	}
	if n, err := s.Increment(ctx, "c", 0, 0); err != nil || n != near {
		t.Errorf("after a refused increment the counter is %d, %v", n, err)
	}
	if _, err := s.Increment(ctx, "d", -near, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Increment(ctx, "d", -100, 0); !errors.Is(err, iqkvs.ErrOverflow) {
		t.Fatalf("underflowing returned %v, want ErrOverflow", err)
	}
}

// A qualifier is matched by a regular expression, so one with a
// metacharacter in it must match itself and nothing else.
func TestQualifierIsQuotedInTheFilter(t *testing.T) {
	e := server(t)
	table := e.newTable(t)
	raw := e.rawClient(t).Open(table)
	ctx := t.Context()
	m := bt.NewMutation()
	m.Set("cfn", "cXn", bt.Now(), []byte("a column the pattern c.n would match"))
	if err := raw.Apply(ctx, "k", m); err != nil {
		t.Fatal(err)
	}
	cfg := e.config(table)
	cfg.Qualifier = "c.n"
	s, err := bigtable.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if v, found, err := s.Get(ctx, "k"); err != nil || found {
		t.Errorf("the qualifier c.n read column cXn: %q, %v, %v", v, found, err)
	}
}

func TestScansAreOrderedAndBounded(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	for _, k := range []string{"a", "b1", "b2", "b3", "c", "b\xff", "b\xff\xff"} {
		if err := s.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Increment(ctx, "b0", 1, 0); err != nil {
		t.Fatal(err)
	}
	collect := func(o iqkvs.ScanOptions) string {
		var got []string
		for k, err := range s.Keys(ctx, o) {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, k)
		}
		return strings.Join(got, ",")
	}
	for name, tc := range map[string]struct {
		o    iqkvs.ScanOptions
		want string
	}{
		"prefix":            {iqkvs.ScanOptions{Prefix: "b", Unbounded: true}, "b0,b1,b2,b3,b\xff,b\xff\xff"},
		"prefix reverse":    {iqkvs.ScanOptions{Prefix: "b", Unbounded: true, Direction: iqkvs.Reverse}, "b\xff\xff,b\xff,b3,b2,b1,b0"},
		"prefix of 0xff":    {iqkvs.ScanOptions{Prefix: "b\xff", Unbounded: true}, "b\xff,b\xff\xff"},
		"range":             {iqkvs.ScanOptions{Start: "b2", End: "c", Unbounded: true}, "b2,b3,b\xff,b\xff\xff"},
		"limit":             {iqkvs.ScanOptions{Limit: 2}, "a,b0"},
		"limit reverse":     {iqkvs.ScanOptions{Limit: 2, Direction: iqkvs.Reverse}, "c,b\xff\xff"},
		"start past prefix": {iqkvs.ScanOptions{Prefix: "b", Start: "b25", Unbounded: true}, "b3,b\xff,b\xff\xff"},
	} {
		if got := collect(tc.o); got != tc.want {
			t.Errorf("%s: got %q, want %q", name, got, tc.want)
		}
	}
}

// A scan that runs past one page resumes after the last key it saw, in both
// directions, and yields every row once.
func TestScansPage(t *testing.T) {
	s := open(t, func(c *bigtable.Config) { c.ScanPage = 3 })
	ctx := t.Context()
	want := make([]string, 0, 10)
	for i := range 10 {
		k := fmt.Sprintf("k%02d", i)
		want = append(want, k)
		if err := s.Set(ctx, k, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	for e, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true}) {
		if err != nil {
			t.Fatal(err)
		}
		if string(e.Value) != "v" {
			t.Errorf("%s scanned with value %q", e.Key, e.Value)
		}
		got = append(got, e.Key)
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("paged forward scan saw %v", got)
	}
	got = got[:0]
	for k, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse}) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, k)
	}
	if len(got) != 10 || got[0] != "k09" || got[9] != "k00" {
		t.Errorf("paged reverse scan saw %v", got)
	}
}

// A consistent scan is refused rather than served weakly.
func TestConsistentScanIsRefused(t *testing.T) {
	s := open(t)
	for _, err := range s.Keys(t.Context(), iqkvs.ScanOptions{Unbounded: true, Consistent: true}) {
		if !errors.Is(err, iqkvs.ErrUnsupported) {
			t.Errorf("a consistent scan returned %v", err)
		}
		return
	}
	t.Error("a consistent scan yielded nothing, not even its refusal")
}

// A write that reached the server and failed as unavailable may have been
// applied, so it is ambiguous and not to be retried; a read that failed so is
// neither.
func TestFaultsAreClassified(t *testing.T) {
	e := server(t)
	s := open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded} {
		t.Run(code.String(), func(t *testing.T) {
			e.inject(t, code, "/google.bigtable.v2.Bigtable/MutateRow", 1)
			err := s.Set(ctx, "k", []byte("v"))
			var op *iqkvs.OpError
			if !errors.As(err, &op) {
				t.Fatalf("a failed write returned %v, not an OpError", err)
			}
			if !op.Ambiguous {
				t.Errorf("a write that failed with %s is not marked ambiguous", code)
			}
			if op.Retry != iqkvs.RetryUnsafe {
				t.Errorf("a write that failed with %s may be retried: %v", code, op.Retry)
			}
			if strings.Contains(err.Error(), "injected") {
				t.Errorf("the server's message reached the error text: %v", err)
			}
		})
	}

	t.Run("ConditionalWrite", func(t *testing.T) {
		e.inject(t, codes.Unavailable, "/google.bigtable.v2.Bigtable/CheckAndMutateRow", 1)
		_, err := s.Create(ctx, "fresh", []byte("v"), iqkvs.WriteOptions{})
		var op *iqkvs.OpError
		if !errors.As(err, &op) || !op.Ambiguous || op.Kind != iqkvs.KindNotAvailable {
			t.Errorf("a conditional write that failed with Unavailable returned %v", err)
		}
	})

	t.Run("ReadRetriedByTheClient", func(t *testing.T) {
		if err := s.Set(ctx, "r", []byte("v")); err != nil {
			t.Fatal(err)
		}
		// The client library retries reads itself; one refusal is absorbed.
		e.inject(t, codes.Unavailable, "/google.bigtable.v2.Bigtable/ReadRows", 1)
		if v, found, err := s.Get(ctx, "r"); err != nil || !found || string(v) != "v" {
			t.Errorf("a read the server refused once returned %q, %v, %v", v, found, err)
		}
	})
}

// The fields of the location string and the columns reach the store from a
// connection string.
func TestConnectionStrings(t *testing.T) {
	e := server(t)
	table := e.newTable(t, "vals", "ctrs")
	r := dsn.NewRegistry()
	if err := bigtable.Register(r); err != nil {
		t.Fatal(err)
	}
	st, err := r.Open(t.Context(), "bigtable://"+project+"/"+instance+"/"+table+
		"?family=vals&qualifier=v&counterfamily=ctrs&counterqualifier=n&emulator="+e.srv.Addr)
	if err != nil {
		t.Fatal(err)
	}
	defer iqkvs.Close(st)
	s := st.(*bigtable.Store)
	if err := s.Set(t.Context(), "k", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Increment(t.Context(), "n", 1, 0); err != nil {
		t.Fatal(err)
	}
	row, err := s.Table().ReadRow(t.Context(), "k")
	if err != nil || len(row["vals"]) != 1 || row["vals"][0].Column != "vals:v" {
		t.Errorf("the value went to %v, %v", row, err)
	}
	row, err = s.Table().ReadRow(t.Context(), "n")
	if err != nil || len(row["ctrs"]) != 1 || row["ctrs"][0].Column != "ctrs:n" {
		t.Errorf("the counter went to %v, %v", row, err)
	}

	for _, bad := range []string{
		"bigtable://" + project + "/" + instance,
		"bigtable:///" + instance + "/t",
		"bigtable://" + project + "/" + instance + "/t/extra",
		"bigtable://" + project + "/" + instance + "/t?family=bad%20name",
		"bigtable://" + project + "/" + instance + "/t?counterqualifier=cn",
		"bigtable://" + project + "/" + instance + "/t?incumbentcounters=true&counterqualifier=ctr",
	} {
		if _, err := bigtable.ConfigFromDSN(mustParse(t, bad)); err == nil {
			if cerr := mustConfig(t, bad).Validate(); cerr == nil {
				t.Errorf("%s was accepted", bad)
			}
		}
	}
}

func mustParse(t *testing.T, raw string) dsn.URL {
	t.Helper()
	u, err := dsn.Parse(raw)
	if err != nil {
		t.Fatalf("parsing %s: %v", raw, err)
	}
	return u
}

func mustConfig(t *testing.T, raw string) bigtable.Config {
	t.Helper()
	cfg, _ := bigtable.ConfigFromDSN(mustParse(t, raw))
	return cfg
}

func TestExpiryIsRefused(t *testing.T) {
	s := open(t)
	if _, err := s.Create(t.Context(), "k", []byte("v"), iqkvs.WriteOptions{TTL: time.Minute}); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("a write with an expiry returned %v, want ErrUnsupported", err)
	}
	if err := s.SetMany(t.Context(), []iqkvs.SetItem{{Key: "k", Value: []byte("v"), TTL: time.Minute}}); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("a batch item with an expiry returned %v", err)
	}
}

func TestClosedStoreRefusesEverything(t *testing.T) {
	s := open(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("a second Close returned %v", err)
	}
	if _, _, err := s.Get(context.Background(), "k"); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("Get after Close returned %v", err)
	}
}

// TestMappingDocumentMatchesTheStore holds MAPPING.md to a running store.
func TestMappingDocumentMatchesTheStore(t *testing.T) {
	m := kvtest.CheckMapping(t, open(t), "MAPPING.md")
	if m.Tier != kvtest.Tier2 {
		t.Errorf("the document claims %v and this driver is Tier 2", m.Tier)
	}
}
