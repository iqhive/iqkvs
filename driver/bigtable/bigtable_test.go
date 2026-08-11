package bigtable_test

import (
	"bytes"
	bt "cloud.google.com/go/bigtable"
	"cloud.google.com/go/bigtable/bttest"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bigtable"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"log/slog"
	"net"
	"slices"
	"strings"
	"testing"
	"time"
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

// valueDiff describes a value read back against the one expected by their
// lengths and whether they are equal, so that a failure message carries no
// value.
func valueDiff(got, want []byte) string {
	return fmt.Sprintf("%d bytes (want %d, equal %v)", len(got), len(want), bytes.Equal(got, want))
}

// resultDiff describes one result of GetMany without its key or its value.
func resultDiff(r iqkvs.GetResult, want []byte) string {
	return fmt.Sprintf("found %v, %s, error %v", r.Found, valueDiff(r.Value, want), r.Err)
}

// opError returns the OpError err wraps, failing the test when there is none.
func opError(t *testing.T, err error) *iqkvs.OpError {
	t.Helper()
	var op *iqkvs.OpError
	if !errors.As(err, &op) {
		t.Fatalf("got %v, not an OpError", err)
	}
	return op
}

// Every bound Validate states is enforced, and each refusal is an invalid
// argument, so a configuration that cannot work never reaches a server.
func TestValidateRefusesEachBound(t *testing.T) {
	base := bigtable.Config{Project: "p", Instance: "i", Table: "t"}
	if err := base.Validate(); err != nil {
		t.Fatalf("the base configuration is refused: %v", err)
	}
	for _, tc := range []struct {
		name   string
		adjust func(*bigtable.Config)
		want   string
	}{
		{"ProjectWithASpace", func(c *bigtable.Config) { c.Project = "a b" }, "the project is not a name"},
		{"ProjectTooLong", func(c *bigtable.Config) { c.Project = strings.Repeat("p", 129) }, "the project is not a name"},
		{"TableWithANul", func(c *bigtable.Config) { c.Table = "t\x00" }, "the table is not a name"},
		{"FamilyWithAColon", func(c *bigtable.Config) { c.Family = "a:b" }, "Family is not a column family name"},
		{"FamilyTooLong", func(c *bigtable.Config) { c.Family = strings.Repeat("f", 65) }, "Family is not a column family name"},
		{"CounterFamilyWithASpace", func(c *bigtable.Config) { c.CounterFamily = "c f" }, "CounterFamily is not a column family name"},
		{"QualifierWithASpace", func(c *bigtable.Config) { c.Qualifier = "a b" }, "Qualifier must be printable ASCII"},
		{"QualifierTooLong", func(c *bigtable.Config) { c.Qualifier = strings.Repeat("q", 257) }, "Qualifier must be printable ASCII"},
		{"CounterQualifierNotASCII", func(c *bigtable.Config) { c.CounterQualifier = "é" }, "CounterQualifier must be printable ASCII"},
		{"ScanPageNegative", func(c *bigtable.Config) { c.ScanPage = -1 }, "ScanPage is -1"},
		{"ScanPageTooLarge", func(c *bigtable.Config) { c.ScanPage = 10001 }, "ScanPage is 10001"},
		{"BulkChunkNegative", func(c *bigtable.Config) { c.BulkChunk = -1 }, "BulkChunk is -1"},
		{"BulkChunkTooLarge", func(c *bigtable.Config) { c.BulkChunk = 100001 }, "BulkChunk is 100001"},
		{"MaxValueNegative", func(c *bigtable.Config) { c.MaxValueBytes = -1 }, "MaxValueBytes is -1"},
		{"MaxValueOverACell", func(c *bigtable.Config) { c.MaxValueBytes = 100<<20 + 1 }, "MaxValueBytes is 104857601"},
		{"OpenTimeoutNegative", func(c *bigtable.Config) { c.OpenTimeout = -time.Second }, "OpenTimeout is negative"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.adjust(&cfg)
			err := cfg.Validate()
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("Validate returned %v, want ErrInvalidArgument", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Validate returned %q, which does not say %q", err, tc.want)
			}
			if _, err := bigtable.Open(t.Context(), cfg); !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("Open accepted what Validate refused: %v", err)
			}
		})
	}

	// The upper bounds themselves are accepted.
	edge := base
	edge.ScanPage, edge.BulkChunk, edge.MaxValueBytes = 10000, 100000, 100<<20
	if err := edge.Validate(); err != nil {
		t.Errorf("the largest ScanPage, BulkChunk and MaxValueBytes are refused: %v", err)
	}
}

// Every option a connection string carries reaches the configuration, and a
// value that is not of the option's type is refused rather than ignored.
func TestConnectionStringOptions(t *testing.T) {
	cfg, err := bigtable.ConfigFromDSN(mustParse(t, "bigtable://p/i/t?family=f1&qualifier=q1"+
		"&counterfamily=f2&counterqualifier=q2&incumbentcounters=true&appprofile=reads&multicluster=true"+
		"&emulator=localhost:8086&scanpage=17&bulkchunk=23&maxvalue=2KiB&name=second&opentimeout=3s"))
	if err != nil {
		t.Fatal(err)
	}
	want := bigtable.Config{
		Project: "p", Instance: "i", Table: "t", Family: "f1", Qualifier: "q1",
		CounterFamily: "f2", CounterQualifier: "q2", IncumbentCounters: true,
		AppProfile: "reads", MultiCluster: true, Emulator: "localhost:8086",
		ScanPage: 17, BulkChunk: 23, MaxValueBytes: 2 << 10, Name: "second", OpenTimeout: 3 * time.Second,
	}
	if cfg.Project != want.Project || cfg.Instance != want.Instance || cfg.Table != want.Table ||
		cfg.Family != want.Family || cfg.Qualifier != want.Qualifier ||
		cfg.CounterFamily != want.CounterFamily || cfg.CounterQualifier != want.CounterQualifier ||
		cfg.IncumbentCounters != want.IncumbentCounters ||
		cfg.AppProfile != want.AppProfile || cfg.MultiCluster != want.MultiCluster || cfg.Emulator != want.Emulator ||
		cfg.ScanPage != want.ScanPage || cfg.BulkChunk != want.BulkChunk ||
		cfg.MaxValueBytes != want.MaxValueBytes || cfg.Name != want.Name || cfg.OpenTimeout != want.OpenTimeout {
		t.Errorf("the connection string gave %+v, want %+v", cfg, want)
	}

	for _, bad := range []string{
		"incumbentcounters=maybe", "multicluster=maybe", "scanpage=many", "bulkchunk=many",
		"maxvalue=lots", "opentimeout=soon",
	} {
		t.Run(bad, func(t *testing.T) {
			u := mustParse(t, "bigtable://p/i/t?"+bad)
			if _, err := bigtable.ConfigFromDSN(u); !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("ConfigFromDSN returned %v, want ErrInvalidArgument", err)
			}
			if st, err := bigtable.OpenDSN(t.Context(), u); err == nil {
				_ = iqkvs.Close(st)
				t.Error("OpenDSN opened a store from a connection string ConfigFromDSN refuses")
			}
		})
	}
}

// The descriptor says what the configuration says: a profile that routes to
// several clusters makes reads eventual, and a name labels the store.
func TestDescriptorFollowsTheConfiguration(t *testing.T) {
	single := open(t).Descriptor()
	if single.Consistency != iqkvs.Linearizable {
		t.Errorf("a single-cluster store describes itself as %v", single.Consistency)
	}
	if !strings.HasPrefix(single.Implementation, "bigtable (") {
		t.Errorf("an unnamed store's implementation is %q", single.Implementation)
	}

	multi := open(t, func(c *bigtable.Config) { c.MultiCluster, c.Name = true, "replica" }).Descriptor()
	if multi.Consistency != iqkvs.Eventual {
		t.Errorf("a multi-cluster store describes itself as %v, want eventual", multi.Consistency)
	}
	if !strings.HasPrefix(multi.Implementation, "replica: bigtable (") {
		t.Errorf("a named store's implementation is %q", multi.Implementation)
	}
	if !strings.Contains(strings.Join(multi.Notes, "\n"), "several clusters") {
		t.Errorf("a multi-cluster store's notes do not say reads may be stale: %q", multi.Notes)
	}
}

// Each status the server can answer a write with is classified by its code,
// and the server's message, which may quote the request, is dropped.
func TestEveryStatusIsClassified(t *testing.T) {
	e := server(t)
	s := open(t)
	const method = "/google.bigtable.v2.Bigtable/MutateRow"
	for _, tc := range []struct {
		code      codes.Code
		kind      iqkvs.ErrorKind
		retry     iqkvs.RetryClass
		ambiguous bool
	}{
		{codes.Aborted, iqkvs.KindNotAvailable, iqkvs.RetryUnsafe, true},
		{codes.Internal, iqkvs.KindNotAvailable, iqkvs.RetryUnsafe, true},
		{codes.DeadlineExceeded, iqkvs.KindTimeout, iqkvs.RetryUnsafe, true},
		{codes.Canceled, iqkvs.KindTimeout, iqkvs.RetryNever, true},
		{codes.ResourceExhausted, iqkvs.KindCapacity, iqkvs.RetryBackoff, false},
		{codes.PermissionDenied, iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{codes.NotFound, iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{codes.DataLoss, iqkvs.KindCorrupt, iqkvs.RetryNever, false},
		{codes.Unimplemented, iqkvs.KindUnsupported, iqkvs.RetryNever, false},
		{codes.Unknown, iqkvs.KindUnknown, iqkvs.RetryNever, true},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			e.inject(t, tc.code, method, 1)
			err := s.Set(t.Context(), "k", []byte("v"))
			op := opError(t, err)
			if op.Kind != tc.kind || op.Retry != tc.retry || op.Ambiguous != tc.ambiguous {
				t.Errorf("a write refused with %s is %v, %v, ambiguous %v; want %v, %v, ambiguous %v",
					tc.code, op.Kind, op.Retry, op.Ambiguous, tc.kind, tc.retry, tc.ambiguous)
			}
			if op.Operation != iqkvs.OpSet {
				t.Errorf("the error names %v, not Set", op.Operation)
			}
			if strings.Contains(err.Error(), "injected") {
				t.Errorf("the server's message reached the error text: %v", err)
			}
		})
	}
}

// Each operation reports a refusal as its own failure, invalid and not
// ambiguous, reads and writes alike, since the server refused the request
// before applying it, rather than as a miss or a success.
func TestEveryOperationReportsARefusal(t *testing.T) {
	e := server(t)
	s := open(t)
	ctx := t.Context()
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	const (
		readRows = "/google.bigtable.v2.Bigtable/ReadRows"
		mutate   = "/google.bigtable.v2.Bigtable/MutateRow"
		bulk     = "/google.bigtable.v2.Bigtable/MutateRows"
		rmw      = "/google.bigtable.v2.Bigtable/ReadModifyWriteRow"
	)
	// PermissionDenied is not a code the client library retries, so the one
	// refusal injected is the one the driver sees.
	for _, tc := range []struct {
		name      string
		method    string
		op        iqkvs.Operation
		ambiguous bool
		run       func() error
	}{
		{"Get", readRows, iqkvs.OpGet, false, func() error { _, _, err := s.Get(ctx, "k"); return err }},
		{"Exists", readRows, iqkvs.OpExists, false, func() error { _, err := s.Exists(ctx, "k"); return err }},
		{"Delete", mutate, iqkvs.OpDelete, false, func() error { return s.Delete(ctx, "k") }},
		{"IncrementRead", readRows, iqkvs.OpIncrement, false, func() error { _, err := s.Increment(ctx, "n", 1, 0); return err }},
		{"IncrementWrite", rmw, iqkvs.OpIncrement, false, func() error { _, err := s.Increment(ctx, "n", 1, 0); return err }},
		{"Ping", readRows, iqkvs.OpPing, false, func() error { return s.Ping(ctx) }},
		{"GetMany", readRows, iqkvs.OpGetMany, false, func() error { _, err := s.GetMany(ctx, []string{"k"}, nil); return err }},
		{"Scan", readRows, iqkvs.OpScan, false, func() error {
			for _, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.inject(t, codes.PermissionDenied, tc.method, 1)
			op := opError(t, tc.run())
			if op.Operation != tc.op || op.Kind != iqkvs.KindInvalid || op.Ambiguous != tc.ambiguous {
				t.Errorf("a refused %s returned %v %v ambiguous %v", tc.name, op.Operation, op.Kind, op.Ambiguous)
			}
		})
	}

	// A bulk request the server refuses as a whole fails every row it
	// carried, at the row's position, alongside the rows refused before it
	// was sent.
	t.Run("SetManyWhole", func(t *testing.T) {
		e.inject(t, codes.PermissionDenied, bulk, 1)
		err := s.SetMany(ctx, []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "", Value: []byte("2")}, {Key: "c", Value: []byte("3")}})
		var be *iqkvs.BatchError
		if !errors.As(err, &be) {
			t.Fatalf("a refused bulk write returned %v, not a BatchError", err)
		}
		if !slices.Equal(be.Indexes, []int{0, 1, 2}) || be.Partial {
			t.Errorf("a refused bulk write failed positions %v, partial %v; want all three and not partial", be.Indexes, be.Partial)
		}
		if op := opError(t, be.Err); op.Operation != iqkvs.OpSetMany || op.Kind != iqkvs.KindInvalid {
			t.Errorf("the first position of a refused bulk write says %v", be.Err)
		}
		if errors.Is(be.Err, iqkvs.ErrInvalidArgument) {
			t.Errorf("the server's refusal of position 0 reads as a bad key: %v", be.Err)
		}
	})
	t.Run("DeleteManyWhole", func(t *testing.T) {
		e.inject(t, codes.PermissionDenied, bulk, 1)
		err := s.DeleteMany(ctx, []string{"a", "b"})
		var be *iqkvs.BatchError
		if !errors.As(err, &be) || !slices.Equal(be.Indexes, []int{0, 1}) {
			t.Fatalf("a refused bulk delete returned %v", err)
		}
		if op := opError(t, be.Err); op.Operation != iqkvs.OpDeleteMany {
			t.Errorf("a refused bulk delete names %v", op.Operation)
		}
	})
}

// A store whose table cannot be read for a reason other than its absence
// reports that reason from Open, and a context already cancelled opens nothing.
func TestOpenReportsWhatStoppedIt(t *testing.T) {
	e := server(t)
	cfg := e.config(e.newTable(t))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := bigtable.Open(ctx, cfg); !errors.Is(err, context.Canceled) {
		t.Errorf("Open with a cancelled context returned %v", err)
	}

	e.inject(t, codes.PermissionDenied, "/google.bigtable.v2.Bigtable/ReadRows", 1)
	_, err := bigtable.Open(t.Context(), cfg)
	if op := opError(t, err); op.Operation != iqkvs.OpOpen || op.Kind != iqkvs.KindInvalid {
		t.Errorf("Open over a table it may not read returned %v", err)
	}
	if errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a refused read was reported as a missing table: %v", err)
	}
}

// With counters in the value column, a value that is not eight bytes is not a
// counter, and incrementing it is refused before anything is written.
func TestIncumbentCounterRefusesAValueOfAnotherWidth(t *testing.T) {
	s := open(t, func(c *bigtable.Config) { c.IncumbentCounters = true })
	ctx := t.Context()
	if err := s.Set(ctx, "k", []byte("seven b")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Increment(ctx, "k", 1, 0); !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Fatalf("incrementing a seven-byte value returned %v, want ErrNotAnInteger", err)
	}
	if v, _, err := s.Get(ctx, "k"); err != nil || string(v) != "seven b" {
		t.Errorf("after the refused increment Get returned %s, %v", valueDiff(v, []byte("seven b")), err)
	}

	var eight [8]byte
	binary.BigEndian.PutUint64(eight[:], 41)
	if err := s.Set(ctx, "c", eight[:]); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Increment(ctx, "c", 1, 0); err != nil || n != 42 {
		t.Errorf("incrementing an eight-byte value returned %d, %v, want 42", n, err)
	}
}

// Append adds what Get returns to the buffer it is given, and leaves the buffer
// alone for a miss.
func TestAppendExtendsTheBuffer(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	if err := s.Set(ctx, "k", []byte("value")); err != nil {
		t.Fatal(err)
	}
	got, found, err := s.Append(ctx, "k", []byte("pre-"))
	if err != nil || !found || string(got) != "pre-value" {
		t.Errorf("Append returned %s, found %v, %v", valueDiff(got, []byte("pre-value")), found, err)
	}
	got, found, err = s.Append(ctx, "absent", []byte("pre-"))
	if err != nil || found || string(got) != "pre-" {
		t.Errorf("Append of a miss returned %s, found %v, %v", valueDiff(got, []byte("pre-")), found, err)
	}
}

// The escape hatches return the store's own client, the one its table uses.
func TestEscapeHatchesReturnTheClient(t *testing.T) {
	s := open(t)
	if s.Client() == nil {
		t.Fatal("Client returned nil")
	}
	if c, ok := s.Unwrap().(*bt.Client); !ok || c != s.Client() {
		t.Errorf("Unwrap returned %T, not the store's client", s.Unwrap())
	}
	if s.Location().Table == "" || s.Location().Project != project {
		t.Errorf("Location returned %+v", s.Location())
	}
}

// A store with a logger says when it opens and when it closes, once each,
// and names the table, never a key.
func TestLifecycleIsLogged(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	e := server(t)
	cfg := e.config(e.newTable(t))
	cfg.Logger = logger
	s, err := bigtable.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(t.Context(), "secret-key", []byte("secret-value")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if strings.Count(out, "opened a bigtable store") != 1 || strings.Count(out, "closed a bigtable store") != 1 {
		t.Errorf("the log does not say once each that the store opened and closed:\n%s", out)
	}
	if !strings.Contains(out, "table="+cfg.Table) {
		t.Errorf("the log does not name the table:\n%s", out)
	}
	if strings.Contains(out, "secret") {
		t.Error("a key or a value reached the log")
	}
}

// An iterator closed before it is exhausted stops, reports nothing further and
// no error, and says versions are not kept.
func TestIteratorClosedEarly(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	for _, k := range []string{"a", "b", "c"} {
		if err := s.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	it, err := s.NewIterator(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true})
	if err != nil {
		t.Fatal(err)
	}
	if next := it.Next(ctx); !next || it.Key() != "a" || string(it.Value()) != "a" {
		t.Fatalf("the iterator advanced %v to the first key %v, with a value of %s", next, it.Key() == "a", valueDiff(it.Value(), []byte("a")))
	}
	if !it.Version().IsZero() {
		t.Errorf("an entry carries version %v, and bigtable keeps none", it.Version())
	}
	if err := it.Close(); err != nil {
		t.Errorf("Close returned %v", err)
	}
	if it.Next(ctx) {
		t.Error("a closed iterator advanced")
	}
	if err := it.Err(); err != nil {
		t.Errorf("an iterator closed early reports %v", err)
	}
	if err := it.Close(); err != nil {
		t.Errorf("a second Close returned %v", err)
	}
}

// A key Bigtable would refuse, empty or over four kibibytes, is refused before
// a request is sent, by every operation that takes a key, as an invalid
// argument (the empty key as an invalid key, the long one as too large);
// nothing is written, and later calls work.
func TestKeysBigtableRefusesAreRefusedFirst(t *testing.T) {
	e := server(t)
	s := open(t)
	ctx := t.Context()
	// Any request that reached the server would be refused with
	// PermissionDenied, which the client library does not retry and the
	// driver reports as the server's refusal, not as an invalid argument, so
	// an invalid-argument answer can only have come from the driver.
	e.inject(t, codes.PermissionDenied, "", 1<<20)
	long := strings.Repeat("k", 4<<10+1)
	for _, key := range []string{"", long} {
		want, wantName := iqkvs.ErrInvalidKey, "ErrInvalidKey"
		if key != "" {
			want, wantName = iqkvs.ErrKeyTooLarge, "ErrKeyTooLarge"
		}
		for name, run := range map[string]func() error{
			"Get":       func() error { _, _, err := s.Get(ctx, key); return err },
			"Append":    func() error { _, _, err := s.Append(ctx, key, nil); return err },
			"Exists":    func() error { _, err := s.Exists(ctx, key); return err },
			"Set":       func() error { return s.Set(ctx, key, []byte("v")) },
			"Delete":    func() error { return s.Delete(ctx, key) },
			"Create":    func() error { _, err := s.Create(ctx, key, []byte("v"), iqkvs.WriteOptions{}); return err },
			"Replace":   func() error { _, err := s.Replace(ctx, key, []byte("v"), iqkvs.WriteOptions{}); return err },
			"Increment": func() error { _, err := s.Increment(ctx, key, 1, 0); return err },
			"CompareAndSwapValue": func() error {
				_, err := s.CompareAndSwapValue(ctx, key, []byte("v"), []byte("w"), iqkvs.WriteOptions{})
				return err
			},
			"GetMany": func() error {
				res, err := s.GetMany(ctx, []string{key}, nil)
				if err == nil && len(res) == 1 {
					err = res[0].Err
				}
				return err
			},
			"SetMany":    func() error { return s.SetMany(ctx, []iqkvs.SetItem{{Key: key, Value: []byte("v")}}) },
			"DeleteMany": func() error { return s.DeleteMany(ctx, []string{key}) },
		} {
			if err := run(); !errors.Is(err, want) {
				t.Errorf("%s of a %d-byte key returned %v, want %s", name, len(key), err, wantName)
			}
		}
	}

	// Every request that reached the server used up one of the fault's
	// count, so a count left whole means none was sent.
	if left := e.fault.Load().count.Load(); left != 1<<20 {
		t.Errorf("the refused operations sent %d requests", 1<<20-left)
	}
	e.fault.Store(nil)
	for k, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatalf("listing the keys after the refusals: %v", err)
		}
		t.Errorf("a refused operation left a %d-byte key behind", len(k))
	}
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("a Set after the refusals returned %v", err)
	}
	if v, found, err := s.Get(ctx, "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("a Get after the refusals returned %d bytes, %v, %v", len(v), found, err)
	}
}

// GetMany answers each key at its own position: a key Bigtable would refuse
// carries its refusal, and the keys around it are read.
func TestGetManyRefusesOneKeyAndReadsTheRest(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	if err := s.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetMany(ctx, []string{"a", "", "b"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("GetMany returned %d results for three keys", len(got))
	}
	if got[0].Err != nil || !got[0].Found || string(got[0].Value) != "1" {
		t.Errorf("the present key's result is %s", resultDiff(got[0], []byte("1")))
	}
	if !errors.Is(got[1].Err, iqkvs.ErrInvalidArgument) || got[1].Found {
		t.Errorf("the empty key's result is %s", resultDiff(got[1], nil))
	}
	if got[2].Err != nil || got[2].Found {
		t.Errorf("the absent key's result is %s; a miss is not an error", resultDiff(got[2], nil))
	}
}

// Keys reports a refused read as its one element, not as an empty table.
func TestKeysReportsARefusal(t *testing.T) {
	e := server(t)
	s := open(t)
	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	e.inject(t, codes.PermissionDenied, "/google.bigtable.v2.Bigtable/ReadRows", 1)
	var keys []string
	var errs []error
	for k, err := range s.Keys(t.Context(), iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		keys = append(keys, k)
	}
	if len(keys) != 0 || len(errs) != 1 {
		t.Fatalf("a refused key scan yielded %d keys and %d errors", len(keys), len(errs))
	}
	if op := opError(t, errs[0]); op.Operation != iqkvs.OpScan || op.Kind != iqkvs.KindInvalid {
		t.Errorf("a refused key scan reported %v", errs[0])
	}
}

// New opens the same store Open does, typed as a managed store.
func TestNewOpensAManagedStore(t *testing.T) {
	e := server(t)
	cfg := e.config(e.newTable(t))
	ms, err := bigtable.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer iqkvs.Close(ms)
	if err := ms.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if v, found, err := ms.Get(t.Context(), "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("a store from New read back %s, found %v, %v", valueDiff(v, []byte("v")), found, err)
	}
	if _, err := bigtable.New(t.Context(), bigtable.Config{}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("New with an empty configuration returned %v", err)
	}
}

// emulatorEnv is the variable the client library reads, with the effect
// Config.Emulator has. These tests clear it, so that one set in a developer's
// shell cannot change what they decide.
const emulatorEnv = "BIGTABLE_EMULATOR_HOST"

// TestAnEmulatorIsLocalOrAskedFor holds the emulator to one rule: it is on
// this machine, or the configuration says in a field named for what it costs
// that it may be on another.
//
// An emulator connection has no transport security and no authentication, and
// Emulator accepted any address, so a configuration naming a host elsewhere
// sent every key and value across the network in cleartext to whatever
// answered there. An emulator started beside the tests is on the loopback
// interface, so that stays accepted with nothing said.
func TestAnEmulatorIsLocalOrAskedFor(t *testing.T) {
	t.Setenv(emulatorEnv, "")
	base := bigtable.Config{Project: "p", Instance: "i", Table: "t"}

	for _, emulator := range []string{"localhost:8086", "127.0.0.1:8086", "[::1]:8086", "localhost"} {
		cfg := base
		cfg.Emulator = emulator
		if err := cfg.Validate(); err != nil {
			t.Errorf("an emulator at %s was refused: %v", emulator, err)
		}
	}
	for _, emulator := range []string{"bigtable-emulator:8086", "10.0.0.7:8086", "emulator.internal"} {
		cfg := base
		cfg.Emulator = emulator
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("an emulator at %s, on another machine, returned %v", emulator, err)
		}
		cfg.InsecurePlaintext = true
		if err := cfg.Validate(); err != nil {
			t.Errorf("an emulator at %s with InsecurePlaintext was refused: %v", emulator, err)
		}
	}

	// A connection string cannot say InsecurePlaintext, for the reason no
	// connection string can turn verification off.
	u, err := dsn.Parse("bigtable://p/i/t?emulator=bigtable-emulator%3A8086")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := bigtable.ConfigFromDSN(u)
	if err == nil {
		err = cfg.Validate()
	}
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a connection string naming an emulator on another machine returned %v", err)
	}
}

// TestTheStartupRecordSaysItIsAnEmulator decides that a store connected to an
// emulator says so where an operator reads, and says so conspicuously when the
// emulator is on another machine by permission.
func TestTheStartupRecordSaysItIsAnEmulator(t *testing.T) {
	e := server(t)

	opened := func(t *testing.T, cfg bigtable.Config) (record, rendered string) {
		t.Helper()
		var logged bytes.Buffer
		cfg.Logger = slog.New(slog.NewTextHandler(&logged, nil))
		store, err := bigtable.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		rendered = store.String()
		_ = store.Close()
		return logged.String(), rendered
	}

	t.Run("NamedInTheConfiguration", func(t *testing.T) {
		t.Setenv(emulatorEnv, "")
		record, _ := opened(t, e.config(e.newTable(t)))
		for _, want := range []string{"emulator=true", "insecure_plaintext=false"} {
			if !strings.Contains(record, want) {
				t.Errorf("the startup record does not say %s", want)
			}
		}
	})

	t.Run("OnAnotherMachineByPermission", func(t *testing.T) {
		t.Setenv(emulatorEnv, "")
		addr := remoteEmulator(t)
		cfg := bigtable.Config{Project: project, Instance: instance, Table: "remote", Emulator: addr}
		if _, err := bigtable.Open(t.Context(), cfg); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Fatalf("an emulator at %s, which is not a loopback address, returned %v", addr, err)
		}
		cfg.InsecurePlaintext = true
		record, rendered := opened(t, cfg)
		for _, want := range []string{"emulator=true", "insecure_plaintext=true"} {
			if !strings.Contains(record, want) {
				t.Errorf("the startup record does not say %s", want)
			}
		}
		if !strings.Contains(rendered, "InsecurePlaintext: true") {
			t.Error("the store's rendering does not say an emulator on another machine was permitted")
		}
	})
}

// remoteEmulator starts an emulator on this machine's own non-loopback
// address, with a table named remote on it, or skips when the machine has no
// such address, which a sandbox may not.
func remoteEmulator(t *testing.T) string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Skipf("listing this machine's addresses: %v", err)
	}
	var ip net.IP
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok && !ipnet.IP.IsLoopback() && ipnet.IP.To4() != nil {
			ip = ipnet.IP
			break
		}
	}
	if ip == nil {
		t.Skip("this machine has no non-loopback IPv4 address to listen on")
	}
	srv, err := bttest.NewServer(net.JoinHostPort(ip.String(), "0"))
	if err != nil {
		t.Skipf("this machine will not listen on its own non-loopback address: %v", err)
	}
	t.Cleanup(srv.Close)

	conn, err := grpc.NewClient("passthrough:///"+srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	admin, err := bt.NewAdminClient(context.Background(), project, instance, option.WithGRPCConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	if err := admin.CreateTable(t.Context(), "remote"); err != nil {
		t.Fatalf("creating table: %v", err)
	}
	if err := admin.CreateColumnFamily(t.Context(), "remote", bigtable.DefaultFamily); err != nil {
		t.Fatalf("creating family: %v", err)
	}
	return srv.Addr
}
