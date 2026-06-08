package sqlite_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/dsn"
)

func TestValidateRefusesWhatCannotBeUsed(t *testing.T) {
	cases := map[string]sqlite.Config{
		"no path":                        {},
		"a path and memory":              {Path: "x.db", Memory: true},
		"a bad table":                    {Path: "x.db", Table: "a-b"},
		"a negative lock timeout":        {Path: "x.db", LockTimeout: -1},
		"a negative busy timeout":        {Path: "x.db", BusyTimeout: -1},
		"a busy timeout SQLite cannot":   {Path: "x.db", BusyTimeout: 1000 * time.Hour},
		"too many readers":               {Path: "x.db", MaxReaders: 65},
		"too little memory":              {Path: "x.db", MaxMemory: 1 << 20},
		"too much memory":                {Path: "x.db", MaxMemory: 5 << 30},
		"a value past an eighth":         {Path: "x.db", MaxValueBytes: 32<<20 + 1},
		"a value past a smaller eighth":  {Path: "x.db", MaxMemory: 64 << 20, MaxValueBytes: 9 << 20},
		"a page past a quarter":          {Path: "x.db", MaxMemory: 32 << 20, ScanPageBytes: 9 << 20},
		"batch bytes below a value":      {Path: "x.db", MaxBatchBytes: 1 << 20},
		"a negative value limit":         {Path: "x.db", MaxValueBytes: -1},
		"a negative recycle":             {Path: "x.db", RecycleBytes: -1},
		"a negative scan page":           {Path: "x.db", ScanPage: -1},
		"a negative batch":               {Path: "x.db", MaxBatchOps: -1},
		"negative attempts":              {Path: "x.db", TxnAttempts: -1},
		"a negative sweep interval":      {Path: "x.db", SweepInterval: -1},
		"a mode the owner cannot write":  {Path: "x.db", FileMode: 0o400},
		"a mode with more than the bits": {Path: "x.db", FileMode: 0o600 | 1<<20},
	}
	for name, cfg := range cases {
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, cfg := range map[string]sqlite.Config{
		"a path":                {Path: "x.db"},
		"memory":                {Memory: true},
		"an eighth exactly":     {Path: "x.db", MaxMemory: 64 << 20, MaxValueBytes: 8 << 20},
		"a smaller memory":      {Path: "x.db", MaxMemory: 16 << 20},
		"a mode for the group":  {Path: "x.db", FileMode: 0o640},
		"every bound at a time": {Path: "x.db", MaxReaders: 64, MaxMemory: 4 << 30, MaxValueBytes: 512 << 20, MaxBatchBytes: 1 << 30},
	} {
		if err := cfg.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestConfigFromDSN(t *testing.T) {
	cases := []struct {
		raw  string
		want func(c sqlite.Config) bool
	}{
		{"sqlite:///var/lib/kv.db?table=cache&create=true&readers=2", func(c sqlite.Config) bool {
			return c.Path == "/var/lib/kv.db" && c.Table == "cache" && c.Create && c.MaxReaders == 2 && !c.Memory
		}},
		{"sqlite://./kv.db", func(c sqlite.Config) bool { return c.Path == "./kv.db" }},
		{"sqlite+memory://", func(c sqlite.Config) bool { return c.Memory && c.Path == "" && c.Name == "" }},
		{"sqlite+memory://cache", func(c sqlite.Config) bool { return c.Memory && c.Name == "cache" }},
		{"sqlite+memory://cache?name=cache", func(c sqlite.Config) bool { return c.Memory && c.Name == "cache" }},
	}
	for _, c := range cases {
		u, err := dsn.Parse(c.raw)
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := sqlite.ConfigFromDSN(u)
		if err != nil || !c.want(cfg) {
			t.Errorf("%s: %+v %v", c.raw, cfg, err)
		}
	}
	for _, raw := range []string{
		"sqlite://host/kv.db", "sqlite://", "sqlite:///kv.db?unknown=1", "sqlite+memory://a/b",
		"sqlite+memory://a?name=b", "bbolt:///kv.db", "sqlite:///kv.db?readers=x",
	} {
		u, err := dsn.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sqlite.ConfigFromDSN(u); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s was not refused: %v", raw, err)
		}
	}
	reg := dsn.NewRegistry()
	if err := sqlite.Register(reg); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(reg.Schemes(), ","); !strings.Contains(got, "sqlite+memory") || !strings.Contains(got, "sqlite") {
		t.Errorf("Register claimed %s", got)
	}
}

func TestStringRendersTheConfiguration(t *testing.T) {
	s := sqlite.Config{Path: "/data/kv.db", Table: "cache"}.String()
	if !strings.Contains(s, "/data/kv.db") || !strings.Contains(s, "cache") {
		t.Errorf("String is %q", s)
	}
}
