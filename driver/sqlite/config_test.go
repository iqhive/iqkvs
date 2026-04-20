package sqlite_test

import (
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/ncruces/go-sqlite3"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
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

// rawDatabase makes a database file with a plain connection of the test's
// own, runs stmts on it and, unless rollback is set, puts it in WAL mode, as
// an administrator provisioning a file would.
func rawDatabase(t *testing.T, wal bool, stmts ...string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "kv.db")
	conn, err := sqlite3.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, s := range stmts {
		if err := conn.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if wal {
		if err := conn.Exec("PRAGMA journal_mode = WAL"); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

// goodLayout is the layout DDL makes, statement by statement, so that a case
// can change one of them.
func goodLayout(t *testing.T) []string {
	t.Helper()
	stmts, err := sqlite.DDL(sqlite.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return stmts
}

// TestAFileThatDoesNotExistIsRefusedWithoutCreate: the read-only diagnostics rule. Open
// creates nothing a caller did not ask for, and says what to set.
func TestAFileThatDoesNotExistIsRefusedWithoutCreate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "absent.db")
	_, err := sqlite.Open(t.Context(), sqlite.Config{Path: path})
	if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "Create") {
		t.Errorf("a missing file without Create: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the refused Open left a file behind: %v", err)
	}
	if _, err := sqlite.Open(t.Context(), sqlite.Config{Path: filepath.Join(t.TempDir(), "no", "dir.db"), Create: true}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a file in a directory that does not exist: %v", err)
	}
}

// umask reports the process's umask, read by creating a file rather than by
// setting it, which would race every other test creating files.
func umask(t *testing.T) fs.FileMode {
	t.Helper()
	probe := filepath.Join(t.TempDir(), "probe")
	if err := os.WriteFile(probe, nil, 0o666); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(probe)
	if err != nil {
		t.Fatal(err)
	}
	return 0o666 &^ fi.Mode().Perm()
}

// The WAL contains recently written values and needs the same restrictive
// permissions as the database; setting the database mode alone is insufficient.
func TestCreateMakesTheFileOwnerOnlyAndTheWALFollowsIt(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no permission bits for these modes to be")
	}
	mask := umask(t)
	if 0o666&^mask == 0o600 {
		t.Skipf("the umask %#o already makes every new file 0600, so the WAL file's mode cannot show where it came from", mask)
	}
	s := open(t, nil)
	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{s.Path(), s.Path() + "-wal"} {
		fi, err := os.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		if mode := fi.Mode().Perm(); mode != 0o600 {
			t.Errorf("%s is %#o, want 0600 (umask %#o)", filepath.Base(name), mode, mask)
		}
	}
}

// TestTheGuardRefusesALayoutItDoesNotWrite opens files provisioned by hand,
// each with one thing wrong, and holds Open to refusing every one with
// ErrInvalidArgument, naming the object and never data.
func TestTheGuardRefusesALayoutItDoesNotWrite(t *testing.T) {
	good := goodLayout(t)
	replace := func(i int, old, new string) []string {
		out := append([]string(nil), good...)
		if !strings.Contains(out[i], old) {
			t.Fatalf("statement %d has no %q", i, old)
		}
		out[i] = strings.Replace(out[i], old, new, 1)
		return out
	}
	cases := []struct {
		name  string
		stmts []string
		wal   bool
		says  string
	}{
		{"no table", good[2:], true, `the table "iqkvs" does not exist`},
		{"no meta table", good[:2], true, `the table "iqkvs_meta" does not exist`},
		{"WITHOUT ROWID", replace(0, ") STRICT", ") STRICT, WITHOUT ROWID"), true, "WITHOUT ROWID"},
		{"not STRICT", replace(0, ") STRICT", ")"), true, "not STRICT"},
		{"a view under the name", append([]string{`CREATE TABLE base (k BLOB)`, `CREATE VIEW "iqkvs" AS SELECT k FROM base`}, good[2:]...), true, "is a view"},
		{"a wrong column type", replace(0, "v BLOB NOT NULL", "v TEXT NOT NULL"), true, "iqkvs.v is TEXT"},
		{"a nullable value", replace(0, "v BLOB NOT NULL", "v BLOB"), true, "iqkvs.v does not have the layout's nullability"},
		{"an extra column", replace(0, "exp INTEGER)", "exp INTEGER, extra INTEGER)"), true, "has 6 columns"},
		{"a missing column", replace(0, "ver INTEGER NOT NULL, ", ""), true, "has 4 columns"},
		{"a primary key elsewhere", replace(0, "k BLOB NOT NULL PRIMARY KEY, v BLOB NOT NULL", "k BLOB NOT NULL, v BLOB NOT NULL PRIMARY KEY"), true, "primary key"},
		{"an extra index", append(append([]string(nil), good...), `CREATE INDEX extra ON "iqkvs" (life)`), true, `index "extra"`},
		{"a unique constraint", replace(0, "life INTEGER NOT NULL", "life INTEGER NOT NULL UNIQUE"), true, "index"},
		{"no expiry index", append(good[:1:1], good[2:]...), true, `no partial index "iqkvs_exp"`},
		{"an expiry index that is not partial", replace(1, " WHERE exp IS NOT NULL", ""), true, `index "iqkvs_exp"`},
		{"an expiry index on another column", replace(1, "(exp) WHERE", "(life) WHERE"), true, "not on exp alone"},
		{"an expiry index partial on another predicate", replace(1, "WHERE exp IS NOT NULL", "WHERE exp > 0"), true, "not partial on exp IS NOT NULL"},
		{"an index on the meta table", append(append([]string(nil), good...), `CREATE INDEX meta_extra ON "iqkvs_meta" (layout)`), true, `"iqkvs_meta" has an index`},
		{"a trigger", append(append([]string(nil), good...), `CREATE TRIGGER t AFTER INSERT ON "iqkvs" BEGIN SELECT 1; END`), true, "a trigger"},
		{"a foreign key to the table", append(append([]string(nil), good...), `CREATE TABLE child (x BLOB REFERENCES "iqkvs" (k))`), true, "a foreign key to"},
		{"a foreign key from the table", append([]string{`CREATE TABLE parent (x INTEGER PRIMARY KEY)`},
			replace(0, "exp INTEGER)", "exp INTEGER REFERENCES parent (x))")...), true, "a foreign key from"},
		{"schema_version 2", append(append([]string(nil), good...), `UPDATE "iqkvs_meta" SET schema_version = 2`), true, "schema_version 2"},
		{"a 15-byte store_id", append(replace(2, "CHECK (length(store_id) = 16)", ""), `UPDATE "iqkvs_meta" SET store_id = randomblob(15)`), true, "store_id is 15 bytes"},
		{"another layout", append(append([]string(nil), good...), `UPDATE "iqkvs_meta" SET layout = 'other'`), true, "layout other than row-per-key"},
		{"no meta row", append(append([]string(nil), good...), `DELETE FROM "iqkvs_meta"`), true, "has no row"},
		{"a rollback journal", good, false, `journal mode is "delete"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			path := rawDatabase(t, c.wal, c.stmts...)
			s, err := sqlite.Open(t.Context(), sqlite.Config{Path: path})
			if err == nil {
				_ = s.Close()
				t.Fatal("Open accepted the layout")
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("the refusal is not ErrInvalidArgument: %v", err)
			}
			if !strings.Contains(err.Error(), c.says) {
				t.Errorf("the refusal %q does not say %q", err, c.says)
			}
		})
	}

	// The layout DDL makes, provisioned by hand, opens without Create.
	path := rawDatabase(t, true, good...)
	s, err := sqlite.Open(t.Context(), sqlite.Config{Path: path})
	if err != nil {
		t.Fatalf("the layout DDL makes was refused: %v", err)
	}
	_ = s.Close()
}

// TestCreateKeepsWhatIsThere: Create on a file that already holds the
// layout changes nothing, the store's identity included.
func TestCreateKeepsWhatIsThere(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kv.db")
	first, err := sqlite.Open(t.Context(), sqlite.Config{Path: path, Create: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	impl := first.Descriptor().Implementation
	_ = first.Close()
	second, err := sqlite.Open(t.Context(), sqlite.Config{Path: path, Create: true})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if v, found, err := second.Get(t.Context(), "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("Create on an existing store lost its data: %q %v %v", v, found, err)
	}
	if second.Descriptor().Implementation != impl {
		t.Errorf("the descriptor changed across a reopen: %q, %q", impl, second.Descriptor().Implementation)
	}
}

func TestDDLRefusesABadTableName(t *testing.T) {
	if _, err := sqlite.DDL(sqlite.Config{Table: `kv"; DROP TABLE x; --`}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("DDL accepted a table name it would splice into SQL: %v", err)
	}
	stmts, err := sqlite.DDL(sqlite.Config{Table: "Cache_1"})
	if err != nil || len(stmts) != 4 || !strings.Contains(stmts[0], `"Cache_1"`) || !strings.Contains(stmts[2], `"Cache_1_meta"`) {
		t.Errorf("DDL for a named table: %v %q", err, stmts)
	}
}
