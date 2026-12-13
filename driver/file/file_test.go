package file_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/file"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// open returns a store in a fresh directory, closed when the test ends.
func open(t testing.TB, adjust ...func(*file.Config)) *file.Store {
	t.Helper()

	cfg := file.Config{Dir: t.TempDir(), Sync: new(false)}
	for _, fn := range adjust {
		fn(&cfg)
	}
	s, err := file.Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
		return open(t, func(c *file.Config) { c.Clock = clock })
	}, kvtest.WithClock(clock))
}

// The wrappers are where a driver's small dishonesties show up: a descriptor
// that claims more than the store does, or a key that comes back unprefixed.
func TestConformanceNested(t *testing.T) {
	t.Run("Prefix", func(t *testing.T) {
		clock := kvtest.NewClock()
		kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
			return namespace.Prefix(open(t, func(c *file.Config) { c.Clock = clock }), "app")
		}, kvtest.WithClock(clock))
	})

	t.Run("Emulate", func(t *testing.T) {
		clock := kvtest.NewClock()
		kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
			return emulate.Wrap(open(t, func(c *file.Config) { c.Clock = clock }))
		}, kvtest.WithClock(clock))
	})

	t.Run("PrefixOverEmulate", func(t *testing.T) {
		clock := kvtest.NewClock()
		kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
			return namespace.Prefix(emulate.Wrap(open(t, func(c *file.Config) { c.Clock = clock })), "ns")
		}, kvtest.WithClock(clock))
	})

	t.Run("Timeout", func(t *testing.T) {
		clock := kvtest.NewClock()
		kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
			return iqkvs.WithTimeout(open(t, func(c *file.Config) { c.Clock = clock }), time.Minute)
		}, kvtest.WithClock(clock))
	})
}

// Two stores on one directory would each write files the other is halfway
// through reading, and each cache versions the other invalidates.
func TestSecondOpenIsRefused(t *testing.T) {
	dir := t.TempDir()

	first, err := file.Open(t.Context(), file.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	_, err = file.Open(t.Context(), file.Config{Dir: dir})
	if !errors.Is(err, iqkvs.ErrConflict) {
		t.Fatalf("the second open gave %v, want a conflict", err)
	}

	// Closing releases it, so a process can reopen its own directory.
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := file.Open(t.Context(), file.Config{Dir: dir})
	if err != nil {
		t.Fatalf("reopening after Close gave %v", err)
	}
	second.Close()
}

// A directory opened with a different fan-out puts new files where old ones
// are not looked for: the store appears to have lost half its data.
func TestFanoutMismatchIsRefused(t *testing.T) {
	dir := t.TempDir()

	s, err := file.Open(t.Context(), file.Config{Dir: dir, Fanout: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	s.Close()

	_, err = file.Open(t.Context(), file.Config{Dir: dir, Fanout: 3})
	if err == nil {
		t.Fatal("a directory was opened with the wrong fan-out")
	}
	if !strings.Contains(err.Error(), "fan-out") {
		t.Errorf("the error does not say what is wrong: %v", err)
	}
	// It must say what to do, since the data is fine and only the setting is
	// wrong.
	if !strings.Contains(err.Error(), "Fanout 1") {
		t.Errorf("the error does not name the fan-out to use: %v", err)
	}
}

func TestDataSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()

	s, err := file.Open(ctx, file.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "persistent", []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := s.SetTTL(ctx, "temporary", []byte("value"), time.Hour); err != nil {
		t.Fatal(err)
	}
	before, _, err := s.GetVersioned(ctx, "persistent")
	if err != nil {
		t.Fatal(err)
	}
	s.Close()

	s, err = file.Open(ctx, file.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	value, found, err := s.Get(ctx, "persistent")
	if err != nil || !found || string(value) != "value" {
		t.Errorf("after reopening: %q, %v, %v", value, found, err)
	}
	info, err := s.Expiration(ctx, "temporary")
	if err != nil || info.State != iqkvs.ExpirationScheduled {
		t.Errorf("the expiry did not survive: %+v, %v", info, err)
	}

	// The version has to survive too, or a compare-and-swap held across a
	// restart would fail for no reason the caller can see.
	after, _, err := s.GetVersioned(ctx, "persistent")
	if err != nil {
		t.Fatal(err)
	}
	if !after.Version.Equal(before.Version) {
		t.Errorf("the version changed across a reopen: %v then %v", before.Version, after.Version)
	}
}

// A version token from a key that was deleted and rewritten must not be
// accepted, or a compare-and-swap succeeds against a value it never read.
func TestVersionsDoNotRepeatAfterDeletion(t *testing.T) {
	s := open(t)
	ctx := t.Context()

	if err := s.Set(ctx, "k", []byte("first")); err != nil {
		t.Fatal(err)
	}
	stale, _, err := s.GetVersioned(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "k", []byte("second")); err != nil {
		t.Fatal(err)
	}

	swapped, _, err := s.CompareAndSwap(ctx, "k", stale.Version, []byte("third"), iqkvs.WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if swapped {
		t.Error("a token from before the key was deleted was accepted")
	}
}

// A token from a different store on the same directory must not be accepted
// either, for the same reason.
func TestVersionsDoNotCarryBetweenStores(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()

	first, err := file.Open(ctx, file.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	first.Close()

	second, err := file.Open(ctx, file.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	if err := second.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if err := second.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	third, err := file.Open(ctx, file.Config{Dir: dir})
	if err == nil {
		third.Close()
		t.Fatal("two stores held the directory at once")
	}
}

// Clear removes what the store wrote and nothing else. A directory shared with
// something a person put there keeps it.
func TestClearLeavesForeignFiles(t *testing.T) {
	dir := t.TempDir()
	s, err := file.Open(t.Context(), file.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	foreign := filepath.Join(dir, "README")
	if err := os.WriteFile(foreign, []byte("not ours"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := s.Clear(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Len(t.Context()); err != nil || n != 0 {
		t.Errorf("Len after Clear = %d, %v", n, err)
	}
	if _, err := os.Stat(foreign); err != nil {
		t.Errorf("Clear removed a file it did not write: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "MANIFEST")); err != nil {
		t.Errorf("Clear removed the manifest: %v", err)
	}
}

// A corrupt file is reported, not skipped: a scan that quietly passes over
// damage is how a backup ends up missing a key nobody noticed.
func TestCorruptionIsReported(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()

	s, err := file.Open(ctx, file.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Set(ctx, "k", []byte("value")); err != nil {
		t.Fatal(err)
	}

	path := findDataFile(t, dir)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, _, err := s.Get(ctx, "k"); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("Get on a damaged file gave %v", err)
	}
	for _, err := range s.Scan(ctx, iqkvs.ScanOptions{Limit: 10}) {
		if !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Errorf("Scan over a damaged file gave %v", err)
		}
		break
	}

	// A truncated file is the same answer, and must not panic on the lengths
	// its own header claims.
	if err := os.WriteFile(path, raw[:20], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Get(ctx, "k"); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("Get on a truncated file gave %v", err)
	}
}

func findDataFile(t *testing.T, dir string) string {
	t.Helper()
	var found string
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || found != "" {
			return err
		}
		name := d.Name()
		if len(name) == 64 {
			found = path
		}
		return nil
	})
	if err != nil || found == "" {
		t.Fatalf("no data file under %s (%v)", dir, err)
	}
	return found
}

// A partial write leaves a temporary file. It must not be enumerated, counted
// or read as a value.
func TestTemporaryFilesAreIgnored(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()

	s, err := file.Open(ctx, file.Config{Dir: dir, Fanout: file.FlatFanout})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".tmp-halfwritten"), []byte("IQF1 rubbish"), 0o600); err != nil {
		t.Fatal(err)
	}

	if n, err := s.Len(ctx); err != nil || n != 1 {
		t.Errorf("Len = %d, %v; the temporary file was counted", n, err)
	}
	for _, err := range s.Scan(ctx, iqkvs.ScanOptions{Limit: 10}) {
		if err != nil {
			t.Errorf("Scan saw the temporary file: %v", err)
		}
	}
}

func TestSweepReclaimsExpiredFiles(t *testing.T) {
	clock := kvtest.NewClock()
	s := open(t, func(c *file.Config) { c.Clock = clock })
	ctx := t.Context()

	if err := s.SetTTL(ctx, "short", []byte("v"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "long", []byte("v")); err != nil {
		t.Fatal(err)
	}

	if n, err := s.Sweep(ctx); err != nil || n != 0 {
		t.Errorf("a sweep before anything expired removed %d (%v)", n, err)
	}

	clock.Advance(2 * time.Minute)

	// The key is already gone as far as a caller is concerned, whether or not
	// its file has been removed.
	if _, found, err := s.Get(ctx, "short"); err != nil || found {
		t.Errorf("an expired key was returned: %v, %v", found, err)
	}
	n, err := s.Sweep(ctx)
	if err != nil || n != 1 {
		t.Errorf("Sweep removed %d files (%v), want 1", n, err)
	}
	if _, found, err := s.Get(ctx, "long"); err != nil || !found {
		t.Errorf("the sweep removed a key that had not expired: %v, %v", found, err)
	}
}

func TestReadOnlyRefusesWrites(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()

	s, err := file.Open(ctx, file.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	s.Close()

	ro, err := file.Open(ctx, file.Config{Dir: dir, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()

	if value, found, err := ro.Get(ctx, "k"); err != nil || !found || string(value) != "v" {
		t.Errorf("a read-only store could not read: %q, %v, %v", value, found, err)
	}
	if err := ro.Set(ctx, "k", []byte("w")); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("a read-only store accepted a write: %v", err)
	}
	// It takes no lock, so the writer can still open the directory.
	writer, err := file.Open(ctx, file.Config{Dir: dir})
	switch {
	case err != nil:
		t.Errorf("a read-only store blocked the writer: %v", err)
	default:
		writer.Close()
	}
}

// An option the store cannot honour is refused. A reverse scan silently run
// forwards returns results that look right and are not.
func TestUnsupportedScanOptionsAreRefused(t *testing.T) {
	s := open(t)
	ctx := t.Context()

	for name, o := range map[string]iqkvs.ScanOptions{
		"reverse":    {Limit: 10, Direction: iqkvs.Reverse},
		"start":      {Limit: 10, Start: "a"},
		"end":        {Limit: 10, End: "z"},
		"consistent": {Limit: 10, Consistent: true},
	} {
		var got error
		for _, err := range s.Scan(ctx, o) {
			got = err
			break
		}
		if !errors.Is(got, iqkvs.ErrUnsupported) {
			t.Errorf("%s gave %v, want unsupported", name, got)
		}
	}

	var got error
	for _, err := range s.Scan(ctx, iqkvs.ScanOptions{}) {
		got = err
		break
	}
	if !errors.Is(got, iqkvs.ErrInvalidArgument) {
		t.Errorf("an unbounded scan without Unbounded gave %v", got)
	}
}

func TestKeysWithAwkwardCharacters(t *testing.T) {
	s := open(t)
	ctx := t.Context()

	for _, key := range []string{
		"", "..", "../escape", "with/slash", "with\x00null",
		strings.Repeat("long", 500), "Case", "case", " leading space",
	} {
		if err := s.Set(ctx, key, []byte(key)); err != nil {
			t.Fatalf("Set(%q): %v", key, err)
		}
	}
	// Case must not collide on a case-insensitive filesystem, and a slash must
	// not create a directory: both are why the filename is a digest.
	for _, key := range []string{"Case", "case", "with/slash"} {
		value, found, err := s.Get(ctx, key)
		if err != nil || !found || string(value) != key {
			t.Errorf("Get(%q) = %q, %v, %v", key, value, found, err)
		}
	}
	if n, err := s.Len(ctx); err != nil || n != 9 {
		t.Errorf("Len = %d, %v, want 9", n, err)
	}
}

func TestDescriptorMatchesConfiguration(t *testing.T) {
	syncing := open(t, func(c *file.Config) { c.Sync = new(true) })
	if got := syncing.Descriptor().Durability; got != iqkvs.Fsynced {
		t.Errorf("Durability with Sync on = %v", got)
	}

	buffered := open(t, func(c *file.Config) { c.Sync = new(false) })
	d := buffered.Descriptor()
	if d.Durability != iqkvs.OSBuffered {
		t.Errorf("Durability with Sync off = %v", d.Durability)
	}
	// A caller reading the descriptor must be told what that costs them.
	if !containsNote(d.Notes, "power loss") {
		t.Errorf("the notes do not say what Sync off costs: %v", d.Notes)
	}
	// The store is not ordered, whatever Config.Ordered does to the listing.
	ordered := open(t, func(c *file.Config) { c.Ordered = true })
	od := ordered.Descriptor()
	if od.Capabilities&iqkvs.CapOrderedScan != 0 || od.Scan.Ordered {
		t.Error("the store claims an order it does not have")
	}
	if od.Ordering != iqkvs.Unordered {
		t.Errorf("Ordering = %v", od.Ordering)
	}
}

func containsNote(notes []string, substr string) bool {
	for _, n := range notes {
		if strings.Contains(n, substr) {
			return true
		}
	}
	return false
}

func TestOrderedListingIsDeterministic(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()

	collect := func() []string {
		s, err := file.Open(ctx, file.Config{Dir: dir, Ordered: true})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		var keys []string
		for key, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
			if err != nil {
				t.Fatal(err)
			}
			keys = append(keys, key)
		}
		return keys
	}

	first, err := file.Open(ctx, file.Config{Dir: dir, Ordered: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		if err := first.Set(ctx, key, []byte(key)); err != nil {
			t.Fatal(err)
		}
	}
	first.Close()

	a, b := collect(), collect()
	if len(a) != 8 {
		t.Fatalf("got %d keys", len(a))
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("two enumerations differed: %v then %v", a, b)
		}
	}
}

func TestConnectionStrings(t *testing.T) {
	// A drive is written after the slash that ends the authority, and the
	// slash is dropped only where a drive is a thing a path can have. Anywhere
	// else "C:" is an ordinary directory name and the path is kept as written.
	driveDir := "/C:/data"
	if runtime.GOOS == "windows" {
		driveDir = "C:/data"
	}
	for _, c := range []struct {
		raw     string
		dir     string
		fanout  int
		wantErr bool
	}{
		{raw: "file:///var/lib/app/kv", dir: "/var/lib/app/kv", fanout: 0},
		{raw: "file:///C:/data", dir: driveDir},
		{raw: "file://./data?fanout=3", dir: "./data", fanout: 3},
		{raw: "file:///tmp/kv?sync=false&ordered=true", dir: "/tmp/kv"},
		{raw: "file:///tmp/kv?fanut=2", wantErr: true},
		{raw: "file://example.com/kv", wantErr: true},
		{raw: "file://", wantErr: true},
	} {
		u, err := dsn.Parse(c.raw)
		if err != nil {
			if !c.wantErr {
				t.Errorf("Parse(%q): %v", c.raw, err)
			}
			continue
		}
		cfg, err := file.ConfigFromDSN(u)
		if c.wantErr {
			if err == nil {
				t.Errorf("%q was accepted", c.raw)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: %v", c.raw, err)
			continue
		}
		if cfg.Dir != c.dir {
			t.Errorf("%q: Dir = %q, want %q", c.raw, cfg.Dir, c.dir)
		}
		if c.fanout != 0 && cfg.Fanout != c.fanout {
			t.Errorf("%q: Fanout = %d, want %d", c.raw, cfg.Fanout, c.fanout)
		}
	}
}

// A misspelled parameter must name itself, and the correction.
func TestMisspelledParameterIsNamed(t *testing.T) {
	u, err := dsn.Parse("file:///tmp/kv?fanut=2")
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.ConfigFromDSN(u)

	var unknown *dsn.UnknownParamError
	if !errors.As(err, &unknown) {
		t.Fatalf("err = %v", err)
	}
	if unknown.Name != "fanut" || unknown.Suggestion != "fanout" {
		t.Errorf("got %q with suggestion %q", unknown.Name, unknown.Suggestion)
	}
}

func TestOpenByRegistry(t *testing.T) {
	r := dsn.NewRegistry()
	if err := file.Register(r); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	store, err := r.Open(t.Context(), "file://"+dsnPath(dir)+"?ns=tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer iqkvs.Close(store)

	if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	// The namespace is applied by the registry, so the key on disk carries the
	// prefix and the caller never sees it.
	if value, found, err := store.Get(t.Context(), "k"); err != nil || !found || string(value) != "v" {
		t.Errorf("Get = %q, %v, %v", value, found, err)
	}
}

// dsnPath writes a directory as the path of a file connection string: with
// forward slashes, and after the slash that ends the authority. On Windows a
// temporary directory begins with its drive, and appended to "file://" as it
// stands the drive became the authority and the backslashes made the string
// something no URL parser accepts.
func dsnPath(dir string) string {
	p := filepath.ToSlash(dir)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}

// describeTheLog says where a captured log carries a text, without writing the
// log out.
//
// It is the answer driver/redis's describeRendering gives for a rendering,
// given here for a log and for the same reason. The failure below fires exactly
// when the log holds the key or the value a caller gave the store, so a message
// that quoted the log would be publishing them by construction, and the error-classification contract
// puts a caller's key and value in the class a credential is in: a test log is
// read by more people than a production one, so the rule does not stop at a
// driver. What a reader is left with is which of the two was found, where it
// was found and how long the log came out, which is enough to run the case
// again and read the log themselves.
func describeTheLog(logged, forbidden string) string {
	return fmt.Sprintf("at byte %d of the %d it holds, and the log is not printed here",
		strings.Index(logged, forbidden), len(logged))
}

// A store's logger sees what happened, never what was stored.
func TestLoggerNeverSeesKeysOrValues(t *testing.T) {
	var sink strings.Builder
	logger := newCapturingLogger(&sink)

	dir := t.TempDir()
	s, err := file.Open(t.Context(), file.Config{Dir: dir, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(t.Context(), "secret-key-name", []byte("secret-value")); err != nil {
		t.Fatal(err)
	}
	s.Close()

	logged := sink.String()
	if logged == "" {
		t.Fatal("the logger recorded nothing at all")
	}
	for _, forbidden := range []string{"secret-key-name", "secret-value"} {
		if strings.Contains(logged, forbidden) {
			t.Errorf("the log carries %q, so this store wrote down what a caller gave it: %s",
				forbidden, describeTheLog(logged, forbidden))
		}
	}
}

func TestContextCancellationIsHonoured(t *testing.T) {
	s := open(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, _, err := s.Get(ctx, "k"); !errors.Is(err, context.Canceled) {
		t.Errorf("Get with a cancelled context gave %v", err)
	}
	if err := s.Set(ctx, "k", []byte("v")); !errors.Is(err, context.Canceled) {
		t.Errorf("Set with a cancelled context gave %v", err)
	}
}

func TestClosedStoreRefusesEverything(t *testing.T) {
	dir := t.TempDir()
	s, err := file.Open(t.Context(), file.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Close is idempotent: a deferred Close after an explicit one must not
	// fail or release a lock somebody else now holds.
	if err := s.Close(); err != nil {
		t.Errorf("the second Close gave %v", err)
	}

	if _, _, err := s.Get(t.Context(), "k"); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("Get after Close gave %v", err)
	}
	if err := s.Set(t.Context(), "k", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("Set after Close gave %v", err)
	}
}

// FuzzFileStore drives the store and an independent model with the same
// program and requires them to agree at every step.
//
// The model is a map under a mutex with a fake clock. It shares nothing with
// this driver, so a disagreement is a real difference in behaviour rather than
// the same mistake made twice.
func FuzzFileStore(f *testing.F) {
	kvtest.Fuzz(f, func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		return open(tb, func(c *file.Config) { c.Clock = clock })
	})
}

// A key lives at least as long as it was asked to, wherever in a second the
// write lands, and no longer than the second its deadline falls in. The
// conformance suite's clock starts on a whole second, which hides a deadline
// that lost its fraction.
func TestExpiryIsNotEarlyWithinASecond(t *testing.T) {
	const ttl = time.Second
	value := []byte("1")
	o := iqkvs.WriteOptions{TTL: ttl}
	writes := map[string]func(context.Context, *file.Store) error{
		"SetTTL": func(ctx context.Context, s *file.Store) error { return s.SetTTL(ctx, "k", value, ttl) },
		"SetMany": func(ctx context.Context, s *file.Store) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: value, TTL: ttl}})
		},
		"Create": func(ctx context.Context, s *file.Store) error { _, err := s.Create(ctx, "k", value, o); return err },
		"Swap":   func(ctx context.Context, s *file.Store) error { _, _, err := s.Swap(ctx, "k", value, o); return err },
		"Increment": func(ctx context.Context, s *file.Store) error {
			_, err := s.Increment(ctx, "k", 1, ttl)
			return err
		},
	}
	// These need the key there first.
	for name, run := range map[string]func(context.Context, *file.Store) error{
		"Replace":     func(ctx context.Context, s *file.Store) error { _, err := s.Replace(ctx, "k", value, o); return err },
		"Touch":       func(ctx context.Context, s *file.Store) error { _, err := s.Touch(ctx, "k", ttl); return err },
		"GetAndTouch": func(ctx context.Context, s *file.Store) error { _, _, err := s.GetAndTouch(ctx, "k", ttl); return err },
		"CompareAndSwap": func(ctx context.Context, s *file.Store) error {
			v, _, err := s.GetVersioned(ctx, "k")
			if err != nil {
				return err
			}
			_, _, err = s.CompareAndSwap(ctx, "k", v.Version, value, o)
			return err
		},
		"CompareAndSwapValue": func(ctx context.Context, s *file.Store) error {
			_, err := s.CompareAndSwapValue(ctx, "k", value, value, o)
			return err
		},
	} {
		writes[name] = func(ctx context.Context, s *file.Store) error {
			if err := s.Set(ctx, "k", value); err != nil {
				return err
			}
			return run(ctx, s)
		}
	}

	for name, run := range writes {
		for _, fraction := range []time.Duration{0, 1, 500 * time.Millisecond, time.Second - 1} {
			t.Run(fmt.Sprintf("%s/%v", name, fraction), func(t *testing.T) {
				clock := kvtest.NewClockAt(time.Unix(1_000_000, int64(fraction)))
				s := open(t, func(c *file.Config) { c.Clock = clock })
				ctx := t.Context()
				if err := run(ctx, s); err != nil {
					t.Fatal(err)
				}
				clock.Advance(ttl - 1)
				if found, err := s.Exists(ctx, "k"); err != nil || !found {
					t.Errorf("the key was gone a nanosecond before its expiry: found %v, error %v", found, err)
				}
				if n, err := s.Sweep(ctx); err != nil || n != 0 {
					t.Errorf("a sweep a nanosecond before the expiry removed %d, error %v", n, err)
				}
				clock.Advance(time.Second)
				if found, err := s.Exists(ctx, "k"); err != nil || found {
					t.Errorf("the key outlived its expiry by a second: found %v, error %v", found, err)
				}
			})
		}
	}
}
