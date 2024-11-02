package legacy_test

import (
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs/legacy"
	"github.com/iqhive/iqkvs/memory"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// FuzzLegacyAdapter compares Adapt over a store from this repository with the
// incumbent's own semantics, reimplemented in incumbent_test.go from the
// incumbent's source with a citation per behaviour.
//
// The comparison is over what the register says is preserved, and not over what
// it says is not: a miss is compared as "was this a miss", because the error
// that carries the answer is deliberately a different one; a scan is compared
// as a set, because neither implementation promises an order. Comparing the
// parts the register says differ would fail on purpose and comparing only the
// parts that agree by construction would prove nothing, so the register and
// this function have to say the same thing, and a row added to one without the
// other shows up here.
func FuzzLegacyAdapter(f *testing.F) {
	// The seeds are the incumbent's own test programs, encoded: a save and a
	// load, a counter from absent, the value-that-is-a-counter case, a prefix
	// scan over two keys, and an expiry on a key that is not there.
	f.Add([]byte{opSave, 0, 0, opLoad, 0, 0})
	f.Add([]byte{opIncr, 1, 0, opIncr, 1, 0, opDecr, 1, 0})
	f.Add([]byte{opSave, 0, 1, opIncr, 0, 0})
	f.Add([]byte{opSave, 0, 0, opSave, 2, 0, opScan, 0, 0})
	f.Add([]byte{opExpire, 3, 0, opExists, 3, 0})
	f.Add([]byte{opSave, 0, 3, opLoad, 0, 0, opDelete, 0, 0, opLoad, 0, 0})

	f.Fuzz(runAdapterProgram)
}

// Each program owns its store. Expiry can start background goroutines,
// and a fuzz worker reuses its process for many programs, so every
// return path must close the store to keep resources bounded.
func runAdapterProgram(t *testing.T, program []byte) {
	store := memory.NewBalanced(memory.Config{})
	defer func() {
		if err := store.Close(); err != nil {
			t.Errorf("closing the store: %v", err)
		}
	}()
	adapted := legacy.Adapt(store)
	incumbent := newIncumbentMemory(nil)

	for i := 0; i+2 < len(program); i += 3 {
		op := program[i] % opCount
		key := fuzzKeys[int(program[i+1])%len(fuzzKeys)]
		value := fuzzValues[int(program[i+2])%len(fuzzValues)]
		step := fmt.Sprintf("step %d, op %d", i/3, op)

		switch op {
		case opSave:
			if err := adapted.StorageSave(key, []byte(value)); err != nil {
				t.Fatalf("%s: the adapter refused a save: %v", step, err)
			}
			if err := incumbent.StorageSave(key, []byte(value)); err != nil {
				t.Fatalf("%s: the incumbent refused a save: %v", step, err)
			}

		case opLoad:
			gotValue, gotErr := adapted.StorageLoad(key)
			wantValue, wantErr := incumbent.StorageLoad(key)
			gotMiss := gotErr != nil && legacy.IsIncumbentMiss(gotErr)
			wantMiss := legacy.IsIncumbentMiss(wantErr)
			if gotMiss != wantMiss {
				t.Fatalf("%s: miss disagreement: adapter %v, incumbent %v", step, gotErr, wantErr)
			}
			if wantMiss {
				continue
			}
			if (gotErr == nil) != (wantErr == nil) {
				t.Fatalf("%s: error disagreement: adapter %v, incumbent %v", step, gotErr, wantErr)
			}
			if gotErr == nil && string(gotValue) != string(wantValue) {
				t.Fatalf("%s: value disagreement: %d bytes against %d",
					step, len(gotValue), len(wantValue))
			}

		case opExists:
			gotFound, gotErr := adapted.StorageExists(key)
			wantFound, wantErr := incumbent.StorageExists(key)
			if gotErr != nil || wantErr != nil {
				t.Fatalf("%s: an existence check failed: adapter %v, incumbent %v", step, gotErr, wantErr)
			}
			if gotFound != wantFound {
				t.Fatalf("%s: existence disagreement: adapter %v, incumbent %v", step, gotFound, wantFound)
			}

		case opDelete:
			if err := adapted.StorageDelete(key); err != nil {
				t.Fatalf("%s: the adapter refused a delete: %v", step, err)
			}
			if err := incumbent.StorageDelete(key); err != nil {
				t.Fatalf("%s: the incumbent refused a delete: %v", step, err)
			}

		case opIncr, opDecr:
			var gotN, wantN int
			var gotErr, wantErr error
			switch op {
			case opIncr:
				gotN, gotErr = adapted.StorageIncr(key)
				wantN, wantErr = incumbent.StorageIncr(key)
			default:
				gotN, gotErr = adapted.StorageDecr(key)
				wantN, wantErr = incumbent.StorageDecr(key)
			}
			if (gotErr == nil) != (wantErr == nil) {
				t.Fatalf("%s: counter error disagreement: adapter %v, incumbent %v", step, gotErr, wantErr)
			}
			if gotErr == nil && gotN != wantN {
				t.Fatalf("%s: counter disagreement: adapter %d, incumbent %d", step, gotN, wantN)
			}

		case opScan:
			gotKeys, gotErr := adapted.StoragePrefixScan(key)
			wantKeys, wantErr := incumbent.StoragePrefixScan(key)
			if gotErr != nil || wantErr != nil {
				t.Fatalf("%s: a scan failed: adapter %v, incumbent %v", step, gotErr, wantErr)
			}
			slices.Sort(gotKeys)
			slices.Sort(wantKeys)
			if !slices.Equal(gotKeys, wantKeys) {
				t.Fatalf("%s: scan disagreement for a prefix of %d bytes: %v against %v",
					step, len(key), gotKeys, wantKeys)
			}

		case opExpire:
			// A positive number of seconds, long enough that nothing
			// expires during the run: what is compared here is whether an
			// expiry on this key succeeded, not when it fires.
			gotErr := adapted.StorageExpire(key, 3600)
			wantErr := incumbent.StorageExpire(key, 3600)
			gotMiss := gotErr != nil && legacy.IsIncumbentMiss(gotErr)
			wantMiss := legacy.IsIncumbentMiss(wantErr)
			if gotMiss != wantMiss {
				t.Fatalf("%s: expiry miss disagreement: adapter %v, incumbent %v", step, gotErr, wantErr)
			}
			if !gotMiss && (gotErr != nil || wantErr != nil) {
				t.Fatalf("%s: an expiry failed: adapter %v, incumbent %v", step, gotErr, wantErr)
			}
		}
	}
}

// The operations the differential program is written in.
const (
	opSave = iota
	opLoad
	opExists
	opDelete
	opIncr
	opDecr
	opScan
	opExpire
	opCount
)

// fuzzKeys and fuzzValues are small on purpose: the interesting behaviour is in
// the sequences, and a key space of four makes collisions common rather than
// rare. The keys include a prefix of another and one containing a glob
// metacharacter, which is the difference between the two prefix scans.
var (
	fuzzKeys   = []string{"k", "kk", "k[a]", "absent"}
	fuzzValues = []string{"12345", "0", "not a number", ""}
)

// FuzzRedisLocation holds the location parser to three things at once: where
// the incumbent read a location correctly, it agrees with a transcription of
// the incumbent's four lines; a "tls://" location is read as the same location
// without the prefix, with TLS on; and no rendering of what it produces
// contains the password.
//
// The transcription is the differential arm. Writing it from the incumbent's
// source rather than from ParseRedisLocation is what makes the agreement worth
// anything, and it is short enough to check by eye against storage_redis.go
// lines 28 to 43. It is compared only where the incumbent was right: where its
// TLS is what the scheme asked for, its address has a colon for a port, and
// the host before the colon is not empty. Everywhere else the register says
// the result differs (Q-13, Q-24), and the other two properties say how.
func FuzzRedisLocation(f *testing.F) {
	for _, seed := range []string{
		"tls://host:6379/s3cr3t",
		"host:6379/s3cr3t",
		"tls://host",
		"tls://host/s3cr3t",
		"host",
		"tls://host:6379/pa@ss",
		"tls://host:6379/pa/ss",
		"",
		"/",
		"//",
		"tls://",
		"tls:///s3cr3t",
		"tls://:6379/s3cr3t",
		"tls://tls://host",
		":",
		":6379/s3cr3t",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, location string) {
		got, err := legacy.ParseRedisLocation(location)
		assertRendersWithoutThePassword(t, got, err)

		rest, scheme := strings.CutPrefix(location, "tls://")
		switch {
		case err != nil:
			if !errors.Is(err, legacy.ErrNoHost) {
				t.Fatal("a location was refused with something other than ErrNoHost")
			}
			if got != (legacy.RedisLocation{}) {
				t.Fatal("a refused location came back with values to dial")
			}
		default:
			if got.UseTLS != scheme {
				t.Fatalf("UseTLS is %v for a location whose tls:// prefix is %v", got.UseTLS, scheme)
			}
			if !strings.Contains(got.Address, ":") || strings.HasPrefix(got.Address, ":") {
				t.Fatalf("an accepted address of %d bytes lacks a host or a port", len(got.Address))
			}
		}

		// Q-13: what follows the prefix is read as a location without one.
		// A second prefix would be removed again by the call below, so that
		// input is left to the other two properties.
		if scheme && !strings.HasPrefix(rest, "tls://") {
			plain, plainErr := legacy.ParseRedisLocation(rest)
			if (err == nil) != (plainErr == nil) {
				t.Fatalf("the tls:// prefix changed whether a location is refused: %v against %v", err == nil, plainErr == nil)
			}
			if got.Address != plain.Address {
				t.Fatalf("the tls:// prefix changed the address: %d bytes against %d", len(got.Address), len(plain.Address))
			}
			if got.Password != plain.Password {
				t.Fatalf("the tls:// prefix changed the password: %d bytes against %d", len(got.Password), len(plain.Password))
			}
		}

		wantAddress, wantPassword, wantTLS := incumbentParseRedisLocation(location)
		switch {
		case wantTLS != scheme, !strings.Contains(wantAddress, ":"):
			// Q-13: the incumbent dropped TLS or the port here.
			return
		case strings.HasPrefix(wantAddress, ":"):
			// Q-24: the incumbent dialled an empty host.
			if !errors.Is(err, legacy.ErrNoHost) {
				t.Fatal("a location with no host was not refused")
			}
			return
		}
		if err != nil {
			t.Fatal("a location the incumbent read correctly was refused")
		}
		if got.Address != wantAddress {
			t.Fatalf("address disagreement: %d bytes against %d", len(got.Address), len(wantAddress))
		}
		if got.Password != wantPassword {
			t.Fatalf("password disagreement: %d bytes against %d", len(got.Password), len(wantPassword))
		}
		if got.UseTLS != wantTLS {
			t.Fatalf("TLS disagreement: %v against %v", got.UseTLS, wantTLS)
		}
	})
}

// incumbentParseRedisLocation is NewKVSRedis' parsing, transcribed from the
// incumbent's storage_redis.go:
//
//	:28-32  the password is everything after the last "/" at a positive index
//	:34-36  a location with no ":" gets ":6379"
//	:40-43  a location with the "tls://" prefix loses it and gets TLS
//
// in that order, which is the order that makes "tls://host" dial without TLS
// and "tls://host/pw" dial with no port. ParseRedisLocation does not share
// those two defects (Q-13), and FuzzRedisLocation compares the two only where
// neither fires.
//
// The one edit from the source is on the next line: the incumbent writes
// `var authPassword = ""` and the formatter this repository runs rewrites it to
// a short declaration. Nothing else is changed, including the redundant
// LastIndex calls and the Sprintf that appends the port.
func incumbentParseRedisLocation(redisloc string) (address, password string, useTLS bool) {
	authPassword := ""
	if strings.LastIndex(redisloc, "/") > 0 {
		authPassword = redisloc[strings.LastIndex(redisloc, "/")+1:]
		redisloc = redisloc[:strings.LastIndex(redisloc, "/")]
	}

	if !strings.Contains(redisloc, ":") {
		redisloc = redisloc + ":6379"
	}

	if strings.HasPrefix(redisloc, "tls://") {
		redisloc = redisloc[strings.Index(redisloc, "tls://")+6:]
		useTLS = true
	}

	return redisloc, authPassword, useTLS
}

// Repeated programs must release their stores. An expiry can start
// background goroutines even for an absent key, so replaying one input
// cannot detect resource accumulation across a worker's lifetime.
func TestFuzzLegacyAdapterClosesEveryStore(t *testing.T) {
	programs := [][]byte{
		// An expiry on a key that is there, and one on a key that is not,
		// which starts the store's goroutines just the same.
		{opSave, 0, 0, opExpire, 0, 0, opLoad, 0, 0},
		{opExpire, 3, 0, opExists, 3, 0},
		// Scan-only programs exercise the path without expiry workers.
		[]byte("&00&00>00&00"),
	}
	const runs = 300
	// A goroutine that Close has stopped may still be counted for a moment
	// after Close returns, and the runtime and the testing package have a few
	// of their own that come and go; neither is a store left running.
	const slack = 8

	before := runtime.NumGoroutine()
	for i := range runs {
		runAdapterProgram(t, programs[i%len(programs)])
	}

	left := runtime.NumGoroutine() - before
	for deadline := time.Now().Add(5 * time.Second); left > slack && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
		left = runtime.NumGoroutine() - before
	}
	if left > slack {
		t.Fatalf("%d programs left %d goroutines running: the body is not closing the store it opens", runs, left)
	}
}
