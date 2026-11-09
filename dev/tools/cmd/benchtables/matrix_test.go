package main

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// TestTheMatrixRendersFromWhatIsCommitted runs the whole path the check runs,
// so that a snapshot somebody deleted or a spec naming a store nobody builds is
// a failure here rather than a surprise in `go run ./dev/tools/cmd/benchtables --check`.
func TestTheMatrixRendersFromWhatIsCommitted(t *testing.T) {
	t.Chdir(repoRoot)
	out, err := renderMatrix()
	if err != nil {
		t.Fatalf("the committed matrix should render: %v", err)
	}
	if strings.Contains(out, "is `[target]` until") {
		t.Fatalf("the matrix should be generated from descriptors rather than standing in for them, got:\n%s", out)
	}
	for _, want := range []string{"| Capability |", "Retention / Durability", "opened when this table is generated"} {
		if !strings.Contains(out, want) {
			t.Fatalf("the rendered matrix should contain %q, got:\n%s", want, out)
		}
	}
}

// Round trips must retain capture provenance and descriptor fields.
func TestASnapshotIsReadBackAsItWasWritten(t *testing.T) {
	t.Chdir(t.TempDir())
	want := snapshotForTest("example")
	if _, err := writeSnapshot(want); err != nil {
		t.Fatal(err)
	}
	keys, err := snapshotKeys()
	if err != nil || len(keys) != 1 || keys[0] != "example" {
		t.Fatalf("snapshot keys=%v, error=%v", keys, err)
	}
	got, err := loadSnapshot("example")
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot=%+v, error=%v; want %+v", got, err, want)
	}
}

// Standalone snapshots exercise serialization without claiming a backend capture.
func snapshotForTest(key string) snapshot {
	return snapshot{
		Schema: snapshotSchema, Key: key, Heading: key,
		Image:      "example.test/backend@sha256:" + strings.Repeat("0", 64),
		CapturedAt: "2000-01-01T00:00:00Z", SourceCommit: strings.Repeat("a", 40),
		Descriptor: descriptorDoc{Driver: "example", Probed: true, Capabilities: map[string]string{"exists": "native"}},
	}
}

// descriptorChanges lists what differs between a committed description and a
// live one, field by field.
//
// The whole of two descriptors printed side by side is several screens of
// identical prose with one word changed in it, and a failure nobody can read
// is a failure somebody re-runs rather than fixes.
func descriptorChanges(committed, live descriptorDoc) []string {
	var out []string
	for name, want := range committed.Capabilities {
		switch got, ok := live.Capabilities[name]; {
		case !ok:
			out = append(out, fmt.Sprintf("the capability %s is gone, and was %s", name, want))
		default:
			if got != want {
				out = append(out, fmt.Sprintf("the capability %s is now %s, and was %s", name, got, want))
			}
		}
	}
	for name, got := range live.Capabilities {
		if _, ok := committed.Capabilities[name]; !ok {
			out = append(out, fmt.Sprintf("the capability %s is new, at %s", name, got))
		}
	}
	sort.Strings(out)

	wantValue, gotValue := reflect.ValueOf(committed), reflect.ValueOf(live)
	for i := range wantValue.NumField() {
		field := wantValue.Type().Field(i)
		if field.Name == "Capabilities" {
			continue
		}
		if !reflect.DeepEqual(wantValue.Field(i).Interface(), gotValue.Field(i).Interface()) {
			out = append(out, fmt.Sprintf("%s is now %v, and was %v", field.Name, gotValue.Field(i), wantValue.Field(i)))
		}
	}
	return out
}

// TestCapturingIsRefusedWithoutAnAddress is the failure a person meets when
// they run the capture with nothing started, and it should tell them what to
// start rather than dial something arbitrary.
func TestCapturingIsRefusedWithoutAnAddress(t *testing.T) {
	for _, d := range remoteDrivers() {
		t.Setenv(d.AddressFrom, "")
		switch _, err := addresses(d); {
		case err != nil:
			if !strings.Contains(err.Error(), d.AddressFrom) {
				t.Errorf("the refusal should name the variable that is missing, got %v", err)
			}
		default:
			t.Errorf("capturing %s with no address should be refused", d.Key)
		}
	}
}

// TestTheRedisAddressPicksTheNamedServer is what keeps a capture from
// describing whichever server a list happened to begin with. The integration
// stack publishes four Redis servers under one variable, and a descriptor
// captured against Valkey under Redis's name would be a column about a
// different product.
func TestTheRedisAddressPicksTheNamedServer(t *testing.T) {
	for _, d := range remoteDrivers() {
		if d.Server == "" {
			continue
		}
		t.Setenv(d.AddressFrom, "redis7=127.0.0.1:1,"+d.Server+"=127.0.0.1:2,valkey9=127.0.0.1:3")
		got, err := addresses(d)
		if err != nil {
			t.Fatalf("a list naming %s should resolve: %v", d.Server, err)
		}
		if fmt.Sprint(got) != "[127.0.0.1:2]" {
			t.Errorf("capturing %s should take the address named %s, got %v", d.Key, d.Server, got)
		}
		t.Setenv(d.AddressFrom, "redis7=127.0.0.1:1")
		if _, err := addresses(d); err == nil {
			t.Errorf("a list without %s should be refused rather than captured from another server", d.Server)
		}
	}
}

// TestTheCommittedSnapshotIsWhatTheBackendSaysToday is the check the committed
// snapshots exist in place of, and the only thing that can decide they are
// still true.
//
// Everything else about the matrix is decided without a backend, which is what
// makes it checkable on every commit and is exactly why nothing else can
// notice that a driver has changed what it says about itself since the day it
// was captured. This opens each driver again, against the stack the snapshot
// names, and compares the description with the one on disk. It skips without
// that stack, so a run without those services skips this comparison and a run against
// the containers decides all of it.
//
// The provenance is not compared: the date differs by construction on every
// run. What is compared is every field of the descriptor that the matrix draws
// a cell from.
func TestTheCommittedSnapshotIsWhatTheBackendSaysToday(t *testing.T) {
	if os.Getenv("IQKVS_IT") == "" {
		t.Skip("set IQKVS_IT and start dev/integration/compose.yml to decide whether the committed descriptors are still true")
	}
	t.Chdir(repoRoot)

	for _, d := range remoteDrivers() {
		t.Run(d.Key, func(t *testing.T) {
			snap, err := loadSnapshot(d.Key)
			if os.IsNotExist(err) {
				t.Skip("no retained capture to compare")
			}
			if err != nil {
				t.Fatalf("the committed snapshot should be readable: %v", err)
			}
			addrs, err := addresses(d)
			if err != nil {
				t.Skipf("no address for this backend: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), captureTimeout)
			defer cancel()
			store, closeStore, err := d.Open(ctx, addrs)
			if err != nil {
				t.Fatalf("opening %s against the stack: %v", d.Key, err)
			}
			describer, ok := store.(interface{ Descriptor() iqkvs.Descriptor })
			if !ok {
				t.Fatalf("the store %s opened publishes no descriptor", d.Key)
			}
			live, optional := describe(describer.Descriptor()), optionalReads(store)
			if cerr := closeStore(); cerr != nil {
				t.Errorf("closing the store: %v", cerr)
			}

			if changes := descriptorChanges(snap.Descriptor, live); len(changes) > 0 {
				t.Errorf("%s now describes itself differently from the committed snapshot, so the capability matrix is out of date; "+
					"re-run 'go run ./dev/tools/cmd/benchtables --capture' and regenerate:\n  %s",
					d.Key, strings.Join(changes, "\n  "))
			}
			if optional != snap.Optional {
				t.Errorf("%s now performs a different set of the optional reads: committed %+v, today %+v", d.Key, snap.Optional, optional)
			}
		})
	}
}
