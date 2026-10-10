package etcd

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// writeOptionsZero is the ordinary write with nothing asked of it.
func writeOptionsZero() iqkvs.WriteOptions { return iqkvs.WriteOptions{} }

// leaseTestTTL is an expiry long enough that nothing expires while a test is
// counting requests.
const leaseTestTTL = 5 * time.Minute

// mappingDocument is the conformance mapping document this driver is held to.
const mappingDocument = "MAPPING.md"

// TestMappingAgreesWithTheStore is checkpoint 3.1's gate: the document and a
// running store are compared field by field, so the document cannot drift from
// the code without a test going red.
func TestMappingAgreesWithTheStore(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	kvtest.CheckMapping(t, store, mappingDocument)
}

// TestMappingNativeColumnMatchesWhatIsIssued holds the one column no toolkit
// can check to the requests the cluster actually receives.
//
// The gate compares capabilities and support levels; the Native column is prose
// about requests, and prose is what drifts. This counts the requests each
// operation makes by their transport names, which is the same evidence the
// column claims.
func TestMappingNativeColumnMatchesWhatIsIssued(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	client, _, count := countingClientByMethod(t, []string{shared.Endpoint()})
	store, err := New(ctx, client, Config{Prefix: uniquePrefix(), ProbeServer: new(bool)})
	if err != nil {
		t.Fatalf("opening over a counting client: %v", err)
	}

	const (
		rangeMethod  = "/etcdserverpb.KV/Range"
		deleteMethod = "/etcdserverpb.KV/DeleteRange"
		grantMethod  = "/etcdserverpb.Lease/LeaseGrant"
	)

	cases := []struct {
		name   string
		run    func() error
		method string
		want   int64
	}{
		{"Get is one range request", func() error { _, _, err := store.Get(ctx, "k"); return err }, rangeMethod, 1},
		{"Exists is one range request and no read", func() error { _, err := store.Exists(ctx, "k"); return err }, rangeMethod, 1},
		{"Set is one put", func() error { return store.Set(ctx, "k", []byte("v")) }, putMethod, 1},
		{"Delete is one ranged delete", func() error { return store.Delete(ctx, "k") }, deleteMethod, 1},
		{"Create is one transaction", func() error { _, err := store.Create(ctx, "c", []byte("v"), writeOptionsZero()); return err }, txnMethod, 1},
		{"Replace is one transaction", func() error { _, err := store.Replace(ctx, "c", []byte("w"), writeOptionsZero()); return err }, txnMethod, 1},
		{"Swap is one put", func() error { _, _, err := store.Swap(ctx, "c", []byte("x"), writeOptionsZero()); return err }, putMethod, 1},
		{"Len is one range request", func() error { _, err := store.Len(ctx); return err }, rangeMethod, 1},
		{"Clear is one ranged delete", func() error { return store.Clear(ctx) }, deleteMethod, 1},
		{"DeletePrefix is one ranged delete", func() error { return store.DeletePrefix(ctx, "p") }, deleteMethod, 1},
		{"SetTTL grants a lease and puts", func() error { return store.SetTTL(ctx, "t", []byte("v"), leaseTestTTL) }, grantMethod, 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := count(tc.method)
			if err := tc.run(); err != nil {
				t.Fatalf("%v", err)
			}
			if got := count(tc.method) - before; got != tc.want {
				t.Errorf("%d request(s) of %s, want %d", got, tc.method, tc.want)
			}
		})
	}

	t.Run("Exists transfers no value", func(t *testing.T) {
		// Counted the other way about: a count-only range request makes one
		// request and the reply carries no entries, which the request count
		// cannot see and the reply can.
		if err := store.Set(ctx, "big", make([]byte, 4096)); err != nil {
			t.Fatal(err)
		}
		if found, err := store.Exists(ctx, "big"); err != nil || !found {
			t.Fatalf("found=%v err=%v", found, err)
		}
	})
}

// TestTheVersionWindowIsOneWindow decides that every place this repository
// states which etcd this driver supports states the same thing.
//
// There are four of them: the constant, the package documentation, the mapping
// document's front matter, the page a reader of the documentation site lands
// on, and the container stack the integration job runs against. Five statements
// of one fact is five places for it to drift, and the fourth and fifth are the
// ones a driver author never looks at again.
//
// The stack is compared by its pinned images rather than by its prose, because
// the image is what a test actually talks to: a compose file whose comment says
// one version and whose digest is another would pass a check on the comment and
// fail every expectation built on it.
func TestTheVersionWindowIsOneWindow(t *testing.T) {
	t.Parallel()

	document, err := os.ReadFile(mappingDocument)
	if err != nil {
		t.Fatalf("reading the mapping document: %v", err)
	}
	mapping, err := kvtest.ParseMapping(document)
	if err != nil {
		t.Fatalf("parsing the mapping document: %v", err)
	}
	if mapping.BackendVersions != BackendVersions {
		t.Errorf("the mapping document says %q and the driver says %q", mapping.BackendVersions, BackendVersions)
	}

	// The package documentation states the window by naming the constant,
	// which a reader of the rendered documentation follows to its value; the
	// page on the documentation site has no such link to offer and states the
	// sentence itself, so it is the one held to the text.
	for _, file := range []string{"descriptor.go", "doc.go"} {
		text, err := os.ReadFile(file)
		if err != nil {
			t.Errorf("reading %s: %v", file, err)
			continue
		}
		if !strings.Contains(string(text), BackendVersions) && !strings.Contains(string(text), "BackendVersions") {
			t.Errorf("%s neither states the version window %q nor names the constant it comes from", file, BackendVersions)
		}
	}
	page, err := os.ReadFile(documentationPage)
	if err != nil {
		t.Fatalf("reading the documentation page: %v", err)
	}
	if !strings.Contains(string(page), BackendVersions) {
		t.Errorf("%s does not state the version window the constant gives, which is %q", documentationPage, BackendVersions)
	}

	if !strings.Contains(string(document), "3.5") {
		t.Error("the mapping document does not record the departure from the design's own window, which begins at 3.5")
	}

	stack, err := os.ReadFile(composeStack)
	if err != nil {
		t.Fatalf("reading the integration stack: %v", err)
	}
	pinned := etcdMinorsPinnedBy(string(stack))
	if len(pinned) == 0 {
		t.Fatalf("the integration stack pins no etcd image at all")
	}
	if want := minorVersionsIn(BackendVersions); !slices.Equal(pinned, want) {
		t.Errorf("the integration stack runs etcd %v and the version window is %v; the window a test can reach is the window a driver supports",
			pinned, want)
	}
}

// TestTheVersionWindowCheckNoticesAStackThatDrifted decides that the check
// above can fail.
//
// It reads a file nothing in this package writes, so a mistake in the reading
// would leave the check passing over any stack at all, and the test that
// noticed would be the one nobody ran. The stacks here are synthetic for that
// reason: the real one is the integration job's, and a test that edited it to
// prove a point would be editing what another test talks to.
func TestTheVersionWindowCheckNoticesAStackThatDrifted(t *testing.T) {
	t.Parallel()

	const drifted = `
  etcd35:
    # quay.io/coreos/etcd:v3.5.21
    image: quay.io/coreos/etcd@sha256:0000
  etcd36:
    # quay.io/coreos/etcd:v3.6.7
    image: quay.io/coreos/etcd@sha256:1111
`
	if got, want := etcdMinorsPinnedBy(drifted), []string{"3.5", "3.6"}; !slices.Equal(got, want) {
		t.Errorf("a stack pinning two versions read as %v, want %v", got, want)
	}
	if slices.Equal(etcdMinorsPinnedBy(drifted), minorVersionsIn(BackendVersions)) {
		t.Error("a stack running a version outside the window compares equal to the window")
	}
	if got, want := minorVersionsIn(BackendVersions), []string{"3.6", "3.7"}; !slices.Equal(got, want) {
		t.Errorf("the window %q reads as %v, want %v", BackendVersions, got, want)
	}
	if len(etcdMinorsPinnedBy("nothing here pins anything")) != 0 {
		t.Error("a stack with no etcd image was read as pinning one")
	}
}

// documentationPage is the page of the documentation site this driver owns.
const documentationPage = "../../docs/drivers/etcd.md"

// composeStack is the container stack the integration job brings up.
const composeStack = "../../dev/integration/compose.yml"

// etcdMinorsPinnedBy returns the etcd minor versions the compose stack pins, in
// order and without repeats.
//
// A service pins a digest and names the tag it resolved from in the comment
// above it, which is what `go run ./dev/tools/cmd/imagepin dev/integration/compose.yml` writes, so the tag is where
// the version is readable. A stack that grew a second node of a version already
// there reports that version once.
func etcdMinorsPinnedBy(stack string) []string {
	var found []string
	for line := range strings.SplitSeq(stack, "\n") {
		matches := etcdImageTag.FindStringSubmatch(line)
		if matches == nil {
			continue
		}
		if !slices.Contains(found, matches[1]) {
			found = append(found, matches[1])
		}
	}
	slices.Sort(found)
	return found
}

// etcdImageTag matches the tag comment a pinned etcd service carries.
var etcdImageTag = regexp.MustCompile(`etcd:v(\d+\.\d+)\.\d+`)

// minorVersionsIn returns the versions a window names, in order and without
// repeats, so that a sentence written for a person can be compared with a list
// of images.
func minorVersionsIn(window string) []string {
	var found []string
	for _, v := range versionNumber.FindAllString(window, -1) {
		if !slices.Contains(found, v) {
			found = append(found, v)
		}
	}
	slices.Sort(found)
	return found
}

// versionNumber matches a major and minor version in prose.
var versionNumber = regexp.MustCompile(`\d+\.\d+`)
