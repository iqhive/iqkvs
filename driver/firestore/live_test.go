package firestore_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	vkit "cloud.google.com/go/firestore/apiv1"
	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/firestore"
	"github.com/iqhive/iqkvs/kvtest"
)

// The variables that point the live tests at a real Firestore database. All
// three must be set: the tests never run by default, never pick a project or a
// database of their own, and fail rather than skip when the run is asked for
// and the other two are missing.
const (
	liveVar         = "IQKVS_FIRESTORE_LIVE"
	liveProjectVar  = "IQKVS_FIRESTORE_LIVE_PROJECT"
	liveDatabaseVar = "IQKVS_FIRESTORE_LIVE_DATABASE"
)

// live is one run's target: a project and an existing Native-mode database,
// and a top-level collection no other run uses. Every store the run opens is a
// collection nested under the document run/ of that collection, so that the
// whole run is one tree, deleted when the run ends.
type live struct {
	project, database, root string
	client                  *vkit.Client
	stores                  int
	mu                      sync.Mutex
}

var (
	liveOnce   sync.Once
	liveTarget *live
	liveErr    error
)

// liveTest returns the run's target, or skips when the live run is not asked
// for. It registers the run's cleanup on the first test that asks, so the
// tree is deleted, and checked to be gone, when that test ends.
func liveTest(t *testing.T) *live {
	t.Helper()
	if os.Getenv(liveVar) != "1" {
		t.Skipf("set %s=1, %s and %s to run against a real Firestore database", liveVar, liveProjectVar, liveDatabaseVar)
	}
	project, database := os.Getenv(liveProjectVar), os.Getenv(liveDatabaseVar)
	if project == "" || database == "" {
		t.Fatalf("%s is set; %s and %s must name the project and the existing database to run against", liveVar, liveProjectVar, liveDatabaseVar)
	}
	if err := liveTimeRemaining(t.Deadline()); err != nil {
		t.Fatal(err)
	}
	liveOnce.Do(func() {
		// The quota project is the project under test, so that
		// application-default credentials whose own quota project is another
		// still bill this run where it runs.
		c, err := vkit.NewClient(context.Background(), option.WithQuotaProject(project))
		if err != nil {
			liveErr = err
			return
		}
		liveTarget = &live{
			project: project, database: database, client: c,
			root: "iqkvs-live-" + strconv.FormatInt(time.Now().Unix(), 36) + "-" + randomHex(4),
		}
	})
	if liveErr != nil {
		t.Fatalf("building a Firestore client for the live run: %v", liveErr)
	}
	return liveTarget
}

// liveRunNeeds is the time a live run is given before it writes anything. A
// whole run against production has taken about a quarter of an hour, and go
// test's default timeout is ten minutes; when the timeout fires the testing
// package panics and exits without running a single cleanup, which would
// leave the run's collection in the database. So a run whose binary has less
// than this left fails before its first write, and the command in
// docs/drivers/firestore.md passes -timeout 120m.
const liveRunNeeds = 60 * time.Minute

// liveTimeRemaining refuses a live run that may not finish before go test's
// timeout, given the test binary's deadline as t.Deadline reports it.
func liveTimeRemaining(deadline time.Time, ok bool) error {
	if !ok {
		return nil
	}
	if left := time.Until(deadline); left < liveRunNeeds {
		return fmt.Errorf("the live run needs about %v and this test binary's timeout leaves %v, after which go test exits "+
			"without deleting what the run wrote; pass -timeout 120m, or -timeout 0", liveRunNeeds, left.Round(time.Second))
	}
	return nil
}

// databaseName is projects/P/databases/D.
func (l *live) databaseName() string { return "projects/" + l.project + "/databases/" + l.database }

// documents is the database's documents root.
func (l *live) documents() string { return l.databaseName() + "/documents" }

// outgoing adds the resource-prefix header the driver sends.
func (l *live) outgoing(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "google-cloud-resource-prefix", l.databaseName())
}

// config is a configuration for a fresh nested collection of the run.
func (l *live) config() firestore.Config {
	l.mu.Lock()
	l.stores++
	n := l.stores
	l.mu.Unlock()
	return firestore.Config{
		ProjectID: l.project, DatabaseID: l.database,
		Collection:    fmt.Sprintf("%s/run/s%d", l.root, n),
		ClientOptions: []option.ClientOption{option.WithQuotaProject(l.project)},
		OpenTimeout:   time.Minute,
	}
}

// open opens a store over a fresh nested collection, closed when the test
// ends.
func (l *live) open(t testing.TB, adjust ...func(*firestore.Config)) *firestore.Store {
	t.Helper()
	cfg := l.config()
	for _, fn := range adjust {
		fn(&cfg)
	}
	s, err := firestore.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open against the live database: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// cleanup deletes every document of the run, at any depth, and then checks
// that the run's collection holds nothing, a missing document with
// subcollections included.
func (l *live) cleanup(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	deleted, err := l.deleteCollection(ctx, l.documents(), l.root)
	if err != nil {
		t.Errorf("deleting the live run's collection: %v", err)
		return
	}
	left, err := l.listed(ctx, l.documents(), l.root)
	switch {
	case err != nil:
		t.Errorf("checking the live run's collection is gone: %v", err)
	case left != 0:
		t.Errorf("the live run's collection still lists %d documents after its cleanup", left)
	default:
		t.Logf("live cleanup: deleted %d documents; the run's collection lists none", deleted)
	}
}

// listed counts the documents a collection lists, missing ones that have
// subcollections included.
func (l *live) listed(ctx context.Context, parent, id string) (int, error) {
	it := l.client.ListDocuments(l.outgoing(ctx), &pb.ListDocumentsRequest{
		Parent: parent, CollectionId: id, ShowMissing: true, Mask: &pb.DocumentMask{},
	})
	n := 0
	for {
		_, err := it.Next()
		if errors.Is(err, iterator.Done) {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		n++
	}
}

// deleteCollection deletes every document of the collection id under parent,
// and everything under each, and returns how many documents it deleted.
func (l *live) deleteCollection(ctx context.Context, parent, id string) (int, error) {
	it := l.client.ListDocuments(l.outgoing(ctx), &pb.ListDocumentsRequest{
		Parent: parent, CollectionId: id, ShowMissing: true, Mask: &pb.DocumentMask{},
	})
	var names []string
	for {
		d, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return 0, err
		}
		names = append(names, d.GetName())
	}
	total := 0
	for _, name := range names {
		n, err := l.deleteChildren(ctx, name)
		total += n
		if err != nil {
			return total, err
		}
	}
	for start := 0; start < len(names); start += 500 {
		end := min(start+500, len(names))
		writes := make([]*pb.Write, 0, end-start)
		for _, name := range names[start:end] {
			writes = append(writes, &pb.Write{Operation: &pb.Write_Delete{Delete: name}})
		}
		resp, err := l.client.BatchWrite(l.outgoing(ctx), &pb.BatchWriteRequest{Database: l.databaseName(), Writes: writes})
		if err != nil {
			return total, err
		}
		for _, st := range resp.GetStatus() {
			if st.GetCode() != int32(codes.OK) {
				return total, fmt.Errorf("a delete was refused with %s", codes.Code(st.GetCode()))
			}
		}
		total += end - start
	}
	return total, nil
}

// deleteChildren deletes every collection under a document.
func (l *live) deleteChildren(ctx context.Context, doc string) (int, error) {
	it := l.client.ListCollectionIds(l.outgoing(ctx), &pb.ListCollectionIdsRequest{Parent: doc})
	var ids []string
	for {
		id, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return 0, err
		}
		ids = append(ids, id)
	}
	total := 0
	for _, id := range ids {
		n, err := l.deleteCollection(ctx, doc, id)
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// TestLiveConformance runs the conformance suite against a real Firestore
// database under each key encoding, sorted base64, hexadecimal and raw, the
// raw one through hexKeys as TestConformanceRawKeys runs it, and holds the
// mapping document to a store there. It runs only when IQKVS_FIRESTORE_LIVE=1
// and IQKVS_FIRESTORE_LIVE_PROJECT and IQKVS_FIRESTORE_LIVE_DATABASE name an
// existing Native-mode database; it creates one top-level collection of its
// own, writes only under it, and deletes it when it ends. It needs -timeout
// of an hour or more, or 0, and fails before writing anything without one
// (see liveRunNeeds).
func TestLiveConformance(t *testing.T) {
	l := liveTest(t)
	t.Cleanup(func() { l.cleanup(t) })
	t.Logf("live run: collection %s", l.root)

	t.Run("Descriptor", func(t *testing.T) {
		d := l.open(t).Descriptor()
		t.Logf("live descriptor: ordered_scan %v, exact_len %v, ordering %v, max key %d, max value %d, max batch %d ops and %d bytes",
			d.SupportFor(iqkvs.CapOrderedScan), d.Capabilities.Has(iqkvs.CapExactLen), d.Ordering,
			d.Limits.MaxKeyBytes, d.Limits.MaxValueBytes, d.Limits.MaxBatchOps, d.Limits.MaxBatchBytes)
	})
	t.Run("Mapping", func(t *testing.T) {
		kvtest.CheckMapping(t, l.open(t), "MAPPING.md")
	})
	for name, adjust := range map[string]func(*firestore.Config){
		"SortedBase64": func(*firestore.Config) {},
		"Hex":          func(c *firestore.Config) { c.KeyEncoding = firestore.KeyEncodingHex },
	} {
		t.Run(name, func(t *testing.T) {
			clock := kvtest.NewClock()
			kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
				return l.open(t, adjust, func(c *firestore.Config) { c.Clock = clock.Now })
			}, kvtest.WithClock(clock))
		})
	}
	t.Run("Raw", func(t *testing.T) {
		clock := kvtest.NewClock()
		kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
			return newHexKeys(l.open(t, raw, func(c *firestore.Config) { c.Clock = clock.Now }))
		}, kvtest.WithClock(clock))
	})
}

// A live run refuses to start when go test's timeout would end it before its
// cleanup runs, and starts when there is no timeout or enough of one.
func TestLiveRunRefusesATimeoutTooShortToCleanUp(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		deadline time.Time
		ok, want bool
	}{
		{time.Time{}, false, true},
		{now.Add(10 * time.Minute), true, false},
		{now.Add(59 * time.Minute), true, false},
		{now.Add(120 * time.Minute), true, true},
	} {
		if err := liveTimeRemaining(tc.deadline, tc.ok); (err == nil) != tc.want {
			t.Errorf("a deadline %v away (set %v): %v, want accepted %v", time.Until(tc.deadline).Round(time.Minute), tc.ok, err, tc.want)
		}
	}
}
