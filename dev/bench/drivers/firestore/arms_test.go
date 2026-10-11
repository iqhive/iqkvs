package firestorebench

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	fs "cloud.google.com/go/firestore"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/integration"
	"github.com/iqhive/iqkvs/driver/firestore"
)

// armFraming is what the byte model charges one message for its framing, in
// each direction. It is the model the DynamoDB cells use, for the reason they
// give: the figure is charged, not observed, and it is equal on both arms of a
// cell whenever the two arms made the same calls.
const armFraming = 16

// The collections the two arms write, one each in the fixture's project.
const (
	rawCollection     = "raw"
	adapterCollection = "adapter"
)

// valueField is the field the raw arm keeps a value in, which is the field the
// driver keeps it in too.
const valueField = "v"

type handle struct{ counts harness.RemoteCounts }

func (h *handle) charge(keyBytes, valueBytes int) {
	h.counts.Requests++
	h.counts.RoundTrips++
	h.counts.WireBytes += 2*armFraming + uint64(keyBytes) + uint64(valueBytes)
}

func (h *handle) Counts() harness.RemoteCounts { return h.counts }

var projects atomic.Int64

// ownerCreds is the credential the emulator reads as its owner, so that
// security rules are skipped. It is what the client library's own emulator
// path sends and what the driver's sends.
type ownerCreds struct{}

func (ownerCreds) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer owner"}, nil
}

func (ownerCreds) RequireTransportSecurity() bool { return false }

// rawArm is a program written against the high-level client: a document per
// key, the value in one bytes field.
type rawArm struct {
	client *fs.Client
	conn   *grpc.ClientConn
	coll   *fs.CollectionRef
}

func (a *rawArm) Conn() harness.RemoteConn { return &rawConn{coll: a.coll, client: a.client} }
func (a *rawArm) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: 1}
}

// Close closes the client and then the connection it was handed. The client
// library closes a connection given to it by option.WithGRPCConn when the
// client closes, so the second close answers codes.Canceled, "the client
// connection is closing", which says the connection is already closed and is
// not a failure; the driver's own Close reads it the same way. The connection
// is still closed here so that a library release that stops closing it does
// not leave it open behind the arm.
func (a *rawArm) Close() error {
	err := a.client.Close()
	if cerr := a.conn.Close(); err == nil && status.Code(cerr) != codes.Canceled {
		err = cerr
	}
	return err
}

type rawConn struct {
	handle
	client *fs.Client
	coll   *fs.CollectionRef
	refs   []*fs.DocumentRef
}

// valueOf returns the bytes a snapshot holds in the value field.
func valueOf(snap *fs.DocumentSnapshot) ([]byte, bool) {
	if snap == nil || !snap.Exists() {
		return nil, false
	}
	v, err := snap.DataAt(valueField)
	if err != nil {
		return nil, false
	}
	b, ok := v.([]byte)
	return b, ok
}

func (c *rawConn) Get(ctx context.Context, k string) (int, bool, error) {
	snap, err := c.coll.Doc(k).Get(ctx)
	if status.Code(err) == codes.NotFound {
		c.charge(len(k), 0)
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	v, ok := valueOf(snap)
	if !ok {
		c.charge(len(k), 0)
		return 0, false, nil
	}
	c.charge(len(k), len(v))
	return len(v), true, nil
}

func (c *rawConn) Set(ctx context.Context, k string, value []byte) error {
	if _, err := c.coll.Doc(k).Set(ctx, map[string]any{valueField: value}); err != nil {
		return err
	}
	c.charge(len(k), len(value))
	return nil
}

func (c *rawConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	c.refs = c.refs[:0]
	kb := 0
	for _, k := range keys {
		c.refs = append(c.refs, c.coll.Doc(k))
		kb += len(k)
	}
	snaps, err := c.client.GetAll(ctx, c.refs)
	if err != nil {
		return 0, 0, err
	}
	var found, bytes int
	for _, snap := range snaps {
		if v, ok := valueOf(snap); ok {
			found++
			bytes += len(v)
		}
	}
	c.charge(kb, bytes)
	return found, bytes, nil
}

func (c *rawConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

type adapterArm struct{ store *firestore.Store }

func (a *adapterArm) Conn() harness.RemoteConn { return &adapterConn{store: a.store} }
func (a *adapterArm) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: 1}
}
func (a *adapterArm) Close() error { return a.store.Close() }

type adapterConn struct {
	handle
	store   *firestore.Store
	results []iqkvs.GetResult
}

func (c *adapterConn) Get(ctx context.Context, k string) (int, bool, error) {
	v, found, err := c.store.Get(ctx, k)
	if err != nil {
		return 0, false, err
	}
	c.charge(len(k), len(v))
	return len(v), found, nil
}

func (c *adapterConn) Set(ctx context.Context, k string, value []byte) error {
	if err := c.store.Set(ctx, k, value); err != nil {
		return err
	}
	c.charge(len(k), len(value))
	return nil
}

func (c *adapterConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	var err error
	c.results, err = c.store.GetMany(ctx, keys, c.results[:0])
	if err != nil {
		return 0, 0, err
	}
	var found, bytes, kb int
	for _, r := range c.results {
		kb += len(r.Key)
		if r.Err != nil {
			return 0, 0, r.Err
		}
		if r.Found {
			found++
			bytes += len(r.Value)
		}
	}
	c.charge(kb, bytes)
	return found, bytes, nil
}

func (c *adapterConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

// openRaw dials the emulator the way the client library's own emulator path
// does, with the owner credential, and builds the high-level client over the
// connection. The connection is passed explicitly so that what the arm reaches
// does not depend on FIRESTORE_EMULATOR_HOST.
func openRaw(ctx context.Context, addr, project string) (*rawArm, error) {
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(ownerCreds{}))
	if err != nil {
		return nil, err
	}
	client, err := fs.NewClient(ctx, project,
		option.WithGRPCConn(conn), option.WithLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &rawArm{client: client, conn: conn, coll: client.Collection(rawCollection)}, nil
}

// wipe deletes every document of one project in the emulator, through the
// emulator's own reset endpoint, which touches no other project.
func wipe(addr, project string) error {
	u := "http://" + addr + "/emulator/v1/projects/" + url.PathEscape(project) + "/databases/(default)/documents"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, u, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("the emulator answered %s", resp.Status)
	}
	return nil
}

// fixture gives each cell a project of its own in the stack's Firestore
// emulator, with a collection for each arm, and wipes the project when the
// benchmark ends.
func fixture(tb testing.TB) harness.RemoteFixture {
	addr := integration.Address(tb, integration.Firestore)
	project := fmt.Sprintf("iqkvs-bench-%d-%d", os.Getpid(), projects.Add(1))
	tb.Cleanup(func() {
		if err := wipe(addr, project); err != nil {
			tb.Errorf("wiping the cell's project from the emulator: %v", err)
		}
	})
	return harness.RemoteFixture{
		Raw: func(ctx context.Context) (harness.RemoteClient, error) { return openRaw(ctx, addr, project) },
		Adapter: func(ctx context.Context) (harness.RemoteClient, error) {
			s, err := firestore.Open(ctx, firestore.Config{
				ProjectID:  project,
				Collection: adapterCollection,
				Emulator:   addr,
				// An address that is not this machine's is one the operator
				// took responsibility for, which is what the resolver checked.
				InsecurePlaintext: os.Getenv(integration.AllowNonLocalVar) != "",
			})
			if err != nil {
				return nil, err
			}
			return &adapterArm{store: s}, nil
		},
	}
}
