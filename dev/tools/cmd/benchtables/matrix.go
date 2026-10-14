package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	bt "cloud.google.com/go/bigtable"
	"cloud.google.com/go/bigtable/bttest"
	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bbolt"
	"github.com/iqhive/iqkvs/driver/bigtable"
	"github.com/iqhive/iqkvs/driver/file"
	"github.com/iqhive/iqkvs/driver/nats"
	"github.com/iqhive/iqkvs/driver/pebble"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/null"
)

// matrixSpecPath is the committed description of the capability matrix.
const matrixSpecPath = "dev/bench/tables/matrix.capabilities.json"

// manifestPath is where the maintenance tier of a separately tagged module is
// recorded, which is the one row of the matrix that is not a descriptor field.
const manifestPath = "compatibility.json"

// matrixSpec says which stores the matrix has a column for, and in what order.
//
// The columns are here and their contents are not, which is the rule every
// generated table in this repository follows: a person decides what is shown
// and a machine decides what it says. Nothing in this file names a capability,
// so a driver that gains or loses one changes the README by being regenerated
// and never by being edited.
type matrixSpec struct {
	Kind        string         `json:"kind"`
	Description string         `json:"description"`
	Columns     []matrixColumn `json:"columns"`
}

// matrixColumn is one store's column.
//
// Source is the whole of section 4's difficulty. A store this repository can
// build here is opened when the table is generated, so its column is as fresh
// as the code; a store that needs a server is read from a committed snapshot,
// because `go run ./dev/tools/cmd/benchtables --check` runs with nothing started. The two are told
// apart in the spec, in the render and in the footer, because a reader who
// cannot tell them apart is being invited to trust a captured answer as though
// it had just been taken.
type matrixColumn struct {
	Key    string `json:"key"`
	Source string `json:"source"`
}

// The two kinds of column.
const (
	// sourceOpened is a store built when the table is generated.
	sourceOpened = "opened"
	// sourceCaptured is a store read from a committed descriptor snapshot.
	sourceCaptured = "captured"
)

// optionalDoc records the optional reads the conformance criteria names that no capability
// bit stands for.
//
// the conformance criteria's "View / Append / GetString" row asks about three reads and the
// descriptor has a bit for one of them, because the other two are optional
// interfaces rather than capabilities: a store either implements them or does
// not, and there is no level to state. They are recorded beside the descriptor
// so that the row can be generated rather than left blank.
type optionalDoc struct {
	Append    bool `json:"append"`
	GetString bool `json:"get_string"`
}

// column is one rendered column: what it is called, what it says, and where
// its answers came from.
type column struct {
	Key                 string
	Heading             string
	ConformanceCriteria string
	// NoTarget is why a column has no the conformance criteria column to be compared
	// with. It is required wherever ConformanceCriteria is empty, so that a column
	// the comparison skips says why.
	NoTarget string
	Module   string
	Doc      descriptorDoc
	Optional optionalDoc
	Snap     snapshot
	Source   string
}

// localStore is a store the generator can build here, with no server.
//
// The configurations are the plainest ones: a matrix column is what a caller
// gets from the documented constructor, and a column taken under settings
// nobody would guess would describe a store the reader has not opened.
type localStore struct {
	Key                 string
	Heading             string
	ConformanceCriteria string
	// NoTarget is why the store has no column in the conformance criteria, which is
	// required when ConformanceCriteria is empty.
	NoTarget string
	// Module is the module the store is released in, for a driver in a
	// module of its own, so that its tier is read from the manifest as a
	// captured column's is. It is empty for a store in the root module.
	Module string
	Open   func() (iqkvs.Store, func() error, error)
}

// localStores lists the columns that need nothing running.
//
// It is a function rather than a package-level table so that nothing can
// append to it from elsewhere in the command, which is the same rule the
// library holds itself to.
func localStores() []localStore {
	return []localStore{
		{
			Key: "readmostly", Heading: "`memory.NewReadMostly`", ConformanceCriteria: "ReadMostly",
			Open: func() (iqkvs.Store, func() error, error) {
				s := memory.NewReadMostly(memory.Config{})
				return s, s.Close, nil
			},
		},
		{
			Key: "balanced", Heading: "`memory.NewBalanced`", ConformanceCriteria: "Balanced",
			Open: func() (iqkvs.Store, func() error, error) {
				s := memory.NewBalanced(memory.Config{})
				return s, s.Close, nil
			},
		},
		{
			Key: "file", Heading: "`driver/file`", ConformanceCriteria: "file",
			Open: func() (iqkvs.Store, func() error, error) {
				// A directory is made and removed again, because this store
				// describes the directory it was opened on: whether a write is
				// fsynced is a property of the configuration it is holding.
				dir, err := os.MkdirTemp("", "iqkvs-matrix-")
				if err != nil {
					return nil, nil, err
				}
				s, err := file.Open(context.Background(), file.Config{Dir: dir})
				if err != nil {
					os.RemoveAll(dir)
					return nil, nil, err
				}
				return s, func() error {
					err := s.Close()
					if rerr := os.RemoveAll(dir); err == nil {
						err = rerr
					}
					return err
				}, nil
			},
		},
		{
			Key: "bbolt", Heading: "`driver/bbolt`", Module: "driver/bbolt",
			NoTarget: "the conformance criteria's target has no embedded column: section 33 names bbolt, " +
				"and the notes were written for the drivers of phases 1 to 3 and Bigtable",
			Open: func() (iqkvs.Store, func() error, error) {
				// A file of its own, removed again, for the reason driver/file's
				// directory is: the store describes the configuration it holds.
				dir, err := os.MkdirTemp("", "iqkvs-matrix-")
				if err != nil {
					return nil, nil, err
				}
				s, err := bbolt.Open(context.Background(), bbolt.Config{
					Path: filepath.Join(dir, "matrix.db"), CreateBucket: true,
				})
				if err != nil {
					os.RemoveAll(dir)
					return nil, nil, err
				}
				return s, func() error {
					err := s.Close()
					if rerr := os.RemoveAll(dir); err == nil {
						err = rerr
					}
					return err
				}, nil
			},
		},
		{
			Key: "pebble", Heading: "`driver/pebble`", Module: "driver/pebble",
			NoTarget: "the conformance criteria's target has no embedded column: section 33 names Pebble, " +
				"and the notes were written for the drivers of phases 1 to 3 and Bigtable",
			Open: func() (iqkvs.Store, func() error, error) {
				// A directory of its own, removed again, for the reason bbolt's
				// file is.
				dir, err := os.MkdirTemp("", "iqkvs-matrix-")
				if err != nil {
					return nil, nil, err
				}
				s, err := pebble.Open(context.Background(), pebble.Config{Dir: filepath.Join(dir, "db")})
				if err != nil {
					os.RemoveAll(dir)
					return nil, nil, err
				}
				return s, func() error {
					err := s.Close()
					if rerr := os.RemoveAll(dir); err == nil {
						err = rerr
					}
					return err
				}, nil
			},
		},
		{
			Key: "bigtable", Heading: "`driver/bigtable`", Module: "driver/bigtable", ConformanceCriteria: "Bigtable (T2)",
			Open: openBigtable,
		},
		{
			Key: "nats", Heading: "`driver/nats`", Module: "driver/nats",
			NoTarget: "the conformance criteria's target has no NATS column: section 33 names NATS JetStream KV among the Beta drivers, " +
				"and the notes were written for the drivers of phases 1 to 3 and Bigtable",
			Open: openNATS,
		},
		{
			Key: "null", Heading: "`null`", ConformanceCriteria: "null",
			Open: func() (iqkvs.Store, func() error, error) {
				return null.New(), func() error { return nil }, nil
			},
		},
	}
}

// optionalReads reports which of the conformance criteria's three reads a store performs.
func optionalReads(s iqkvs.Store) optionalDoc {
	_, canAppend := s.(iqkvs.AppendReader)
	_, canGetString := s.(iqkvs.ImmutableReader)
	return optionalDoc{Append: canAppend, GetString: canGetString}
}

// loadMatrix reads the spec and assembles every column.
func loadMatrix() (matrixSpec, []column, error) {
	raw, err := os.ReadFile(matrixSpecPath)
	if err != nil {
		return matrixSpec{}, nil, err
	}
	var spec matrixSpec
	if uerr := json.Unmarshal(raw, &spec); uerr != nil {
		return matrixSpec{}, nil, fmt.Errorf("%s: %w", matrixSpecPath, uerr)
	}
	if spec.Kind != kindMatrix {
		return matrixSpec{}, nil, fmt.Errorf(
			"%s is of kind %q and the capability matrix is rendered from a spec of kind %q",
			matrixSpecPath, spec.Kind, kindMatrix)
	}

	tiers, err := moduleTiers()
	if err != nil {
		return matrixSpec{}, nil, err
	}

	var columns []column
	for _, c := range spec.Columns {
		switch c.Source {
		case sourceOpened:
			col, oerr := openedColumn(c.Key, tiers)
			if oerr != nil {
				return matrixSpec{}, nil, oerr
			}
			columns = append(columns, col)
		case sourceCaptured:
			snap, serr := loadSnapshot(c.Key)
			if serr != nil {
				return matrixSpec{}, nil, fmt.Errorf(
					"the matrix has a column for %q and no descriptor has been captured for it: %w; "+
						"start dev/integration/compose.yml and run 'go run ./dev/tools/cmd/benchtables --capture' with the stack's addresses exported",
					c.Key, serr)
			}
			module, ok := driverModule(c.Key)
			if !ok {
				return matrixSpec{}, nil, fmt.Errorf(
					"the matrix column %q names no module, so the manifest cannot say what tier it is maintained at", c.Key)
			}
			// A module the manifest does not list is refused, as an opened
			// column's is. Read as a zero, it was a tier nobody declared
			// printed into the README as though somebody had.
			tier, listed := tiers[module]
			if !listed {
				return matrixSpec{}, nil, fmt.Errorf(
					"matrix column %q is released as %s, which the manifest does not list", c.Key, module)
			}
			columns = append(columns, column{
				Key:                 c.Key,
				Heading:             snap.Heading,
				ConformanceCriteria: snap.ConformanceCriteria,
				NoTarget:            snap.NoTarget,
				Module:              strconv.Itoa(tier),
				Doc:                 snap.Descriptor,
				Optional:            snap.Optional,
				Snap:                snap,
				Source:              sourceCaptured,
			})
		default:
			return matrixSpec{}, nil, fmt.Errorf(
				"%s: column %q has source %q, and a column is either %q or %q",
				matrixSpecPath, c.Key, c.Source, sourceOpened, sourceCaptured)
		}
	}
	return spec, columns, nil
}

// openedColumn builds one column from a store opened here.
func openedColumn(key string, tiers map[string]int) (column, error) {
	for _, l := range localStores() {
		if l.Key != key {
			continue
		}
		store, closeStore, err := l.Open()
		if err != nil {
			return column{}, fmt.Errorf("opening %s for the capability matrix: %w", key, err)
		}
		describer, ok := store.(interface{ Descriptor() iqkvs.Descriptor })
		if !ok {
			return column{}, fmt.Errorf("the store behind matrix column %q publishes no descriptor", key)
		}
		module := "root module"
		if l.Module != "" {
			tier, ok := tiers[l.Module]
			if !ok {
				return column{}, fmt.Errorf("matrix column %q is released as %s, which the manifest does not list", key, l.Module)
			}
			module = strconv.Itoa(tier)
		}
		col := column{
			Key:                 l.Key,
			Heading:             l.Heading,
			ConformanceCriteria: l.ConformanceCriteria,
			NoTarget:            l.NoTarget,
			Module:              module,
			Doc:                 describe(describer.Descriptor()),
			Optional:            optionalReads(store),
			Source:              sourceOpened,
		}
		if cerr := closeStore(); cerr != nil {
			return column{}, fmt.Errorf("closing %s after the capability matrix read it: %w", key, cerr)
		}
		return col, nil
	}
	return column{}, fmt.Errorf("%s: no store is built here under the name %q", matrixSpecPath, key)
}

// driverModule maps a captured column onto the module it is released as, which
// is what the compatibility manifest records a tier against.
//
// The result is a manifest key, not a file path, and is spelled with a slash
// on every system: dev/release/cmd/compat writes each key through
// filepath.ToSlash. Joined with filepath, it was `driver\redis` on Windows,
// which the manifest does not hold.
func driverModule(key string) (string, bool) {
	switch key {
	case "redis", "goredis", "memcached", "etcd", "dynamodb", "consul", "firestore":
		return "driver/" + key, true
	default:
		return "", false
	}
}

// moduleTiers reads the maintenance tier of each module from the compatibility
// manifest.
//
// The tier is not a capability and no descriptor states one, so it is read
// from the one committed place that decides it. Reading rather than restating
// is what keeps the matrix's last row from becoming a number somebody typed.
func moduleTiers() (map[string]int, error) {
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, err
	}
	var manifest struct {
		Modules map[string]struct {
			Tier int `json:"tier"`
		} `json:"modules"`
	}
	if uerr := json.Unmarshal(raw, &manifest); uerr != nil {
		return nil, fmt.Errorf("%s: %w", manifestPath, uerr)
	}
	tiers := map[string]int{}
	for path, m := range manifest.Modules {
		tiers[path] = m.Tier
	}
	return tiers, nil
}

// renderMatrix draws the capability matrix.
func renderMatrix() (string, error) {
	spec, columns, err := loadMatrix()
	if err != nil {
		return "", err
	}
	if len(columns) == 0 {
		return pending("The capability matrix has no columns."), nil
	}

	var b strings.Builder
	if spec.Description != "" {
		b.WriteString(spec.Description + "\n\n")
	}

	b.WriteString("| Capability |")
	for _, c := range columns {
		b.WriteString(" " + c.Heading + " |")
	}
	b.WriteString("\n|---" + strings.Repeat("|---", len(columns)) + "|\n")

	for _, r := range matrixRows() {
		b.WriteString("| " + r.Label + " |")
		for _, c := range columns {
			b.WriteString(" " + r.Cell(c).Text + " |")
		}
		b.WriteString("\n")
	}

	b.WriteString("\n" + matrixFooter(columns))
	return b.String(), nil
}

// matrixFooter says where each column's answers came from.
//
// It is as long as it is because the difference it records is the one a reader
// would otherwise assume away. A column taken from a store opened here is as
// current as the commit; a column taken from a snapshot is as current as the
// day somebody ran the capture against the backend named beside it, and
// nothing in a check that runs without a backend can notice that a driver has
// moved underneath it since.
func matrixFooter(columns []column) string {
	var b strings.Builder
	b.WriteString("Every cell is generated from the store's own descriptor, and `–` means the\n")
	b.WriteString("store does not perform the operation rather than that nobody has looked.\n")

	var opened []string
	for _, c := range columns {
		if c.Source == sourceOpened {
			opened = append(opened, c.Heading)
		}
	}
	if len(opened) > 0 {
		fmt.Fprintf(&b, "\n%s are opened when this table is generated, so their columns are as current as the commit.\n",
			strings.Join(opened, ", "))
	}

	captured := false
	for _, c := range columns {
		if c.Source != sourceCaptured {
			continue
		}
		if !captured {
			captured = true
			b.WriteString("\nThe remote drivers cannot be: several of their fields are answers a server gave,\n")
			b.WriteString("which section 4 has a probe fill in at `Open`, and a store opened without one\n")
			b.WriteString("reports them as unknown. Each of these columns is therefore a descriptor\n")
			b.WriteString("captured against the pinned integration stack and committed. Refreshing one means\n")
			b.WriteString("starting `dev/integration/compose.yml`, exporting the backend addresses from the\n")
			b.WriteString("compose file, and running `go run ./dev/tools/cmd/benchtables --capture`:\n\n")
			b.WriteString("| Column | Captured | Backend |\n|---|---|---|\n")
		}
		fmt.Fprintf(&b, "| %s | %s | `%s` |\n", c.Heading, c.Snap.CapturedAt, c.Snap.Image)
	}
	if captured {
		b.WriteString("\nA capture is a photograph. Between one and the next, a driver can change what it\n")
		b.WriteString("says about itself and no check that runs without a backend will notice, so a\n")
		b.WriteString("change to a driver's descriptor is a change that owes a capture.\n")
	}
	return b.String()
}

// openBigtable opens driver/bigtable against bttest, the in-memory server the
// client's own emulator is built from, started here and stopped by the
// returned close. The driver opens what exists and creates nothing, so the
// table and its one family are created first, the way an operator would with
// a separate administration client.
func openBigtable() (iqkvs.Store, func() error, error) {
	const project, instance, table = "matrix", "matrix", "matrix"
	srv, err := bttest.NewServer("localhost:0")
	if err != nil {
		return nil, nil, err
	}
	ctx := context.Background()
	conn, err := grpc.NewClient("passthrough:///"+srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		srv.Close()
		return nil, nil, err
	}
	fail := func(err error) (iqkvs.Store, func() error, error) {
		_ = conn.Close()
		srv.Close()
		return nil, nil, err
	}
	admin, err := bt.NewAdminClient(ctx, project, instance, option.WithGRPCConn(conn))
	if err != nil {
		return fail(err)
	}
	if err := admin.CreateTable(ctx, table); err != nil {
		return fail(err)
	}
	if err := admin.CreateColumnFamily(ctx, table, bigtable.DefaultFamily); err != nil {
		return fail(err)
	}
	s, err := bigtable.Open(ctx, bigtable.Config{
		Project: project, Instance: instance, Table: table,
		ClientOptions: []option.ClientOption{option.WithGRPCConn(conn)},
	})
	if err != nil {
		return fail(err)
	}
	return s, func() error {
		err := s.Close()
		_ = conn.Close()
		srv.Close()
		return err
	}, nil
}

// openNATS opens driver/nats against a nats-server started in this process,
// over a bucket configured the way the driver's own tests configure one: a
// history of sixteen and delete markers, which is what lets a bucket with
// history offer per-key expiry. The keys are the driver's default, raw
// subject tokens. The server and its directory go when the returned close
// runs.
func openNATS() (iqkvs.Store, func() error, error) {
	dir, err := os.MkdirTemp("", "iqkvs-matrix-nats-")
	if err != nil {
		return nil, nil, err
	}
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: dir, NoLog: true, NoSigs: true,
	})
	if err != nil {
		os.RemoveAll(dir)
		return nil, nil, err
	}
	go srv.Start()
	stop := func() {
		srv.Shutdown()
		srv.WaitForShutdown()
		os.RemoveAll(dir)
	}
	if !srv.ReadyForConnections(10 * time.Second) {
		stop()
		return nil, nil, errors.New("nats-server did not become ready")
	}
	ctx := context.Background()
	admin, err := natsgo.Connect(srv.ClientURL())
	if err != nil {
		stop()
		return nil, nil, err
	}
	js, err := jetstream.New(admin)
	if err == nil {
		_, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket: "matrix", History: 16, Storage: jetstream.MemoryStorage, LimitMarkerTTL: time.Minute,
		})
	}
	admin.Close()
	if err != nil {
		stop()
		return nil, nil, err
	}
	s, err := nats.Open(ctx, nats.Config{Servers: []string{srv.Addr().String()}, Bucket: "matrix"})
	if err != nil {
		stop()
		return nil, nil, err
	}
	return s, func() error {
		err := s.Close()
		stop()
		return err
	}, nil
}
