package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/consul"
	"github.com/iqhive/iqkvs/driver/dynamodb"
	"github.com/iqhive/iqkvs/driver/etcd"
	"github.com/iqhive/iqkvs/driver/firestore"
	"github.com/iqhive/iqkvs/driver/goredis"
	"github.com/iqhive/iqkvs/driver/memcached"
	"github.com/iqhive/iqkvs/driver/redis"
)

// composePath is the integration stack whose pins a capture is valid against.
const composePath = "dev/integration/compose.yml"

// captureTimeout bounds one store's open, which includes the probe section 4
// puts the server-dependent fields behind.
const captureTimeout = 20 * time.Second

// remoteDriver is one column of the capability matrix that cannot be rendered
// without a server.
//
// Everything here except Open is what the snapshot records about where the
// answer came from. Open is the configuration the snapshot is of: two
// configurations of one driver are two descriptors, so a capture that did not
// say which it took would be a matrix cell nobody could reproduce.
type remoteDriver struct {
	Key                 string
	Heading             string
	ConformanceCriteria string
	NoTarget            string
	Service             string
	AddressFrom         string
	// Server names the entry to take when the address variable carries several
	// named servers, which IQKVS_REDIS_SERVERS does.
	Server string
	Open   func(ctx context.Context, addrs []string) (iqkvs.Store, func() error, error)
}

// remoteDrivers lists what a capture takes.
//
// It is a function rather than a package-level table because a list somebody
// can append to from another file is the sort of state this repository does
// without, and because each entry closes over a driver's own configuration,
// which is the thing a reader of a matrix column needs to see.
//
// The memcached entry takes the default protocol and no other. Four variants
// ship and one is the default, and a matrix column is a promise about what a
// caller gets when they open the driver without choosing; the other three are
// documented by the driver's own mapping document, which is where a caller who
// chooses goes.
func remoteDrivers() []remoteDriver {
	return []remoteDriver{
		{
			Key:                 "redis",
			Heading:             "Redis (`driver/redis`)",
			ConformanceCriteria: "Redis/Valkey",
			Service:             "redis8",
			AddressFrom:         "IQKVS_REDIS_SERVERS",
			Server:              "redis8",
			Open: func(ctx context.Context, addrs []string) (iqkvs.Store, func() error, error) {
				store, err := redis.Open(ctx, redis.Config{Addrs: addrs})
				if err != nil {
					return nil, nil, err
				}
				return store, store.Close, nil
			},
		},
		{
			Key:                 "goredis",
			Heading:             "Redis (`driver/goredis`)",
			ConformanceCriteria: "Redis/Valkey",
			Service:             "redis8",
			AddressFrom:         "IQKVS_REDIS_SERVERS",
			Server:              "redis8",
			Open: func(ctx context.Context, addrs []string) (iqkvs.Store, func() error, error) {
				store, err := goredis.Open(ctx, goredis.Config{Addrs: addrs})
				if err != nil {
					return nil, nil, err
				}
				return store, store.Close, nil
			},
		},
		{
			Key:                 "memcached",
			Heading:             "memcached",
			ConformanceCriteria: "memcached",
			Service:             "memcached",
			AddressFrom:         "IQKVS_MEMCACHED_ADDR",
			Open: func(ctx context.Context, addrs []string) (iqkvs.Store, func() error, error) {
				store, err := memcached.Open(ctx, memcached.Config{Addrs: addrs})
				if err != nil {
					return nil, nil, err
				}
				return store, store.Close, nil
			},
		},
		{
			Key:                 "etcd",
			Heading:             "etcd",
			ConformanceCriteria: "etcd",
			Service:             "etcd36",
			AddressFrom:         "IQKVS_ETCD_ENDPOINTS",
			Open: func(ctx context.Context, addrs []string) (iqkvs.Store, func() error, error) {
				store, err := etcd.Open(ctx, etcd.Config{Endpoints: addrs})
				if err != nil {
					return nil, nil, err
				}
				return store, store.Close, nil
			},
		},
		{
			Key:     "dynamodb",
			Heading: "`driver/dynamodb`",
			NoTarget: "the conformance criteria's target has no DynamoDB column: section 33 names DynamoDB among the Beta drivers, " +
				"and the notes were written for the drivers of phases 1 to 3 and Bigtable",
			Service:     "dynamodb",
			AddressFrom: "IQKVS_DYNAMODB_ADDR",
			Open:        openDynamoDB,
		},
		{
			Key:     "consul",
			Heading: "`driver/consul`",
			NoTarget: "the conformance criteria's target has no Consul column: section 33 names Consul KV among the Beta drivers, " +
				"and the notes were written for the drivers of phases 1 to 3 and Bigtable",
			Service:     "consul",
			AddressFrom: "IQKVS_CONSUL_ADDR",
			Open: func(ctx context.Context, addrs []string) (iqkvs.Store, func() error, error) {
				store, err := consul.Open(ctx, consul.Config{Address: addrs[0], Prefix: "iqkvs-matrix"})
				if err != nil {
					return nil, nil, err
				}
				return store, store.Close, nil
			},
		},
		{
			Key:     "firestore",
			Heading: "`driver/firestore`",
			NoTarget: "the conformance criteria's target has no Firestore column: the driver was proposed after the notes were written, " +
				"which was written for the drivers of phases 1 to 3 and Bigtable",
			Service:     "firestore",
			AddressFrom: "IQKVS_FIRESTORE_ADDR",
			Open:        openFirestore,
		},
	}
}

func openFirestore(ctx context.Context, addrs []string) (iqkvs.Store, func() error, error) {
	store, err := firestore.Open(ctx, firestore.Config{
		ProjectID:  "iqkvs-matrix",
		Collection: "matrix",
		Emulator:   addrs[0],
	})
	if err != nil {
		return nil, nil, err
	}
	return store, store.Close, nil
}

func openDynamoDB(ctx context.Context, addrs []string) (iqkvs.Store, func() error, error) {
	const table = "iqkvs-matrix"
	client := ddb.NewFromConfig(aws.Config{
		Region:      "local",
		Credentials: credentials.NewStaticCredentialsProvider("local", "local", ""),
	}, func(o *ddb.Options) { o.BaseEndpoint = aws.String("http://" + addrs[0]) })
	_, err := client.CreateTable(ctx, &ddb.CreateTableInput{
		TableName:            aws.String(table),
		KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash}},
		AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS}},
		BillingMode:          types.BillingModePayPerRequest,
	})
	if err != nil && !errors.As(err, new(*types.ResourceInUseException)) {
		return nil, nil, err
	}
	store, err := dynamodb.Open(ctx, dynamodb.Config{Table: table, Client: client})
	if err != nil {
		return nil, nil, err
	}
	return store, store.Close, nil
}

// capture opens each remote driver against the running stack and writes its
// descriptor down.
//
// It is a separate command rather than part of the render for the reason the
// snapshots exist at all: the render runs with nothing started and must
// produce the same bytes every time, and this needs a server and produces
// whatever the server says. A capture is therefore an act somebody performs
// and reviews, which is what a committed answer to a question only a backend
// can answer has to be.
func capture(only []string) error {
	revision, err := captureRevision()
	if err != nil {
		return err
	}
	dirty := dirtyTree()
	now := time.Now().UTC().Format(time.RFC3339)

	for _, d := range remoteDrivers() {
		if len(only) > 0 && !slices.Contains(only, d.Key) {
			continue
		}
		addrs, err := addresses(d)
		if err != nil {
			return err
		}
		image, err := composeImage(composePath, d.Service)
		if err != nil {
			return err
		}

		ctx, cancel := context.WithTimeout(context.Background(), captureTimeout)
		store, closeStore, err := d.Open(ctx, addrs)
		cancel()
		if err != nil {
			return fmt.Errorf("capturing %s: %w", d.Key, err)
		}
		describer, ok := store.(interface{ Descriptor() iqkvs.Descriptor })
		if !ok {
			return fmt.Errorf("the store %s opened publishes no descriptor", d.Key)
		}
		desc, optional := describer.Descriptor(), optionalReads(store)
		if cerr := closeStore(); cerr != nil {
			return fmt.Errorf("capturing %s: closing the store: %w", d.Key, cerr)
		}
		if !desc.Probed {
			// A descriptor whose server-dependent fields nobody filled in is
			// the state the snapshot exists to avoid. Committing one would put
			// the unknowns of a store opened without a backend into the matrix
			// under the name of a capture against one.
			return fmt.Errorf(
				"capturing %s: the store reports that it did not probe the server, so its server-dependent fields are unknown and this is not a snapshot worth committing",
				d.Key)
		}

		path, err := writeSnapshot(snapshot{
			Schema:              snapshotSchema,
			Key:                 d.Key,
			Heading:             d.Heading,
			ConformanceCriteria: d.ConformanceCriteria,
			NoTarget:            d.NoTarget,
			Service:             d.Service,
			Image:               image,
			AddressFrom:         d.AddressFrom,
			CapturedAt:          now,
			Dirty:               dirty,
			SourceCommit:        revision,
			Descriptor:          describe(desc),
			Optional:            optional,
		})
		if err != nil {
			return err
		}
		fmt.Printf("benchtables: captured %s into %s\n", d.Key, path)
	}
	return nil
}

// addresses reads the backend's address out of the environment.
//
// The variables are the ones `make integration` sets from the compose file, so
// a capture is run the way every other check against the stack is run, and a
// person who has started the stack has already set them. A missing one ends
// the capture rather than defaulting to a guess, because a capture that dialled
// an address nobody named would commit a descriptor of a server nobody chose.
func addresses(d remoteDriver) ([]string, error) {
	raw := strings.TrimSpace(os.Getenv(d.AddressFrom))
	if raw == "" {
		return nil, fmt.Errorf(
			"%s is not set, and a capture of %s needs the address of a running backend; start dev/integration/compose.yml and export the addresses 'make integration' sets",
			d.AddressFrom, d.Key)
	}

	var addrs []string
	for entry := range strings.SplitSeq(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		name, addr, named := strings.Cut(entry, "=")
		if !named {
			addrs = append(addrs, entry)
			continue
		}
		if d.Server == "" || name == d.Server {
			addrs = append(addrs, addr)
		}
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf(
			"%s names no server called %q, so there is nothing to capture %s against",
			d.AddressFrom, d.Server, d.Key)
	}
	return addrs, nil
}

// dirtyTree says whether the tree a capture ran from had uncommitted changes.
//
// A dirty capture is recorded rather than refused: a person iterating on a
// driver wants to see what it now says, and the snapshot says plainly that it
// was not taken from a clean tree.
func dirtyTree() bool {
	status, err := exec.Command("git", "status", "--porcelain").Output()
	if err != nil {
		return true
	}
	return strings.TrimSpace(string(status)) != ""
}

// A descriptor needs its committed baseline even when the working tree is dirty.
func captureRevision() (string, error) {
	revision, err := exec.Command("git", "rev-parse", "--verify", "HEAD^{commit}").Output()
	if err != nil {
		return "", fmt.Errorf("capture requires a committed source revision: %w", err)
	}
	return strings.TrimSpace(string(revision)), nil
}
