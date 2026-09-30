package firestore

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"time"

	vkit "cloud.google.com/go/firestore/apiv1"
	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// driverName is what appears in errors, descriptors and version tokens.
const driverName = "firestore"

// Store is a Firestore-backed key-value store over one collection.
//
// A key is a document whose ID is the key's order-preserving encoding, with
// the value in the bytes field v, the expiry in the timestamp field e and a
// fresh write nonce in w, so that every write moves the update time. A
// conditional write is a commit carrying a precondition on the document's
// existence or its update time, which Firestore checks and applies in one
// step; where the condition also has to say that a lapsed document is absent,
// which the server cannot test, the driver reads first and commits on the
// update time it read.
type Store struct {
	// cfg is held behind a pointer rather than by value, which is what keeps
	// the credentials in ClientOptions out of a log: package fmt will not ask
	// anything it reached through an unexported field to describe itself, and
	// prints a pointer below the top level as an address.
	cfg    *Config
	desc   iqkvs.Descriptor
	client *vkit.Client
	// conn is the emulator connection this store dialled, nil otherwise.
	conn *grpc.ClientConn
	// own says whether the store must close the client: not one lent in
	// Config.Client, and not one the store built over a connection lent in
	// Config.ClientOptions, because closing that client closes the
	// connection.
	own driverutil.Ownership
	// lentConn says ClientOptions lent the connection the client runs over.
	lentConn bool

	keys codec
	// database is projects/P/databases/D, documents its documents root,
	// parent the document a nested collection sits under (or the root),
	// collectionID the collection's last segment and collection its full
	// resource name.
	database, documents, parent, collectionID, collection string
	segments                                              []string
	storeTag                                              tag

	// reverse is the resolved reverse-scan mode: native, offset or refuse.
	reverse ReverseScan
	// exactLen says the Open probe found the expiry field queryable, so Len
	// can leave lapsed documents out.
	exactLen bool
	// maxValue is the largest value accepted, and maxBatchBytes the most key
	// and value bytes one atomic batch or transaction carries.
	maxValue, maxBatchBytes int

	// elapsed measures a scan's age on the monotonic clock. It is a field so
	// that a test can age a scan without waiting an hour.
	elapsed func(since time.Time) time.Duration

	closed sync.Once
	done   chan struct{}
}

// Open connects to a collection of a database that already exists.
//
// It creates nothing: not the database, not the collection, not an index or a
// TTL policy. It makes a bounded set of read-only checks: that the database is
// there, reachable and in Native mode and that the first document of the key
// space was not written under another key encoding, whether it serves a
// descending key scan when the configuration lets that decide the reverse
// mode, and whether the expiry field is queryable, which decides whether Len
// is exact.
//
// Before any of that it refuses, with ErrInvalidArgument, when the
// FIRESTORE_EMULATOR_HOST environment variable is set and Config.Emulator is
// empty: a program that sets the variable expects an emulator, and this
// driver never connects to the address it holds.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := refuseEmulatorVariable(cfg); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	if err := ctx.Err(); err != nil {
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err, driverutil.Classify(err, false, false))
	}

	client, conn, own, err := dial(ctx, cfg)
	if err != nil {
		return nil, err
	}
	s := newStore(cfg, client, conn, own)
	s.lentConn = cfg.Client == nil && lendsConnection(cfg.ClientOptions)

	pctx, cancel := context.WithTimeout(ctx, cfg.OpenTimeout)
	defer cancel()
	if err := s.probe(pctx); err != nil {
		_ = s.release()
		return nil, err
	}
	s.desc = s.descriptor()
	if cfg.Logger != nil {
		cfg.Logger.Info("opened a firestore store", "driver", driverName,
			"project", cfg.ProjectID, "database", cfg.DatabaseID, "collection", cfg.Collection,
			"keys", string(cfg.KeyEncoding), "reverse", string(s.reverse), "exact_len", s.exactLen,
			"lent_client", cfg.Client != nil,
			"lent_connection", s.lentConn,
			"emulator", cfg.Emulator != "",
			"insecure_plaintext", cfg.Emulator != "" && !driverutil.IsLoopbackHost(driverutil.HostOf(cfg.Emulator)))
	}
	return s, nil
}

// dial builds the client: the lent one, an emulator connection, or the
// library's own connection to Firestore over TLS.
//
// Every client this driver builds gets a logger that discards and has the
// library's telemetry off, both last so that they win. The generated client
// logs whole requests and responses, document names and values with them, when
// an environment variable asks it to; and the library otherwise puts an
// OpenTelemetry handler on the connection it dials, which records a span for
// every call to the application's global tracer provider with the server's
// message, which names the document and so the key, as the span's status.
// the telemetry contract says a driver emits no spans. Every connection it dials has
// gRPC's own retries off, which run below anything a call option can reach.
//
// A connection lent in ClientOptions is the caller's: the client built over
// it is not closed, because closing it closes the connection, and the
// connection's transport security, retry policy and interceptors are the
// caller's, as a lent client's are.
func dial(ctx context.Context, cfg Config) (*vkit.Client, *grpc.ClientConn, driverutil.Ownership, error) {
	if cfg.Client != nil {
		return cfg.Client, nil, driverutil.Borrowed, nil
	}
	quiet := []option.ClientOption{option.WithLogger(slog.New(slog.DiscardHandler)), option.WithTelemetryDisabled()}
	opts := append([]option.ClientOption(nil), cfg.ClientOptions...)
	var conn *grpc.ClientConn
	switch {
	case cfg.Emulator != "":
		var err error
		conn, err = grpc.NewClient("passthrough:///"+cfg.Emulator,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithPerRPCCredentials(emulatorCreds{}),
			grpc.WithDisableRetry())
		if err != nil {
			return nil, nil, driverutil.Borrowed, driverutil.Wrap(iqkvs.OpOpen, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		}
		// The connection carries the emulator's credential itself, and a
		// client handed a connection detects and adds no credentials of its
		// own, so ClientOptions carrying some are accepted and reach nothing.
		opts = append(opts, option.WithGRPCConn(conn))
	default:
		opts = append(opts, option.WithGRPCDialOption(grpc.WithDisableRetry()))
	}
	opts = append(opts, quiet...)
	client, err := vkit.NewClient(ctx, opts...)
	if err != nil {
		if conn != nil {
			_ = conn.Close()
		}
		return nil, nil, driverutil.Borrowed, driverutil.Wrap(iqkvs.OpOpen, driverName, err, classify(err, false, false))
	}
	if lendsConnection(cfg.ClientOptions) {
		return client, nil, driverutil.Borrowed, nil
	}
	return client, conn, driverutil.Owned, nil
}

// lendsConnection reports whether the options hand the client a gRPC
// connection of the caller's own, as option.WithGRPCConn does. That option's
// type is unexported, so it is recognised by what it carries, a
// *grpc.ClientConn, which no other option does; TestStubALentConnectionSurvivesClose
// fails if a library release changes that.
func lendsConnection(opts []option.ClientOption) bool {
	connType := reflect.TypeFor[*grpc.ClientConn]()
	for _, o := range opts {
		t := reflect.TypeOf(o)
		if t == nil {
			continue
		}
		if t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		if t.Kind() != reflect.Struct {
			continue
		}
		for field := range t.Fields() {
			if field.Type == connType {
				return true
			}
		}
	}
	return false
}

// newStore assembles a store over a client, before any probe.
func newStore(cfg Config, client *vkit.Client, conn *grpc.ClientConn, own driverutil.Ownership) *Store {
	segments := strings.Split(cfg.Collection, "/")
	s := &Store{
		cfg: driverutil.KeepConfig(cfg), client: client, conn: conn, own: own,
		keys:     newCodec(cfg.KeyEncoding),
		segments: segments,
		elapsed:  time.Since,
		done:     make(chan struct{}),
	}
	s.database = "projects/" + cfg.ProjectID + "/databases/" + cfg.DatabaseID
	s.documents = s.database + "/documents"
	s.parent = s.documents
	if len(segments) > 1 {
		s.parent += "/" + strings.Join(segments[:len(segments)-1], "/")
	}
	s.collectionID = segments[len(segments)-1]
	s.collection = s.documents + "/" + cfg.Collection
	s.storeTag = storeTagFor(s.collection, cfg.KeyEncoding)
	idLen := s.keys.prefixLen() + s.keys.maxIDBytes()
	s.maxValue = maxValueFor(segments, idLen, true)
	if cfg.MaxValueBytes > 0 {
		s.maxValue = min(s.maxValue, int(cfg.MaxValueBytes))
	}
	s.maxBatchBytes = maxRequestBytes - requestOverhead(s.database) - maxBatchOps*writeOverhead(len(s.collection)+1, s.keys)
	s.reverse = cfg.ReverseScan
	return s
}

// requestOverhead bounds what a commit request carries besides its writes:
// the database name, a transaction ID and their framing.
func requestOverhead(database string) int { return len(database) + 256 }

// writeOverhead bounds what one write in a commit carries besides its key's
// and its value's bytes: the document name's collection prefix, what the
// encoding adds to the longest key, the two field names, an expiry, a
// precondition, an update mask naming both, which every raw write carries,
// and every tag and length in between, and the nonce every write carries, its
// encoding byte, its field, its entry in a mask and their tags.
func writeOverhead(namePrefix int, c codec) int {
	const framing = 128
	const nonceWire = 2*len(fieldNonce) + nonceLen + 16
	return namePrefix + c.prefixLen() + c.maxIDBytes() - c.maxKeyBytes() + framing + nonceWire
}

// probe makes Open's read-only checks, all within one bound.
//
// Only the first decides reachability, and the first document it reads, if
// any, is held to the configured key encoding. The other two decide a capability
// level, so only the answers that answer their question decide anything: a
// descending query refused as a failed precondition or as unimplemented means
// the database has no descending key scan, and a count refused as a failed
// precondition means the expiry field is not indexed. Any other failure fails
// Open, because the descriptor is constant for the store's life, and one lost
// packet must not demote a capability for that long.
func (s *Store) probe(ctx context.Context) error {
	first, err := s.runQuery(ctx, s.pingQuery(false), nil)
	if err != nil {
		switch code, _ := grpcCode(err); code {
		case codes.NotFound:
			return driverutil.Wrap(iqkvs.OpOpen, driverName,
				invalid("the database %s does not exist; this driver creates nothing", s.cfg.DatabaseID),
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		case codes.FailedPrecondition:
			return driverutil.Wrap(iqkvs.OpOpen, driverName,
				invalid("the database %s is not a Native-mode database, which is the only mode this driver speaks", s.cfg.DatabaseID),
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		case codes.InvalidArgument:
			// The query is built from a validated configuration, so the
			// server is refusing the database, not the query: the
			// Datastore-mode emulator answers so. A production database in
			// that mode has not been probed, so both codes are refused.
			return driverutil.Wrap(iqkvs.OpOpen, driverName,
				invalid("the database %s refused a query of the Native-mode API, as a Datastore-mode database does on the emulator; this driver speaks only Native mode", s.cfg.DatabaseID),
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		default:
			return s.wrap(iqkvs.OpOpen, err, false)
		}
	}
	if err := s.refuseAnotherEncoding(first.docs); err != nil {
		return err
	}

	if s.reverse == ReverseScanAuto || s.reverse == ReverseScanNative {
		_, err := s.runQuery(ctx, s.pingQuery(true), nil)
		code, _ := grpcCode(err)
		switch {
		case err == nil:
			s.reverse = ReverseScanNative
		case code != codes.FailedPrecondition && code != codes.Unimplemented:
			return s.wrap(iqkvs.OpOpen, err, false)
		case s.reverse == ReverseScanNative:
			return driverutil.Wrap(iqkvs.OpOpen, driverName,
				invalid("this database refuses descending key scans, as a production database does until a __name__ descending index exists for the collection group; create one, or use reverse=offset or auto"),
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		default:
			s.reverse = ReverseScanOffset
		}
	}

	// The count has exactly the shape Len sends: the key space and the
	// expiry, so a backend that serves this serves Len.
	_, _, err = s.count(ctx, s.rangeQuery(s.keys.spaceLo(), s.keys.spaceHi(), lapsedBy(timestamppb.New(time.Unix(0, 0)))), nil)
	switch code, _ := grpcCode(err); {
	case err == nil:
		s.exactLen = true
	case code == codes.FailedPrecondition:
		s.exactLen = false
	default:
		return s.wrap(iqkvs.OpOpen, err, false)
	}
	return nil
}

// pingQuery reads at most one document of the key space, its name and its
// nonce and nothing else, ascending or descending.
func (s *Store) pingQuery(desc bool) *pb.StructuredQuery {
	q := project(ordered(s.rangeQuery(s.keys.spaceLo(), s.keys.spaceHi()), desc), fieldNonce)
	q.Limit = wrapInt(1)
	return q
}

// refuseAnotherEncoding fails Open when the first document of the key space
// was written under another key encoding, which is what a configuration
// switched on a collection that already holds documents looks like: a raw key
// such as kAB and an encoded key's ID can be the same document, so a
// collection keeps one encoding for its life. It costs no request of its own,
// and it is a best-effort check: it sees one document, and a store reading any
// other written under another encoding reports it as corrupt. A document that
// is not this driver's at all is left for the operations that read it to
// report.
//
// Under an encoded key it also refuses a first document whose w is the bare
// eight-byte nonce the driver's first commit wrote, before w named the
// encoding: every document that build wrote reads as corrupt now, and saying
// so at Open beats a scan that ends at the first of them. Under a raw key
// such a w is left to the reads, as any other software's document is, because
// that build had no raw mode and a raw collection is shared with other
// software by design.
func (s *Store) refuseAnotherEncoding(docs []*pb.Document) error {
	if len(docs) == 0 {
		return nil
	}
	if tag, ok := encodingTag(docs[0]); ok && tag != s.keys.tag() {
		return driverutil.Wrap(iqkvs.OpOpen, driverName,
			invalid("the collection holds documents written under another key encoding; a collection keeps one KeyEncoding for its life"),
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	if !s.keys.raw() && untagged(docs[0]) {
		return driverutil.Wrap(iqkvs.OpOpen, driverName,
			invalid("the collection holds documents written by an earlier build of this driver, whose w carries no key-encoding byte, "+
				"and which this build reads as corrupt; copy the keys into a new collection with that build, or delete the collection's documents"),
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	return nil
}

// New opens a store and returns it as an [iqkvs.ManagedStore]. A caller who
// wants the store to use a client of its own lends it in Config.Client. It is
// Open, so it refuses what Open refuses, FIRESTORE_EMULATOR_HOST set with no
// Emulator among them.
func New(ctx context.Context, cfg Config) (iqkvs.ManagedStore, error) {
	store, err := Open(ctx, cfg)
	if err != nil {
		// A nil *Store inside the interface would not be a nil interface.
		return nil, err
	}
	return store, nil
}

// String describes the store without the part of its configuration a log must
// not carry: the effective configuration as [Config.String] renders it, and
// who owns the client.
func (s *Store) String() string {
	return driverutil.RenderStore(driverName, s.cfg.String(), s.own)
}

// GoString renders the same text for %#v.
func (s *Store) GoString() string { return s.String() }

// LogValue renders the same text for log/slog, whose JSON handler would
// otherwise marshal the store rather than format it.
func (s *Store) LogValue() slog.Value { return slog.StringValue(s.String()) }

// Format renders the same description under every verb a printer has.
func (s *Store) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, s.String()) }

// Close releases the client and the connection the store built. A lent
// client, and a connection lent in ClientOptions, are the caller's and are
// left open. A scan in flight ends with ErrClosed at its next page.
func (s *Store) Close() error {
	var err error
	s.closed.Do(func() {
		close(s.done)
		err = s.release()
		if s.cfg.Logger != nil {
			s.cfg.Logger.Info("closed a firestore store", "driver", driverName, "collection", s.cfg.Collection)
		}
	})
	if err != nil {
		return driverutil.Wrap(iqkvs.OpClose, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}
	return nil
}

func (s *Store) release() error {
	err := s.own.Release(s.client.Close)
	if s.conn != nil {
		// The client closes a connection it was handed; closing it twice
		// says so and means nothing.
		if cerr := s.conn.Close(); cerr != nil && !strings.Contains(cerr.Error(), "closing") && err == nil {
			err = cerr
		}
	}
	return err
}

func (s *Store) isClosed() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// Descriptor returns the store's description of itself.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Ping reads at most one document name, as Open does. It never mutates.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.check(ctx, iqkvs.OpPing); err != nil {
		return err
	}
	if _, err := s.runQuery(ctx, s.pingQuery(false), nil); err != nil {
		return s.wrap(iqkvs.OpPing, err, false)
	}
	return nil
}

// Client returns the generated Firestore client, the escape hatch for
// everything the portable API does not cover. A client the store built belongs
// to it, and closing it closes the store's connection, which is the caller's
// own when ClientOptions lent it.
func (s *Store) Client() *vkit.Client { return s.client }

// Unwrap returns the client, typed as any.
func (s *Store) Unwrap() any { return s.client }

// CollectionName returns the full resource name of the store's collection,
// projects/P/databases/D/documents/C.
func (s *Store) CollectionName() string { return s.collection }

// DocumentName returns the full resource name of the document a key is stored
// in, so that code using the client directly can address it.
func (s *Store) DocumentName(key string) (string, error) {
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return "", err
	}
	return s.docName(key), nil
}

func (s *Store) docName(key string) string { return s.collection + "/" + s.keys.encode(key) }

func (s *Store) check(ctx context.Context, op iqkvs.Operation) error {
	if s.isClosed() {
		return driverutil.Closed(op, driverName)
	}
	if err := ctx.Err(); err != nil {
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, false, false))
	}
	return nil
}

func (s *Store) now() time.Time { return s.cfg.Clock() }

func (s *Store) limits() iqkvs.Limits {
	return iqkvs.Limits{
		MaxKeyBytes:   s.keys.maxKeyBytes(),
		MaxValueBytes: s.maxValue,
		MaxBatchOps:   maxBatchOps,
		MaxBatchBytes: s.maxBatchBytes,
		MaxTxnOps:     maxBatchOps,
	}
}

// validateKey refuses, before any request, a key longer than the encoding
// holds, and under a raw key one that is not a valid document ID: empty, not
// UTF-8, holding '/', "." or "..", or of the reserved form. Under an encoded
// key every other key, the empty one and any bytes at all, is encodable.
func (s *Store) validateKey(op iqkvs.Operation, key string) error {
	if err := driverutil.ValidateKey(op, driverName, key, s.limits(), !s.keys.raw()); err != nil {
		return err
	}
	if s.keys.raw() {
		if err := rawKeyErr(key); err != nil {
			return driverutil.Invalid(op, driverName, err)
		}
	}
	return nil
}

func (s *Store) validateWrite(op iqkvs.Operation, key string, value []byte, ttl time.Duration) error {
	if err := s.validateKey(op, key); err != nil {
		return err
	}
	if err := driverutil.ValidateValue(op, driverName, value, s.limits()); err != nil {
		return err
	}
	return refuseTTL(op, ttl)
}

// refuseTTL refuses a negative expiry, which is a caller's arithmetic mistake
// whatever store it reaches.
func refuseTTL(op iqkvs.Operation, ttl time.Duration) error {
	if ttl < 0 {
		return driverutil.Invalid(op, driverName, fmt.Errorf("%w: firestore: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	}
	return nil
}

// requirePositiveTTL refuses an expiry that is not strictly positive, for the
// operations whose whole purpose is to set one.
func requirePositiveTTL(op iqkvs.Operation, ttl time.Duration) error {
	if ttl <= 0 {
		return driverutil.Invalid(op, driverName, fmt.Errorf("%w: firestore: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	}
	return nil
}
