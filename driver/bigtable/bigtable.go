package bigtable

import (
	bt "cloud.google.com/go/bigtable"
	"context"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"
)

// driverName is what appears in errors and descriptors.
const driverName = "bigtable"

// Store is a Bigtable-backed key-value store over one table.
//
// A key is a row key. Its value is the latest cell of one column, the
// incumbent's cfn:cn unless configured, and its counter is the latest cell of
// another column, which Bigtable's own increment maintains as a big-endian
// signed 64-bit integer. Every write to a key is one row mutation, which
// Bigtable applies atomically, and a conditional write is a CheckAndMutate,
// which is the server comparing and writing in one step.
type Store struct {
	// cfg is held behind a pointer rather than by value, which is what keeps
	// the credentials in ClientOptions out of a log: package fmt will not ask
	// anything it reached through an unexported field to describe itself, and
	// prints a pointer below the top level as an address.
	// [driverutil.KeepConfig] is where the rule is written down.
	cfg    *Config
	desc   iqkvs.Descriptor
	client *bt.Client
	table  *bt.Table
	conn   *grpc.ClientConn

	// The filters every read uses, built once. value selects the latest cell
	// of the value column, counter the latest of the counter column, and
	// either the latest of both.
	value, counter, either bt.Filter

	closed sync.Once
	done   chan struct{}
}

// Open connects to a table that already exists.
//
// It creates nothing: not the table, not a family, not a garbage-collection
// policy. A table that is not there is an error here, with the name of the
// example that provisions one, rather than a store whose first write fails.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	if err := ctx.Err(); err != nil {
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err, driverutil.Classify(err, false, false))
	}

	opts := append([]option.ClientOption(nil), cfg.ClientOptions...)
	config := bt.ClientConfig{AppProfile: cfg.AppProfile, MetricsProvider: bt.NoopMetricsProvider{}}
	var conn *grpc.ClientConn
	if cfg.Emulator != "" {
		var err error
		conn, err = grpc.NewClient("passthrough:///"+cfg.Emulator,
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		}
		opts = append(opts, option.WithGRPCConn(conn))
	}

	client, err := bt.NewClientWithConfig(ctx, cfg.Project, cfg.Instance, config, opts...)
	if err != nil {
		if conn != nil {
			_ = conn.Close()
		}
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err, classify(err, false, false))
	}

	s := &Store{cfg: driverutil.KeepConfig(cfg), client: client, table: client.Open(cfg.Table), conn: conn, done: make(chan struct{})}
	s.value = latestOf(cfg.Family, cfg.Qualifier)
	s.counter = latestOf(cfg.CounterFamily, cfg.CounterQualifier)
	switch {
	case cfg.IncumbentCounters:
		s.either = s.value
	default:
		s.either = bt.InterleaveFilters(s.value, s.counter)
	}
	s.desc = s.descriptor()

	pctx, cancel := context.WithTimeout(ctx, cfg.OpenTimeout)
	defer cancel()
	if err := s.probe(pctx); err != nil {
		_ = s.release()
		if status, ok := grpcCode(err); ok && status == codeNotFound {
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName,
				fmt.Errorf("%w: bigtable: the table %s does not exist; this driver creates nothing; provision it with an administration client",
					iqkvs.ErrInvalidArgument, cfg.Table),
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		}
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err, classify(err, false, false))
	}
	if cfg.Logger != nil {
		cfg.Logger.Info("opened a bigtable store", "driver", driverName,
			"table", cfg.Table, "family", cfg.Family, "multicluster", cfg.MultiCluster,
			"emulator", cfg.Emulator != "",
			"insecure_plaintext", cfg.Emulator != "" && !driverutil.IsLoopbackHost(driverutil.HostOf(cfg.Emulator)))
	}
	return s, nil
}

// New opens a store and returns it as an [iqkvs.ManagedStore].
func New(ctx context.Context, cfg Config) (iqkvs.ManagedStore, error) {
	store, err := Open(ctx, cfg)
	if err != nil {
		// A nil *Store inside the interface would not be a nil interface.
		return nil, err
	}
	return store, nil
}

// latestOf is the filter for the latest cell of one column. Both names are
// quoted: a filter is a regular expression, and a qualifier with a '.' in it
// would otherwise match columns it does not name.
func latestOf(family, qualifier string) bt.Filter {
	return bt.ChainFilters(
		bt.FamilyFilter(regexp.QuoteMeta(family)),
		bt.ColumnFilter(regexp.QuoteMeta(qualifier)),
		bt.LatestNFilter(1),
	)
}

// probe reads at most one row of the table, which fails if the table is not
// there or the credentials cannot read it, and reads nothing it keeps.
func (s *Store) probe(ctx context.Context) error {
	return s.table.ReadRows(ctx, bt.InfiniteRange(""), func(bt.Row) bool { return false },
		bt.LimitRows(1), bt.RowFilter(bt.ChainFilters(bt.CellsPerRowLimitFilter(1), bt.StripValueFilter())))
}

// String describes the store without the part of its configuration a log must
// not carry: the effective configuration as [Config.String] renders it, and
// who owns the client, which is always this store, because Open builds it.
//
// It exists because the store keeps its configuration in an unexported field,
// and package fmt walks such a field without asking it anything, so a store
// printed with %v used to print what each client option held.
func (s *Store) String() string {
	return driverutil.RenderStore(driverName, s.cfg.String(), driverutil.Owned)
}

// GoString renders the same text for %#v, for the reason [Config.GoString]
// gives.
func (s *Store) GoString() string { return s.String() }

// LogValue renders the same text for log/slog, whose JSON handler would
// otherwise marshal the store rather than format it.
func (s *Store) LogValue() slog.Value { return slog.StringValue(s.String()) }

// Format renders the same description under every verb a printer has.
//
// String answers five verbs and GoString one, and every other verb took the
// path String describes and printed the configuration behind the pointer, the
// client options with it. A Formatter is consulted first and for every verb;
// [driverutil.FormatRedacted] says what each verb then prints.
func (s *Store) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, s.String()) }

// Close releases the client.
func (s *Store) Close() error {
	var err error
	s.closed.Do(func() {
		close(s.done)
		err = s.release()
		if s.cfg.Logger != nil {
			s.cfg.Logger.Info("closed a bigtable store", "driver", driverName, "table", s.cfg.Table)
		}
	})
	if err != nil {
		return driverutil.Wrap(iqkvs.OpClose, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}
	return nil
}

func (s *Store) release() error {
	err := s.client.Close()
	if s.conn != nil {
		// The client may already have closed a connection it was lent;
		// closing it twice says so and means nothing.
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

// Ping reads at most one row, as Open does.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.check(ctx, iqkvs.OpPing); err != nil {
		return err
	}
	if err := s.probe(ctx); err != nil {
		return s.wrap(iqkvs.OpPing, err, false)
	}
	return nil
}

// Client returns the Bigtable client, the escape hatch for everything the
// portable API does not cover. It belongs to the store: closing it closes the
// store's connection.
func (s *Store) Client() *bt.Client { return s.client }

// Table returns the table the store reads and writes.
func (s *Store) Table() *bt.Table { return s.table }

// Unwrap returns the client, typed as any.
func (s *Store) Unwrap() any { return s.client }

// Location returns the table's project, instance and name.
func (s *Store) Location() Location {
	return Location{Project: s.cfg.Project, Instance: s.cfg.Instance, Table: s.cfg.Table}
}

func (s *Store) check(ctx context.Context, op iqkvs.Operation) error {
	if s.isClosed() {
		return driverutil.Closed(op, driverName)
	}
	if err := ctx.Err(); err != nil {
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, false, false))
	}
	return nil
}

func (s *Store) limits() iqkvs.Limits {
	return iqkvs.Limits{MaxKeyBytes: maxKeyBytes, MaxValueBytes: int(s.cfg.MaxValueBytes), MaxBatchOps: s.cfg.BulkChunk}
}

// validateKey refuses what Bigtable would refuse after a round trip: the empty
// row key, and one longer than four kilobytes.
func (s *Store) validateKey(op iqkvs.Operation, key string) error {
	return driverutil.ValidateKey(op, driverName, key, s.limits(), false)
}

func (s *Store) validateWrite(op iqkvs.Operation, key string, value []byte) error {
	if err := s.validateKey(op, key); err != nil {
		return err
	}
	return driverutil.ValidateValue(op, driverName, value, s.limits())
}

// refuseTTL refuses an expiry. Bigtable has no per-key expiry, and a family's
// garbage-collection policy is not one: it applies to every cell in the
// family, it is enforced whenever compaction gets to it, and a read before
// then still returns the cell.
//
// A negative expiry is refused as invalid first, as every store refuses it,
// so that a caller's arithmetic mistake is reported as one whatever store it
// reaches.
func refuseTTL(op iqkvs.Operation, ttl time.Duration) error {
	switch {
	case ttl == 0:
		return nil
	case ttl < 0:
		return driverutil.Invalid(op, driverName, fmt.Errorf("%w: bigtable: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	default:
		return unsupported(op, "Bigtable has no per-key expiry, and a column family's garbage-collection policy is not one")
	}
}

// errNotAnInteger reports an increment of a key that holds a value.
func errNotAnInteger(op iqkvs.Operation, reason string) error {
	return driverutil.Wrap(op, driverName, fmt.Errorf("%w: bigtable: %s", iqkvs.ErrNotAnInteger, reason),
		driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
}

// Scheme is the connection-string scheme this driver answers to.
const Scheme = "bigtable"

// OpenDSN creates a store from a connection string such as
// bigtable://my-project/my-instance/my-table?family=cfn&qualifier=cn.
func OpenDSN(ctx context.Context, u dsn.URL) (iqkvs.Store, error) {
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		return nil, err
	}
	store, err := Open(ctx, cfg)
	if err != nil {
		// Open returns a *Store, and returning its nil one as it stands would
		// put a nil pointer inside an iqkvs.Store that is not itself nil,
		// which a caller's `if store != nil` on a failure path reads as a
		// store to close.
		return nil, err
	}
	return store, nil
}

// ConfigFromDSN builds a configuration from a connection string.
//
// The host is the project and the path is the instance and the table, which
// makes the string the incumbent's location with a scheme in front of it:
// bigtable://project/instance/table.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}
	if len(u.Hosts) != 1 {
		return Config{}, fmt.Errorf("%w: bigtable: the connection string names %d projects and needs one",
			iqkvs.ErrInvalidArgument, len(u.Hosts))
	}
	loc, err := ParseLocation(u.Hosts[0] + "/" + strings.TrimPrefix(u.Path, "/"))
	if err != nil {
		return Config{}, err
	}
	cfg.Project, cfg.Instance, cfg.Table = loc.Project, loc.Instance, loc.Table
	return cfg, nil
}

// Register adds this driver to a registry. Nothing registers at
// initialisation: a program that wants the driver reachable by string calls this.
func Register(r *dsn.Registry) error { return r.RegisterGrammar(OpenDSN, DSNGrammar()) }
