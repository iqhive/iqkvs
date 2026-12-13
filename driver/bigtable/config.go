package bigtable

import (
	"fmt"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/api/option"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The incumbent's layout, which is this driver's default because reading what
// the incumbent wrote is the reason the driver exists. NewKVSBigTable in the
// incumbent's storage_bigtable.go:25 passes these two names.
const (
	DefaultFamily    = "cfn"
	DefaultQualifier = "cn"
	// DefaultCounterQualifier is where counters live when the counter
	// qualifier is not the value qualifier, which is the default.
	DefaultCounterQualifier = "ctr"
)

// Bigtable's own limits, as Google documents them: a row key of at most four
// kilobytes and a cell of at most a hundred megabytes. The value limit this
// driver defaults to is smaller than the cell limit, because Google's
// guidance is to keep a cell under ten megabytes and a larger one is a
// problem long before it is refused.
const (
	maxKeyBytes          = 4 << 10
	maxCellBytes         = 100 << 20
	defaultMaxValueBytes = 10 << 20
	defaultScanPage      = 256
	maxScanPage          = 10000
	defaultBulkChunk     = 1000
	maxBulkChunk         = 100000
)

// Config describes a Bigtable-backed store.
//
//dsn:generate scheme=bigtable
type Config struct {
	// Project, Instance and Table name the table. Construction opens it and
	// creates nothing: provisioning is examples/bigtable-admin's job. In a
	// connection string they are bigtable://project/instance/table, which is
	// the incumbent's location string with a scheme in front.
	Project  string `dsn:"-"`
	Instance string `dsn:"-"`
	Table    string `dsn:"-"`

	// Family and Qualifier are the column values are stored in: the
	// incumbent's cfn and cn unless set.
	Family    string `dsn:"family"`
	Qualifier string `dsn:"qualifier"`

	// CounterFamily and CounterQualifier are the column counters are kept
	// in, by Bigtable's own increment. They default to the value family and
	// DefaultCounterQualifier, so a counter and a value never share a
	// column; IncumbentCounters is the one exception.
	CounterFamily    string `dsn:"counterfamily"`
	CounterQualifier string `dsn:"counterqualifier"`

	// IncumbentCounters keeps counters in the value column, as the incumbent
	// did: its StorageIncrX increments the same family and column its values
	// live in (storage_bigtable.go:254). It exists to read and continue the
	// incumbent's counters, and the Bigtable counter layout is why it is not the default.
	IncumbentCounters bool `dsn:"incumbentcounters"`

	// AppProfile is the app profile requests are routed by. MultiCluster
	// says that profile routes to more than one cluster, which makes reads
	// eventually consistent; the driver cannot ask, so the caller says.
	AppProfile   string `dsn:"appprofile"`
	MultiCluster bool   `dsn:"multicluster"`

	// Emulator is the address of a Bigtable emulator, such as the gcloud
	// emulator or bttest, and setting it turns off authentication and
	// transport security. That is what an emulator needs and nothing else
	// should have. The address must be on this machine's loopback interface,
	// localhost, 127.0.0.1 or ::1, unless InsecurePlaintext is set, and the
	// startup log record says emulator=true.
	//
	// BIGTABLE_EMULATOR_HOST is read by the client library itself when
	// Emulator is empty, with the same effect. This driver reads no
	// environment variable, which is section 2's rule for a constructor, so
	// neither the loopback rule nor the startup record can see an emulator
	// named that way: that variable has no place where a production store is
	// opened.
	Emulator string `dsn:"emulator"`
	// InsecurePlaintext permits an emulator on a host other than this
	// machine.
	//
	// An emulator connection has no transport security and no
	// authentication, so every key and value crosses the network in cleartext
	// to whatever answers at that address. It is named for what it costs, as
	// InsecureSkipVerify is in the other drivers, and it is a field of Go
	// source rather than a connection-string parameter, so that it is set
	// where a reviewer reads it. The startup log record says
	// insecure_plaintext=true when it is in use.
	InsecurePlaintext bool `dsn:"-"`

	// ScanPage is how many rows one read of a scan asks for.
	ScanPage int `dsn:"scanpage"`
	// BulkChunk is how many rows one ApplyBulk carries; a larger batch is
	// sent as several.
	BulkChunk int `dsn:"bulkchunk"`

	// MaxValueBytes narrows the largest value accepted.
	MaxValueBytes int64 `dsn:"maxvalue,size"`

	// Name is an optional label for the descriptor, so that two stores in
	// one process can be told apart.
	Name string `dsn:"name"`

	// ClientOptions are passed to the client library: credentials, an
	// endpoint, a gRPC connection. A connection string cannot carry them.
	// Over a connection lent here a bulk write goes one row a request, because
	// the library cannot be kept from sending a whole bulk request twice there.
	ClientOptions []option.ClientOption `dsn:"-"`

	// OpenTimeout bounds the check Open makes that the table is there.
	OpenTimeout time.Duration `dsn:"opentimeout"`

	// Logger receives the store's lifecycle events. Nil logs nothing.
	Logger *slog.Logger `dsn:"-"`
}

// String renders the effective configuration with its credentials left out,
// which is what section 6 requires of a remote driver and what a program
// logs at startup.
//
// The credentials this driver is given travel in ClientOptions, as an API key,
// a service account's JSON or a token source, and every option is rendered as
// its type and never as what it holds: the renderer prints a value behind an
// interface as its dynamic type, because nothing has classified what is in it.
func (c Config) String() string { return driverutil.Render(c) }

// GoString renders the same text for %#v.
//
// The verb prints a value as Go source and there is no Go source for this value
// that is safe to print, so what it prints is the rendering instead. It is kept
// beside [Config.Format] because a caller may hold this type behind a
// fmt.GoStringer and ask it directly, and because the two must not disagree
// about what a safe rendering is.
func (c Config) GoString() string { return driverutil.Render(c) }

// LogValue renders the same text for log/slog.
//
// A handler is given the value rather than a string: the text handler formats
// it with a verb, which String covers, and the JSON handler marshals it, which
// String does not. Resolving to text before either of them runs is what closes
// the second, and every handler resolves.
func (c Config) LogValue() slog.Value { return slog.StringValue(driverutil.Render(c)) }

// Format renders the same text under every verb a printer has.
//
// It is the method that decides this type. Package fmt consults a Stringer for
// %v, %s, %q, %x and %X and a GoStringer for %#v, and answers every other verb
// by reporting the value the verb did not suit, which restarts the walk with
// every method turned off and reaches what each client option holds. A
// Formatter is consulted first and for every verb; [driverutil.FormatRedacted]
// says what each verb then prints.
func (c Config) Format(f fmt.State, verb rune) {
	driverutil.FormatRedacted(f, verb, driverutil.Render(c))
}

// MarshalJSON renders the same text for encoding/json.
//
// A program that dumps its whole configuration as JSON at startup reaches none
// of the printing methods, and what package encoding/json writes of a client
// option is what it holds: an API key as a string and a credentials file as
// base64. What is given up is a JSON round trip through this type, which
// nothing needs, since a client option has no JSON form to read back.
func (c Config) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(driverutil.Render(c)) }

// Location is the three names a table is found by.
type Location struct {
	Project, Instance, Table string
}

// ParseLocation reads the incumbent's location string, project/instance/table.
//
// It is the incumbent's format and the incumbent's rule, with the incumbent's
// silence about bad names made into refusals: each part must be present, and
// each must be a name Bigtable could have given.
func ParseLocation(s string) (Location, error) {
	parts := strings.Split(s, "/")
	if len(parts) != 3 {
		return Location{}, fmt.Errorf(
			"%w: bigtable: a location is project/instance/table and this one has %d parts",
			iqkvs.ErrInvalidArgument, len(parts))
	}
	loc := Location{Project: parts[0], Instance: parts[1], Table: parts[2]}
	if err := loc.validate(); err != nil {
		return Location{}, err
	}
	return loc, nil
}

// String writes a location back in the form ParseLocation reads.
func (l Location) String() string { return l.Project + "/" + l.Instance + "/" + l.Table }

func (l Location) validate() error {
	for _, part := range []struct{ what, name string }{
		{"project", l.Project}, {"instance", l.Instance}, {"table", l.Table},
	} {
		if part.name == "" {
			return fmt.Errorf("%w: bigtable: the %s is empty", iqkvs.ErrInvalidArgument, part.what)
		}
		if !resourceName(part.name) {
			return fmt.Errorf("%w: bigtable: the %s is not a name Bigtable accepts: letters, digits, '-', '_', '.' and ':' only",
				iqkvs.ErrInvalidArgument, part.what)
		}
	}
	return nil
}

// resourceName reports whether s is made of the characters project, instance
// and table names are made of. A domain-scoped project such as
// example.com:project has a colon.
func resourceName(s string) bool {
	if len(s) > 128 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '-', c == '_', c == '.', c == ':':
		default:
			return false
		}
	}
	return true
}

// familyName reports whether s is a column family name: Bigtable's rule is
// [-_.a-zA-Z0-9]+.
func familyName(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_', c == '.':
		default:
			return false
		}
	}
	return true
}

// qualifierName reports whether s is a qualifier this driver accepts.
//
// Bigtable allows any bytes in a qualifier. This driver allows printable ASCII,
// because a qualifier is matched by a regular-expression filter, and a
// qualifier of printable ASCII is one whose quoting is exact whatever mode the
// server's expression engine reads bytes in.
func qualifierName(s string) bool {
	if s == "" || len(s) > 256 {
		return false
	}
	for i := range len(s) {
		if c := s[i]; c < 0x21 || c > 0x7e {
			return false
		}
	}
	return true
}

// Validate reports a configuration that cannot be used.
func (c Config) Validate() error {
	if err := (Location{Project: c.Project, Instance: c.Instance, Table: c.Table}).validate(); err != nil {
		return err
	}
	n := c.normalise()
	for _, f := range []struct{ what, name string }{{"Family", n.Family}, {"CounterFamily", n.CounterFamily}} {
		if !familyName(f.name) {
			return fmt.Errorf("%w: bigtable: %s is not a column family name: letters, digits, '-', '_' and '.' only",
				iqkvs.ErrInvalidArgument, f.what)
		}
	}
	for _, q := range []struct{ what, name string }{{"Qualifier", n.Qualifier}, {"CounterQualifier", n.CounterQualifier}} {
		if !qualifierName(q.name) {
			return fmt.Errorf("%w: bigtable: %s must be printable ASCII with no spaces",
				iqkvs.ErrInvalidArgument, q.what)
		}
	}
	sameColumn := n.CounterFamily == n.Family && n.CounterQualifier == n.Qualifier
	switch {
	case c.IncumbentCounters && (c.CounterFamily != "" && c.CounterFamily != n.Family ||
		c.CounterQualifier != "" && c.CounterQualifier != n.Qualifier):
		return fmt.Errorf("%w: bigtable: IncumbentCounters keeps counters in the value column, so the counter column cannot be set to another",
			iqkvs.ErrInvalidArgument)
	case !c.IncumbentCounters && sameColumn:
		return fmt.Errorf("%w: bigtable: the counter column is the value column; set IncumbentCounters if that is meant",
			iqkvs.ErrInvalidArgument)
	}
	if c.ScanPage < 0 || c.ScanPage > maxScanPage {
		return fmt.Errorf("%w: bigtable: ScanPage is %d; it must be between 1 and %d",
			iqkvs.ErrInvalidArgument, c.ScanPage, maxScanPage)
	}
	if c.BulkChunk < 0 || c.BulkChunk > maxBulkChunk {
		return fmt.Errorf("%w: bigtable: BulkChunk is %d; it must be between 1 and %d",
			iqkvs.ErrInvalidArgument, c.BulkChunk, maxBulkChunk)
	}
	if c.MaxValueBytes < 0 || c.MaxValueBytes > maxCellBytes {
		return fmt.Errorf("%w: bigtable: MaxValueBytes is %d; a cell holds at most %d",
			iqkvs.ErrInvalidArgument, c.MaxValueBytes, maxCellBytes)
	}
	if c.OpenTimeout < 0 {
		return fmt.Errorf("%w: bigtable: OpenTimeout is negative", iqkvs.ErrInvalidArgument)
	}
	return c.checkEmulator(c.Emulator)
}

// checkEmulator refuses an emulator on another machine unless the
// configuration permits one.
func (c Config) checkEmulator(address string) error {
	if address == "" || c.InsecurePlaintext || driverutil.IsLoopbackHost(driverutil.HostOf(address)) {
		return nil
	}
	return fmt.Errorf("%w: bigtable: the emulator is on a host other than this machine, and an emulator connection "+
		"has no transport security and no authentication, so every key and value would cross the network in cleartext; "+
		"set InsecurePlaintext to accept that", iqkvs.ErrInvalidArgument)
}

// normalise fills the defaults.
func (c Config) normalise() Config {
	if c.Family == "" {
		c.Family = DefaultFamily
	}
	if c.Qualifier == "" {
		c.Qualifier = DefaultQualifier
	}
	if c.IncumbentCounters {
		c.CounterFamily, c.CounterQualifier = c.Family, c.Qualifier
	}
	if c.CounterFamily == "" {
		c.CounterFamily = c.Family
	}
	if c.CounterQualifier == "" {
		c.CounterQualifier = DefaultCounterQualifier
	}
	if c.ScanPage == 0 {
		c.ScanPage = defaultScanPage
	}
	if c.BulkChunk == 0 {
		c.BulkChunk = defaultBulkChunk
	}
	if c.MaxValueBytes == 0 {
		c.MaxValueBytes = defaultMaxValueBytes
	}
	if c.OpenTimeout == 0 {
		c.OpenTimeout = 10 * time.Second
	}
	return c
}
