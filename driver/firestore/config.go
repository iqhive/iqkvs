package firestore

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	vkit "cloud.google.com/go/firestore/apiv1"
	"google.golang.org/api/option"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// KeyEncoding names how a key becomes a document ID.
//
// A document ID must be valid UTF-8 of at most 1500 bytes, without '/', and not
// ".", ".." or a name of the form __x__, so an arbitrary byte key cannot be one
// verbatim. The two encodings put a fixed "k" in front of an encoding whose
// alphabet is in ASCII order, which keeps the keys' byte order in the IDs'
// order, makes the empty key representable and keeps every ID out of the
// reserved forms. KeyEncodingRaw uses the key itself, so that other software
// addresses a document by its natural key, and refuses every key that is not a
// valid ID.
type KeyEncoding string

// The key encodings.
const (
	// KeyEncodingDefault is the zero value, which is KeyEncodingSortedBase64.
	KeyEncodingDefault KeyEncoding = ""
	// KeyEncodingSortedBase64 is "k" followed by base64 over the alphabet
	// -0-9A-Z_a-z, unpadded, which holds keys of up to 1124 bytes.
	KeyEncodingSortedBase64 KeyEncoding = "sortedbase64"
	// KeyEncodingHex is "k" followed by lowercase hexadecimal, which holds
	// keys of up to 749 bytes and is readable in the console.
	KeyEncodingHex KeyEncoding = "hex"
	// KeyEncodingRaw uses the key itself as the document ID, so that other
	// software addresses a document by its natural key. Keys must be valid
	// UTF-8 of 1 to 1500 bytes, without '/', not "." or "..", and not of the
	// form __x__ at five bytes or longer; any other key is refused before a
	// request is sent, and the store offers neither binary nor empty keys.
	// Scans keep the keys' byte order, which is the order Firestore keeps
	// string IDs in. Every string ID in the collection is in the store's key
	// space, so a write updates only the fields v, e and w and keeps any other
	// a document carries, and a document not in this driver's layout is
	// reported as corrupt. A collection keeps one encoding for its life.
	KeyEncodingRaw KeyEncoding = "raw"
)

// resolve returns the encoding the zero value stands for.
func (e KeyEncoding) resolve() KeyEncoding {
	if e == KeyEncodingDefault {
		return KeyEncodingSortedBase64
	}
	return e
}

// ReverseScan names how a reverse enumeration is served.
type ReverseScan string

// The reverse-scan modes.
const (
	// ReverseScanDefault is the zero value, which is ReverseScanAuto.
	ReverseScanDefault ReverseScan = ""
	// ReverseScanAuto asks the database at Open whether it serves a
	// descending key scan, and uses ReverseScanNative if it does and
	// ReverseScanOffset if it refuses.
	ReverseScanAuto ReverseScan = "auto"
	// ReverseScanNative is a descending query on the document name. Open
	// fails if the database refuses one.
	ReverseScanNative ReverseScan = "native"
	// ReverseScanOffset counts the range and reads its last page ascending
	// with an offset, every page at one read time. Firestore reads every
	// document it skips, so a page costs as much as the range below it.
	ReverseScanOffset ReverseScan = "offset"
	// ReverseScanRefuse offers no reverse walk, and so no ordered scan: a
	// range and a reverse walk are both refused, as the portable contract
	// requires of a store that does not claim an order.
	ReverseScanRefuse ReverseScan = "refuse"
)

// resolve returns the mode the zero value stands for.
func (r ReverseScan) resolve() ReverseScan {
	if r == ReverseScanDefault {
		return ReverseScanAuto
	}
	return r
}

// Client-side limits bound requests before they reach the server.
const (
	// maxDocumentBytes is the largest document, counted by the storage-size
	// formula: name, fields and a fixed 32 bytes.
	maxDocumentBytes = 1 << 20
	// maxFieldValueBytes is the largest bytes value one field holds.
	maxFieldValueBytes = 1<<20 - 89
	// maxDocumentNameBytes bounds a document's path, which is what a nested
	// collection path must leave room in.
	maxDocumentNameBytes = 6 << 10
	// maxProjectBytes and the database bounds are the names Google accepts.
	maxProjectBytes = 100

	// Bound serialized requests independently of server-side enforcement.
	maxRequestBytes = 10 << 20
	// Bound work per request and publish the same limit in the descriptor.
	maxBatchOps = 500

	defaultScanPage    = 256
	maxScanPage        = 10000
	defaultGetChunk    = 500
	maxGetChunk        = 1000
	defaultWriteChunk  = 500
	maxWriteChunk      = maxBatchOps
	defaultCASAttempts = 64
	maxCASAttempts     = 10000
	maxTxnAttempts     = 10000

	// scanPageBytes bounds the value bytes one scan page buffers, whatever
	// the page's document count, so that a page of large values does not
	// hold hundreds of megabytes.
	scanPageBytes = 16 << 20
)

// Config describes a Firestore-backed store.
//
//dsn:generate scheme=firestore
type Config struct {
	// ProjectID, DatabaseID and Collection name the collection that is this
	// store's whole keyspace. Construction opens it and creates nothing:
	// Firestore creates a collection when the first document is written to
	// it. In a connection string they are
	// firestore://project/database/collection, where the database is written
	// out, as (default) for the default one, and a nested collection is a
	// longer path with an odd number of segments.
	ProjectID string `dsn:"-"`
	// DatabaseID is the database; empty means (default).
	DatabaseID string `dsn:"-"`
	// Collection is a collection ID, or a slash-separated path with an odd
	// number of segments naming a collection under a document.
	Collection string `dsn:"-"`

	// KeyEncoding is how a key becomes a document ID: sortedbase64 unless
	// set, hex, or raw.
	KeyEncoding KeyEncoding `dsn:"keys,enum=sortedbase64|hex|raw"`

	// ReverseScan is how a reverse enumeration is served: auto unless set,
	// native, offset, or refuse.
	ReverseScan ReverseScan `dsn:"reverse,enum=auto|native|offset|refuse"`

	// Emulator is the address of a Firestore emulator, and setting it turns
	// off transport security and authentication and sends the emulator's
	// owner credential, so that security rules are skipped. That is what an
	// emulator needs and nothing else should have. The address must be on this
	// machine's loopback interface unless InsecurePlaintext is set, and the
	// startup log record says emulator=true. A connection string can set it,
	// as emulator=, which is the one way a connection string turns transport
	// security off, and only for a loopback address, because it cannot set
	// InsecurePlaintext.
	//
	// FIRESTORE_EMULATOR_HOST never configures this driver: the client it
	// uses does not read the variable, and the driver never connects to the
	// address it holds. Open refuses, before any request, when the variable is
	// set and Emulator is empty, because a program that sets it expects an
	// emulator and would otherwise reach production with its default
	// credentials. The refusal covers a lent Client and a connection lent in
	// ClientOptions too, beside which Emulator cannot be set, so for those the
	// variable has to be unset. Reading it only to refuse is the one named
	// exception to the rule that a constructor reads no environment variable.
	Emulator string `dsn:"emulator"`
	// InsecurePlaintext permits an emulator on a host other than this
	// machine.
	//
	// An emulator connection has no transport security and no
	// authentication, so every key and value crosses the network in cleartext
	// to whatever answers at that address. It is named for what it costs, and
	// it is a field of Go source rather than a connection-string parameter, so
	// that it is set where a reviewer reads it. The startup log record says
	// insecure_plaintext=true when it is in use.
	InsecurePlaintext bool `dsn:"-"`

	// Client lends a client the caller built. The store never closes it, and
	// setting it beside ClientOptions, Emulator or InsecurePlaintext is
	// refused, because none of them would reach anything.
	//
	// A lent client keeps its own call options and logger, so its library
	// request logging, which writes keys and values, and its connection's own
	// gRPC retry policy are the lender's to configure.
	Client *vkit.Client `dsn:"-"`
	// ClientOptions are passed to the client library: credentials, an
	// endpoint, a quota project, a gRPC connection. A connection string cannot
	// carry them. The driver appends its own after them, which keep the
	// library's request logging and its OpenTelemetry spans off and, on a
	// connection the library dials, gRPC's own retries.
	//
	// A connection lent with option.WithGRPCConn is the caller's, as a lent
	// client is: Close and a failed Open leave it open, and its transport
	// security, its gRPC retry policy and its interceptors are the caller's
	// to configure, and the startup log record says lent_connection=true.
	// Setting one beside Emulator is refused, because the emulator connection
	// would replace it.
	ClientOptions []option.ClientOption `dsn:"-"`

	// ScanPage is how many documents one query of a scan asks for.
	ScanPage int `dsn:"scanpage"`
	// GetChunk is how many document names one batch read carries.
	GetChunk int `dsn:"getchunk"`
	// WriteChunk is how many writes one non-atomic batch write carries.
	WriteChunk int `dsn:"writechunk"`
	// CASAttempts bounds every loop that reads a document and writes it on
	// the condition that it has not changed.
	CASAttempts int `dsn:"casattempts"`
	// TxnAttempts bounds how many times a transaction's function is run when
	// Firestore aborts it.
	TxnAttempts int `dsn:"txnattempts"`

	// MaxValueBytes narrows the largest value accepted, and can never raise
	// it above what a document holds.
	MaxValueBytes int64 `dsn:"maxvalue,size"`

	// OpenTimeout bounds the checks Open makes of the database.
	OpenTimeout time.Duration `dsn:"opentimeout"`

	// Name is an optional label for the descriptor, so that two stores in
	// one process can be told apart.
	Name string `dsn:"name"`

	// Clock is the time expiry is judged against. Nil means time.Now.
	Clock func() time.Time `dsn:"-"`

	// Logger receives the store's lifecycle events. Nil logs nothing.
	Logger *slog.Logger `dsn:"-"`
}

// String renders the effective configuration with its credentials left out.
//
// The credentials this driver is given travel in ClientOptions, as an API key,
// a service account's JSON or a token source, and every option is rendered as
// its type and never as what it holds. The project, database and collection
// are not secrets.
func (c Config) String() string { return driverutil.Render(c) }

// GoString renders the same text for %#v.
func (c Config) GoString() string { return driverutil.Render(c) }

// LogValue renders the same text for log/slog, whose JSON handler would
// otherwise marshal the value rather than format it.
func (c Config) LogValue() slog.Value { return slog.StringValue(driverutil.Render(c)) }

// Format renders the same text under every verb a printer has, which closes
// the path package fmt takes when a verb does not suit the value.
func (c Config) Format(f fmt.State, verb rune) {
	driverutil.FormatRedacted(f, verb, driverutil.Render(c))
}

// MarshalJSON renders the same text for encoding/json, which would otherwise
// write what each client option holds.
func (c Config) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(driverutil.Render(c)) }

// invalid builds a refusal of the configuration.
func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: firestore: "+format, append([]any{iqkvs.ErrInvalidArgument}, args...)...)
}

// Validate reports a configuration that cannot be used. It never quotes a
// credential.
func (c Config) Validate() error {
	if err := validProject(c.ProjectID); err != nil {
		return err
	}
	if err := validDatabase(c.DatabaseID); err != nil {
		return err
	}
	segments, err := collectionSegments(c.Collection)
	if err != nil {
		return err
	}
	switch c.KeyEncoding {
	case KeyEncodingDefault, KeyEncodingSortedBase64, KeyEncodingHex, KeyEncodingRaw:
	default:
		return invalid("KeyEncoding must be sortedbase64, hex or raw")
	}
	switch c.ReverseScan {
	case ReverseScanDefault, ReverseScanAuto, ReverseScanNative, ReverseScanOffset, ReverseScanRefuse:
	default:
		return invalid("ReverseScan must be auto, native, offset or refuse")
	}
	keys := newCodec(c.KeyEncoding.resolve())
	idLen := keys.prefixLen() + keys.maxIDBytes()
	if nameBytes(segments, idLen) > maxDocumentNameBytes {
		return invalid("the collection path leaves no room for a document ID in a document name of at most %d bytes",
			maxDocumentNameBytes)
	}
	for _, b := range []struct {
		what     string
		got, max int
	}{
		{"ScanPage", c.ScanPage, maxScanPage},
		{"GetChunk", c.GetChunk, maxGetChunk},
		{"WriteChunk", c.WriteChunk, maxWriteChunk},
		{"CASAttempts", c.CASAttempts, maxCASAttempts},
		{"TxnAttempts", c.TxnAttempts, maxTxnAttempts},
	} {
		if b.got < 0 || b.got > b.max {
			return invalid("%s is %d; it must be between 1 and %d, or 0 for the default", b.what, b.got, b.max)
		}
	}
	limit := int64(maxValueFor(segments, idLen, true))
	if c.MaxValueBytes < 0 || c.MaxValueBytes > limit {
		return invalid("MaxValueBytes is %d; a document in this collection holds a value of at most %d bytes",
			c.MaxValueBytes, limit)
	}
	if c.OpenTimeout < 0 {
		return invalid("OpenTimeout is negative")
	}
	if c.Client != nil {
		if err := driverutil.RefuseUnreadFields(driverName, c, lentClientFields()); err != nil {
			return err
		}
	}
	if c.Emulator != "" && lendsConnection(c.ClientOptions) {
		return invalid("ClientOptions lend a gRPC connection and Emulator dials one; set one of them")
	}
	return c.checkEmulator()
}

// lentClientFields are the fields a store over a lent client still reads.
// Every other field describes how to build a client, and reaches nothing.
func lentClientFields() []string {
	return []string{
		"ProjectID", "DatabaseID", "Collection", "KeyEncoding", "ReverseScan", "Client",
		"ScanPage", "GetChunk", "WriteChunk", "CASAttempts", "TxnAttempts", "MaxValueBytes",
		"OpenTimeout", "Name", "Clock", "Logger",
	}
}

// checkEmulator refuses an emulator on another machine unless the
// configuration permits one.
func (c Config) checkEmulator() error {
	if c.Emulator == "" || c.InsecurePlaintext || driverutil.IsLoopbackHost(driverutil.HostOf(c.Emulator)) {
		return nil
	}
	return invalid("the emulator is on a host other than this machine, and an emulator connection " +
		"has no transport security and no authentication, so every key and value would cross the network in cleartext; " +
		"set InsecurePlaintext to accept that")
}

// validProject accepts a Google Cloud project ID, including the legacy
// domain-scoped form, which carries a '.' and a ':'.
func validProject(p string) error {
	if p == "" {
		return invalid("the project is empty")
	}
	if len(p) > maxProjectBytes {
		return invalid("the project is not a project ID: at most %d bytes", maxProjectBytes)
	}
	for i := range len(p) {
		switch ch := p[i]; {
		case ch >= 'a' && ch <= 'z', ch >= '0' && ch <= '9', ch == '-', ch == '.', ch == ':':
		default:
			return invalid("the project is not a project ID: lowercase letters, digits, '-', '.' and ':' only")
		}
	}
	return nil
}

// validDatabase accepts (default), the empty string meaning it, and a named
// database: four to sixty-three of [a-z0-9-], beginning with a letter and
// ending with a letter or a digit.
func validDatabase(d string) error {
	if d == "" || d == defaultDatabase {
		return nil
	}
	bad := len(d) < 4 || len(d) > 63 || d[0] < 'a' || d[0] > 'z' || d[len(d)-1] == '-'
	for i := 0; !bad && i < len(d); i++ {
		switch ch := d[i]; {
		case ch >= 'a' && ch <= 'z', ch >= '0' && ch <= '9', ch == '-':
		default:
			bad = true
		}
	}
	if bad {
		return invalid("the database is not (default) or a database ID: 4 to 63 of a-z, 0-9 and '-', " +
			"beginning with a letter and ending with a letter or a digit")
	}
	return nil
}

// defaultDatabase is the name of every project's first database.
const defaultDatabase = "(default)"

// collectionSegments splits a collection path and refuses one Firestore
// would: an even number of segments, which names a document, and a segment
// that is not a valid ID.
func collectionSegments(path string) ([]string, error) {
	if path == "" {
		return nil, invalid("the collection is empty")
	}
	segments := strings.Split(path, "/")
	if len(segments)%2 == 0 {
		return nil, invalid("the collection path has %d segments, which names a document; a collection has an odd number",
			len(segments))
	}
	for i, seg := range segments {
		if err := validSegment(seg); err != nil {
			return nil, invalid("segment %d of the collection path %s", i+1, err)
		}
	}
	return segments, nil
}

// validSegment says what is wrong with a collection or document ID, or
// returns nil.
func validSegment(seg string) error {
	switch {
	case seg == "":
		return errors.New("is empty")
	case len(seg) > 1500:
		return errors.New("is longer than 1500 bytes")
	case !utf8.ValidString(seg):
		return errors.New("is not valid UTF-8")
	case seg == "." || seg == "..":
		return errors.New("is . or .., which Firestore refuses")
	case len(seg) > 4 && strings.HasPrefix(seg, "__") && strings.HasSuffix(seg, "__"):
		return errors.New("has the reserved form __x__")
	}
	return nil
}

// normalise fills the defaults.
func (c Config) normalise() Config {
	if c.DatabaseID == "" {
		c.DatabaseID = defaultDatabase
	}
	c.KeyEncoding = c.KeyEncoding.resolve()
	c.ReverseScan = c.ReverseScan.resolve()
	if c.ScanPage == 0 {
		c.ScanPage = defaultScanPage
	}
	if c.GetChunk == 0 {
		c.GetChunk = defaultGetChunk
	}
	if c.WriteChunk == 0 {
		c.WriteChunk = defaultWriteChunk
	}
	if c.CASAttempts == 0 {
		c.CASAttempts = defaultCASAttempts
	}
	if c.TxnAttempts == 0 {
		c.TxnAttempts = iqkvs.DefaultTxnMaxAttempts
	}
	if c.OpenTimeout == 0 {
		c.OpenTimeout = driverutil.DefaultHealthTimeout
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}
	return c
}
