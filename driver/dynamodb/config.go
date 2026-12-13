package dynamodb

import (
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The default schema, which section 33 asks the driver to document. A table
// has a string partition key and nothing else is declared: DynamoDB is
// schemaless below the key, so the other three are attributes every item this
// driver writes carries.
const (
	// AttrKey is the partition key, a string.
	AttrKey = "pk"
	// AttrValue is the value, a binary attribute.
	AttrValue = "v"
	// AttrVersion is the key's write counter, a number.
	AttrVersion = "ver"
	// AttrLife identifies this life of the key, a number chosen at random
	// when the key is created, so that a version token from before a
	// deletion never matches the key created again after it.
	AttrLife = "life"
	// AttrExpiry is the expiry in unix seconds, a number, and the attribute
	// the table's time to live should name.
	AttrExpiry = "exp"
)

// DynamoDB's own limits: a partition key of 2048 bytes, an item of 400
// kilobytes, twenty-five writes to a BatchWriteItem, a hundred reads to a
// BatchGetItem and a hundred items to a transaction.
const (
	maxKeyBytes    = 2048
	maxItemBytes   = 400 * 1024
	itemOverhead   = 128
	maxBatchWrites = 25
	maxBatchReads  = 100
	maxTransact    = 100
)

// Config describes a store over one DynamoDB table.
//
//dsn:generate scheme=dynamodb
type Config struct {
	// Region is the table's region.
	Region string `dsn:"@host"`
	// Table is the table. Construction opens it and creates nothing.
	Table string `dsn:"@path"`

	// Endpoint overrides the service endpoint, for DynamoDB Local. An
	// http:// endpoint is accepted on this machine's loopback interface,
	// localhost, 127.0.0.1 or ::1, and refused on any other host unless
	// InsecurePlaintext is set. The same rule holds the SDK configuration's
	// own BaseEndpoint, which config.LoadDefaultConfig fills from
	// AWS_ENDPOINT_URL, when Endpoint does not replace it.
	Endpoint string `dsn:"endpoint"`
	// InsecurePlaintext permits an http:// endpoint on a host other than this
	// machine.
	//
	// A request to DynamoDB is signed rather than encrypted, so over plain
	// HTTP every key and value, and the session token of temporary
	// credentials, crosses the network in cleartext, and a signed request can
	// be replayed by whoever saw it within the signature's lifetime. It is
	// named for what it costs, as InsecureSkipVerify is in the other drivers,
	// and it is a field of Go source rather than a connection-string parameter,
	// so that it is set where a reviewer reads it. The startup log record says
	// insecure_plaintext=true when it is in use.
	InsecurePlaintext bool `dsn:"-"`
	// ConsistentRead makes every read strongly consistent, which the
	// descriptor follows: without it, a read may not see a write that has
	// returned.
	ConsistentRead bool `dsn:"consistent"`

	// AWS is the SDK configuration: credentials, retries, the HTTP client.
	// Its retries apply to reads. A write is sent once whatever it says,
	// because a write that was applied and whose reply was lost must not be
	// sent again, and the same holds for a lent Client.
	// A connection string cannot carry it. Nil loads nothing from the
	// environment on the caller's behalf; the caller builds it, usually with
	// the SDK's config.LoadDefaultConfig.
	AWS *aws.Config `dsn:"-"`
	// Client is a client to lend the store instead, which it does not close.
	Client *ddb.Client `dsn:"-"`

	// CASAttempts bounds the read-and-conditional-write loop Increment is
	// built on.
	CASAttempts int `dsn:"casattempts"`
	// Name is an optional label for the descriptor.
	Name string `dsn:"name"`
	// Clock supplies the time an expiry is judged against. Nil is the wall
	// clock.
	Clock func() time.Time `dsn:"-"`
	// Logger receives the store's lifecycle events. Nil logs nothing.
	Logger *slog.Logger `dsn:"-"`
}

// String renders the effective configuration with its credentials left out,
// which is what section 6 requires of a remote driver and what a program
// logs at startup.
//
// The credentials this driver is given travel in the SDK configuration, as a
// credentials provider, and the renderer prints a value behind an interface as
// its dynamic type and never as what it holds. An endpoint is an address and
// is printed, with any credential written into its own text removed by
// [dsn.Redact], which is the one implementation of that in this repository.
func (c Config) String() string { return c.render() }

// GoString renders the same text for %#v.
//
// The verb prints a value as Go source and there is no Go source for this value
// that is safe to print, so what it prints is the rendering instead. It is kept
// beside [Config.Format] because a caller may hold this type behind a
// fmt.GoStringer and ask it directly, and because the two must not disagree
// about what a safe rendering is.
func (c Config) GoString() string { return c.render() }

// LogValue renders the same text for log/slog.
//
// A handler is given the value rather than a string: the text handler formats
// it with a verb, which String covers, and the JSON handler marshals it, which
// String does not. Resolving to text before either of them runs is what closes
// the second, and every handler resolves.
func (c Config) LogValue() slog.Value { return slog.StringValue(c.render()) }

// Format renders the same text under every verb a printer has.
//
// It is the method that decides this type. Package fmt consults a Stringer for
// %v, %s, %q, %x and %X and a GoStringer for %#v, and answers every other verb
// by reporting the value the verb did not suit, which restarts the walk with
// every method turned off, follows the pointer to the SDK configuration and
// prints the secret access key and session token of static credentials. A
// Formatter is consulted first and for every verb; [driverutil.FormatRedacted]
// says what each verb then prints.
func (c Config) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, c.render()) }

// MarshalJSON renders the same text for encoding/json.
//
// What is given up is a JSON round trip through this type, which nothing
// needs: the SDK configuration has no JSON form to read back, and a
// configuration is written down as a connection string.
func (c Config) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(c.render()) }

// render is the text every printing method returns.
func (c Config) render() string {
	c.Endpoint = dsn.Redact(c.Endpoint)
	if c.AWS != nil && c.AWS.BaseEndpoint != nil {
		sdk := c.AWS.Copy()
		endpoint := dsn.Redact(*sdk.BaseEndpoint)
		sdk.BaseEndpoint = &endpoint
		c.AWS = &sdk
	}
	return driverutil.Render(c)
}

// Validate reports a configuration that cannot be used.
func (c Config) Validate() error {
	if !tableName(c.Table) {
		return fmt.Errorf("%w: dynamodb: a table name is 3 to 255 of letters, digits, '_', '-' and '.'", iqkvs.ErrInvalidArgument)
	}
	if c.Client == nil && c.AWS == nil && c.Region == "" {
		return fmt.Errorf("%w: dynamodb: name a region, or lend an SDK configuration or a client", iqkvs.ErrInvalidArgument)
	}
	if c.Endpoint != "" {
		u, err := url.Parse(c.Endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("%w: dynamodb: the endpoint is not an http or https URL", iqkvs.ErrInvalidArgument)
		}
		if u.User != nil {
			return fmt.Errorf("%w: dynamodb: the endpoint carries credentials; pass them in the SDK configuration", iqkvs.ErrInvalidArgument)
		}
	}
	if c.CASAttempts < 0 || c.CASAttempts > 10000 {
		return fmt.Errorf("%w: dynamodb: CASAttempts is %d; it must be between 1 and 10000", iqkvs.ErrInvalidArgument, c.CASAttempts)
	}
	if plaintext, loopback := c.plaintext(); plaintext && !loopback && !c.InsecurePlaintext {
		return fmt.Errorf("%w: dynamodb: the endpoint is plain http to a host other than this machine, so every key, "+
			"value and session token would cross the network in cleartext; use https, or set InsecurePlaintext to accept that",
			iqkvs.ErrInvalidArgument)
	}
	return nil
}

// plaintext reports whether the store this configuration builds dials plain
// HTTP, and whether it dials it to this machine's loopback interface.
//
// The endpoint is Endpoint when it is set, because it replaces everything
// else, and otherwise the SDK configuration's BaseEndpoint. A lent client was
// built by the caller, whose endpoint this driver does not read.
func (c Config) plaintext() (plaintext, loopback bool) {
	if c.Client != nil {
		return false, false
	}
	endpoint := c.Endpoint
	if endpoint == "" && c.AWS != nil && c.AWS.BaseEndpoint != nil {
		endpoint = *c.AWS.BaseEndpoint
	}
	u, err := url.Parse(endpoint)
	if err != nil || !strings.EqualFold(u.Scheme, "http") {
		return false, false
	}
	return true, driverutil.IsLoopbackHost(u.Hostname())
}

func (c Config) normalise() Config {
	if c.CASAttempts == 0 {
		c.CASAttempts = 64
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}
	return c
}

// tableName is DynamoDB's rule for a table: [a-zA-Z0-9_.-]{3,255}.
func tableName(s string) bool {
	if len(s) < 3 || len(s) > 255 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '-', c == '.':
		default:
			return false
		}
	}
	return true
}
