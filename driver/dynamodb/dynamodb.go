package dynamodb

import (
	"context"
	"errors"
	"fmt"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/ownedhttp"
	"log/slog"
	"net/http"
	"reflect"
	"sync"
	"time"
	"unicode/utf8"
)

// driverName is what appears in errors, descriptors and version tokens.
const driverName = "dynamodb"

// Store is a store over one DynamoDB table in the default schema.
type Store struct {
	// cfg is held behind a pointer rather than by value, which is what keeps
	// the credentials in the SDK configuration out of a log: package fmt will
	// not ask anything it reached through an unexported field to describe
	// itself, and prints a pointer below the top level as an address.
	// [driverutil.KeepConfig] is where the rule is written down.
	cfg    *Config
	desc   iqkvs.Descriptor
	client *ddb.Client
	// owned is the HTTP transport of a client this store built, whose
	// connections are the store's to close; it is nil when the caller lent
	// the client or the HTTP client, whose connections are the caller's.
	owned *ownedhttp.Transport
	// ttlEnabled records whether the table's time to live names the expiry
	// attribute, which decides whether a lapsed item is ever physically
	// removed. Reads treat it as absent either way.
	ttlEnabled bool

	closed sync.Once
	done   chan struct{}
}

// Open connects to a table that already exists, and checks that its key is
// the default schema's.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	if err := ctx.Err(); err != nil {
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err, driverutil.Classify(err, false, false))
	}
	client := cfg.Client
	var owned *ownedhttp.Transport
	if client == nil {
		base := aws.Config{}
		if cfg.AWS != nil {
			base = cfg.AWS.Copy()
		}
		if cfg.Region != "" {
			base.Region = cfg.Region
		}
		// The client keeps its provider by value and Client hands the client
		// to a caller, so the provider goes behind two pointers, which is what
		// package fmt prints as an address under every verb.
		base.Credentials = holdCredentials(base.Credentials)
		if base.HTTPClient == nil {
			// The SDK's own default client clones its transport whenever it
			// is asked for it, so the connections it keeps open can never be
			// closed by anybody. A client this store builds gets a transport
			// the store holds, with the SDK's defaults, and Close releases it.
			owned = ownedhttp.New(awshttp.NewBuildableClient().GetTransport())
			base.HTTPClient = &http.Client{Transport: owned}
		}
		client = ddb.NewFromConfig(base, func(o *ddb.Options) {
			if cfg.Endpoint != "" {
				o.BaseEndpoint = aws.String(cfg.Endpoint)
			}
		})
	}
	s := &Store{cfg: driverutil.KeepConfig(cfg), client: client, owned: owned, done: make(chan struct{})}
	opened := false
	defer func() {
		if !opened && owned != nil {
			owned.Close()
		}
	}()

	table, err := client.DescribeTable(ctx, &ddb.DescribeTableInput{TableName: aws.String(cfg.Table)})
	if err != nil {
		if errors.As(err, new(*types.ResourceNotFoundException)) {
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName,
				fmt.Errorf("%w: dynamodb: the table does not exist; this driver creates nothing", iqkvs.ErrInvalidArgument),
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		}
		return nil, s.wrap(iqkvs.OpOpen, err, false)
	}
	if err := schemaMatches(table.Table); err != nil {
		return nil, err
	}
	if ttl, err := client.DescribeTimeToLive(ctx, &ddb.DescribeTimeToLiveInput{TableName: aws.String(cfg.Table)}); err == nil &&
		ttl.TimeToLiveDescription != nil && ttl.TimeToLiveDescription.TimeToLiveStatus == types.TimeToLiveStatusEnabled &&
		aws.ToString(ttl.TimeToLiveDescription.AttributeName) == AttrExpiry {
		s.ttlEnabled = true
	}
	s.desc = s.descriptor()
	if cfg.Logger != nil {
		plaintext, loopback := cfg.plaintext()
		cfg.Logger.Info("opened a dynamodb store", "driver", driverName, "table", cfg.Table,
			"consistent_read", cfg.ConsistentRead, "ttl_enabled", s.ttlEnabled,
			"plaintext", plaintext, "insecure_plaintext", plaintext && !loopback)
	}
	opened = true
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

// schemaMatches refuses a table whose key is not one string partition key
// named pk, which is the only table this driver can read.
func schemaMatches(t *types.TableDescription) error {
	if t != nil && len(t.KeySchema) == 1 && aws.ToString(t.KeySchema[0].AttributeName) == AttrKey &&
		t.KeySchema[0].KeyType == types.KeyTypeHash {
		for _, a := range t.AttributeDefinitions {
			if aws.ToString(a.AttributeName) == AttrKey && a.AttributeType == types.ScalarAttributeTypeS {
				return nil
			}
		}
	}
	return driverutil.Wrap(iqkvs.OpOpen, driverName,
		fmt.Errorf("%w: dynamodb: the table's key is not a string partition key named %s, which is the schema this driver reads",
			iqkvs.ErrInvalidArgument, AttrKey),
		driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
}

// Close ends the store. When the store built its client, the client's idle
// connections are closed now, and every other connection it holds is closed
// once none of the client's requests is in flight: at once if none is, or
// when the last of them finishes. A lent client, or a lent HTTP client, and
// the connections it holds are the caller's.
func (s *Store) Close() error {
	s.closed.Do(func() {
		close(s.done)
		if s.owned != nil {
			s.owned.Close()
		}
		if s.cfg.Logger != nil {
			s.cfg.Logger.Info("closed a dynamodb store", "driver", driverName, "table", s.cfg.Table)
		}
	})
	return nil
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

// String describes the store without the part of its configuration a log must
// not carry: the effective configuration as [Config.String] renders it, and
// who owns the client.
//
// It exists because a Store keeps its configuration in an unexported field,
// and package fmt walks such a field without asking it anything, so a store
// printed under a verb that does not suit a pointer used to print the secret
// access key.
func (s *Store) String() string {
	own := driverutil.Borrowed
	if s.cfg.Client == nil {
		own = driverutil.Owned
	}
	return driverutil.RenderStore(driverName, s.cfg.String(), own)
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
// credentials with it. A Formatter is consulted first and for every verb;
// [driverutil.FormatRedacted] says what each verb then prints.
func (s *Store) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, s.String()) }

// Ping describes the table.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.check(ctx, iqkvs.OpPing); err != nil {
		return err
	}
	if _, err := s.client.DescribeTable(ctx, &ddb.DescribeTableInput{TableName: aws.String(s.cfg.Table)}); err != nil {
		return s.wrap(iqkvs.OpPing, err, false)
	}
	return nil
}

// Client returns the SDK client, the escape hatch.
//
// A client the store built from Config.AWS holds that configuration's
// credentials provider behind two pointers of the store's own, so that printed
// under any verb, through log/slog or as JSON, the client shows an address
// where the provider is, and the copy of its options its Options method returns
// shows the provider as its type. The provider still signs every request and
// aws.IsCredentialsProvider still answers for it, but the Credentials in those
// options is the store's wrapper rather than the value Config.AWS holds.
//
// A client the caller lent in Config.Client is returned as it was lent and
// prints whatever it was built with, which the package documentation's escape
// hatch section describes: nothing here can change a client this store did not
// build.
func (s *Store) Client() *ddb.Client { return s.client }

// Unwrap returns the client, typed as any, as [Store.Client] describes it.
func (s *Store) Unwrap() any { return s.client }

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
		MaxKeyBytes:   maxKeyBytes,
		MaxValueBytes: maxItemBytes - maxKeyBytes - itemOverhead,
		// The largest indivisible batch, a transaction's hundred items. A
		// batch that need not be indivisible is split into requests of
		// twenty-five writes or a hundred reads, so this is the limit both
		// kinds are held to.
		MaxBatchOps: maxTransact,
	}
}

// validateKey refuses, before any request, what DynamoDB would: the empty key,
// one over 2048 bytes, and one that is not UTF-8, which a string attribute
// must be. The last matters more than the others: the SDK sends the key as
// JSON, and bytes that are not UTF-8 would reach the service as replacement
// characters, so two different keys could name one item.
func (s *Store) validateKey(op iqkvs.Operation, key string) error {
	if err := driverutil.ValidateKey(op, driverName, key, s.limits(), false); err != nil {
		return err
	}
	if !utf8.ValidString(key) {
		return driverutil.Invalid(op, driverName, fmt.Errorf("%w: dynamodb: a key must be valid UTF-8", iqkvs.ErrInvalidKey))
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
	if ttl < 0 {
		return driverutil.Invalid(op, driverName, fmt.Errorf("%w: dynamodb: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	}
	return nil
}

// conditionFailed reports DynamoDB's refusal of a conditional write, which is
// an outcome rather than a failure.
func conditionFailed(err error) bool {
	var ccf *types.ConditionalCheckFailedException
	return errors.As(err, &ccf)
}

// classify turns what the SDK returned into a portable classification.
func classify(err error, isWrite, sent bool) driverutil.Classification {
	ambiguous := isWrite && sent
	retry := iqkvs.RetryBackoff
	if ambiguous {
		retry = iqkvs.RetryUnsafe
	}
	var api smithy.APIError
	if errors.As(err, &api) {
		switch api.ErrorCode() {
		case "ProvisionedThroughputExceededException", "ThrottlingException", "RequestLimitExceeded",
			"ItemCollectionSizeLimitExceededException", "LimitExceededException":
			// Refused before it was applied.
			return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
		case "TransactionConflictException", "TransactionCanceledException", "TransactionInProgressException":
			return driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff}
		case "ResourceNotFoundException", "ValidationException", "SerializationException",
			"AccessDeniedException", "UnrecognizedClientException", "MissingAuthenticationToken",
			"InvalidSignatureException", "IncompleteSignature":
			return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
		case "InternalServerError", "ServiceUnavailable", "InternalFailure":
			return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: retry, Ambiguous: ambiguous}
		}
	}
	return driverutil.Classify(err, isWrite, sent)
}

// wrap turns an SDK error into the portable one. A service error is reduced
// to its code: a validation message can quote the request, and a request
// carries the key.
func (s *Store) wrap(op iqkvs.Operation, err error, isWrite bool) error {
	const sent = true // every call site has sent the request by the time it wraps
	if err == nil {
		return nil
	}
	class := classify(err, isWrite, sent)
	var api smithy.APIError
	if errors.As(err, &api) {
		err = fmt.Errorf("dynamodb: the service answered %s", api.ErrorCode())
	}
	return driverutil.Wrap(op, driverName, err, class)
}

// heldCredentials is a credentials provider the store puts behind two
// pointers of its own before it builds a client, so that the client prints the
// provider as an address.
//
// The SDK's client keeps the provider it was built with in its options, by
// value, and [Store.Client] hands that client to a caller, who may print it.
// The SDK's static provider, which is how a program that writes its SDK
// configuration by hand supplies a key, is a struct holding the secret access
// key and the session token, and package fmt, handed the client, follows the
// pointer and walks everything below it, unexported fields included: every
// verb wrote both.
//
// Below the top level package fmt prints a pointer as an address, but one
// pointer is not enough. A verb that means nothing for a pointer, %s or %c, is
// reported by printing the pointer again from the top, where it is followed,
// so a provider one pointer down is walked anyway; what that printing reaches
// below its own top level it prints with %v, and a second pointer is an
// address under %v. [driverutil.RenderStore] describes the same path for a
// store. So the pointer the client holds is to this struct, and the provider
// is behind a pointer of its own inside it.
//
// Every provider is held this way, not only one that is not a pointer
// already. config.LoadDefaultConfig wraps every provider it resolves in the
// SDK's credentials cache, which is a pointer, and the cache keeps the
// provider it wraps by value, the static one included, so a configuration from
// there printed the same keys through the same report.
//
// It forwards everything the SDK asks a provider: Retrieve, for the
// credentials a request is signed with; ProviderSources, for where they came
// from, which the user agent reports; and IsCredentialsProvider, which is how
// the SDK asks which provider a client has, the anonymous one included. It
// answers every printer with the provider's type, as [Config.String] renders
// it, because the copy of the options the client's Options method returns
// holds it in an exported field, which package fmt does ask.
type heldCredentials struct {
	// provider is a pointer to the interface rather than the interface, which
	// is the second pointer the type's comment is about.
	provider *aws.CredentialsProvider
}

// holdCredentials puts a provider behind two pointers, and returns nil as it
// is.
func holdCredentials(p aws.CredentialsProvider) aws.CredentialsProvider {
	if p == nil {
		return nil
	}
	return &heldCredentials{provider: &p}
}

// Retrieve returns the credentials the provider holds.
func (h *heldCredentials) Retrieve(ctx context.Context) (aws.Credentials, error) {
	return (*h.provider).Retrieve(ctx)
}

// ProviderSources says where the provider's credentials came from, when it
// says.
func (h *heldCredentials) ProviderSources() []aws.CredentialSource {
	if source, ok := (*h.provider).(aws.CredentialProviderSource); ok {
		return source.ProviderSources()
	}
	return nil
}

// IsCredentialsProvider reports whether the provider is of target's type,
// which is the question [aws.IsCredentialsProvider] asks a wrapper to answer
// for what it wraps.
func (h *heldCredentials) IsCredentialsProvider(target aws.CredentialsProvider) bool {
	return aws.IsCredentialsProvider(*h.provider, target)
}

// String names the provider's type and nothing it holds.
func (h *heldCredentials) String() string {
	return "<" + reflect.TypeOf(*h.provider).String() + ">"
}

// GoString renders the same text for %#v.
func (h *heldCredentials) GoString() string { return h.String() }

// LogValue renders the same text for log/slog.
func (h *heldCredentials) LogValue() slog.Value { return slog.StringValue(h.String()) }

// Format renders the same text under every verb a printer has, for the reason
// [Config.Format] gives.
func (h *heldCredentials) Format(f fmt.State, verb rune) {
	driverutil.FormatRedacted(f, verb, h.String())
}

// MarshalJSON renders the same text for encoding/json, which would otherwise
// write the provider's exported fields, the static provider's keys among them.
func (h *heldCredentials) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(h.String()) }
