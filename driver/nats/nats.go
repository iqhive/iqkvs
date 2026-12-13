package nats

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// driverName is what appears in errors, descriptors and version tokens.
const driverName = "nats"

// The headers a key-value message carries, as JetStream and the client
// library write them.
const (
	headerOperation = "KV-Operation"
	headerMarker    = jetstream.MarkerReasonHeader
	headerTTL       = jetstream.MsgTTLHeader
)

// Store is a store over one JetStream key-value bucket.
//
// A key is a subject, $KV.<bucket>.<key>, and its value is the last message on
// it. A message's stream sequence is the key's revision, which is what makes
// versions, Create and compare-and-swap native: a publish can require the
// subject's last sequence to be a given number, and the server refuses it
// otherwise.
type Store struct {
	// cfg is held behind a pointer rather than by value, which is what keeps
	// the password out of a log: package fmt will not ask anything it reached
	// through an unexported field to describe itself, and prints a pointer
	// below the top level as an address. [driverutil.KeepConfig] is where the
	// rule is written down.
	cfg    *Config
	desc   iqkvs.Descriptor
	conn   *natsgo.Conn
	owned  bool
	js     jetstream.JetStream
	kv     jetstream.KeyValue
	stream jetstream.Stream
	// api is the client library's older JetStream interface. Its message read
	// goes to the stream's leader unless asked not to, where the newer one
	// turns into a direct get, which any replica answers, on every bucket
	// that allows them, and buckets allow them by default.
	api    natsgo.JetStreamContext
	prefix string

	// ttl says whether the bucket can expire a key by itself: it allows
	// per-message TTLs and keeps one message per key. A bucket that keeps
	// history cannot, with delete markers or without: the server places a
	// marker only for a subject's last remaining message, so an expired
	// value with an older one behind it is removed alone and the older one
	// becomes the key's value again.
	ttl bool
	// maxValue is the largest value a message can carry here.
	maxValue int
	// enc turns a key into a subject token, or is nil for raw keys.
	enc driverutil.KeyEncoder

	closed sync.Once
	done   chan struct{}
}

// Open connects to a bucket that already exists.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	if err := ctx.Err(); err != nil {
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err, driverutil.Classify(err, false, false))
	}

	s := &Store{cfg: driverutil.KeepConfig(cfg), conn: cfg.Conn, done: make(chan struct{}), prefix: "$KV." + cfg.Bucket + "."}
	if cfg.KeyEncoding == KeyEncodingBase64URL {
		s.enc = driverutil.Base64URLKeys()
	}
	if s.conn == nil {
		opts := []natsgo.Option{natsgo.Timeout(cfg.ConnectTimeout), natsgo.NoCallbacksAfterClientClose()}
		if cfg.Name != "" {
			opts = append(opts, natsgo.Name(cfg.Name))
		}
		switch {
		case cfg.Token != "":
			opts = append(opts, natsgo.Token(cfg.Token))
		case cfg.Username != "":
			opts = append(opts, natsgo.UserInfo(cfg.Username, cfg.Password))
		}
		// Nil when transport security is off, and an error for any
		// certificate or key it could not read, so that the failure arrives
		// here rather than at the first handshake.
		tlsConfig, err := cfg.TLS.ClientConfig(driverName)
		if err != nil {
			return nil, err
		}
		if tlsConfig != nil {
			opts = append(opts, natsgo.Secure(tlsConfig))
		}
		conn, err := natsgo.Connect(cfg.url(), opts...)
		if err != nil {
			return nil, s.wrap(iqkvs.OpOpen, err, false, false)
		}
		s.conn, s.owned = conn, true
	}

	if err := s.attach(ctx); err != nil {
		s.release()
		return nil, err
	}
	s.desc = s.descriptor()
	if cfg.Logger != nil {
		cfg.Logger.Info("opened a nats store", "driver", driverName, "bucket", cfg.Bucket, "ttl", s.ttl,
			"client", s.ownership().String(),
			"auth", cfg.authentication(),
			"tls", s.secured(),
			"insecure_skip_verify", cfg.TLS.Enabled && cfg.TLS.InsecureSkipVerify)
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

// attach opens the bucket and reads its configuration, which is where the
// descriptor's answers about expiry come from.
func (s *Store) attach(ctx context.Context) error {
	js, err := jetstream.New(s.conn)
	if err != nil {
		return s.wrap(iqkvs.OpOpen, err, false, false)
	}
	api, err := s.conn.JetStream()
	if err != nil {
		return s.wrap(iqkvs.OpOpen, err, false, false)
	}
	kv, err := js.KeyValue(ctx, s.cfg.Bucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		return driverutil.Wrap(iqkvs.OpOpen, driverName,
			fmt.Errorf("%w: nats: the bucket does not exist; this driver creates nothing", iqkvs.ErrInvalidArgument),
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	if err != nil {
		return s.wrap(iqkvs.OpOpen, err, false, true)
	}
	stream, err := js.Stream(ctx, s.streamName())
	if err != nil {
		return s.wrap(iqkvs.OpOpen, err, false, true)
	}
	info := stream.CachedInfo()
	s.js, s.kv, s.stream, s.api = js, kv, stream, api
	s.ttl = info.Config.AllowMsgTTL && info.Config.MaxMsgsPerSubject == 1
	s.maxValue = int(s.conn.MaxPayload()) - 1024
	if m := int(info.Config.MaxMsgSize); m > 0 && m-1024 < s.maxValue {
		s.maxValue = m - 1024
	}
	return nil
}

// streamName is the stream JetStream keeps the bucket in.
func (s *Store) streamName() string { return "KV_" + s.cfg.Bucket }

// Close ends the store's watches and releases the connection, if the store
// dialled it.
func (s *Store) Close() error {
	s.closed.Do(func() {
		close(s.done)
		s.release()
		if s.cfg.Logger != nil {
			s.cfg.Logger.Info("closed a nats store", "driver", driverName, "bucket", s.cfg.Bucket)
		}
	})
	return nil
}

func (s *Store) release() {
	if s.owned && s.conn != nil {
		s.conn.Close()
	}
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
// who owns the connection.
//
// It exists because a Store keeps its configuration by value in an unexported
// field, and package fmt walks such a field without asking it anything, so a
// store printed with %v used to print the password.
func (s *Store) String() string {
	return driverutil.RenderStore(driverName, s.cfg.String(), s.ownership())
}

// secured reports whether the connection is a TLS connection, which for a lent
// one is the only way to know.
func (s *Store) secured() bool {
	_, err := s.conn.TLSConnectionState()
	return err == nil
}

// ownership says whether this store dialled its connection.
func (s *Store) ownership() driverutil.Ownership {
	if s.owned {
		return driverutil.Owned
	}
	return driverutil.Borrowed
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
// password with it. A Formatter is consulted first and for every verb;
// [driverutil.FormatRedacted] says what each verb then prints.
func (s *Store) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, s.String()) }

// Ping reads the bucket's status.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.check(ctx, iqkvs.OpPing); err != nil {
		return err
	}
	if _, err := s.kv.Status(ctx); err != nil {
		return s.wrap(iqkvs.OpPing, err, false, true)
	}
	return nil
}

// KeyValue returns the client library's bucket, the escape hatch.
func (s *Store) KeyValue() jetstream.KeyValue { return s.kv }

// Conn returns the connection.
func (s *Store) Conn() *natsgo.Conn { return s.conn }

// Unwrap returns the bucket, typed as any.
func (s *Store) Unwrap() any { return s.kv }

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
	keys := maxKeyBytes
	if s.enc != nil {
		keys = maxKeyBytes / 4 * 3 // what fits once base64 has grown it
	}
	return iqkvs.Limits{MaxKeyBytes: keys, MaxValueBytes: s.maxValue}
}

// token is the subject token a key is stored under.
func (s *Store) token(key string) string {
	if s.enc == nil {
		return key
	}
	return s.enc.Encode(key)
}

// keyOf reads a subject token back into a key, reporting false for one this
// store could not have written.
func (s *Store) keyOf(token string) (string, bool) {
	if s.enc == nil {
		return token, true
	}
	return s.enc.Decode(token)
}

// validateKey refuses a key the bucket cannot hold before anything is sent,
// which the driver report's seventh item asks of a store whose keys are restricted.
func (s *Store) validateKey(op iqkvs.Operation, key string) error {
	if err := driverutil.ValidateKey(op, driverName, key, s.limits(), false); err != nil {
		return err
	}
	if s.enc == nil && !ValidKey(key) {
		return driverutil.Invalid(op, driverName, fmt.Errorf(
			"%w: nats: a key is letters, digits and -/_=. with no empty token between dots", iqkvs.ErrInvalidKey))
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
	return s.validateTTL(op, ttl)
}

// validateExpiry is validateTTL for an operation whose whole point is the
// expiry, where zero is a mistake rather than "none".
func (s *Store) validateExpiry(op iqkvs.Operation, ttl time.Duration) error {
	if ttl == 0 {
		return driverutil.Invalid(op, driverName, fmt.Errorf("%w: nats: the expiry is zero", iqkvs.ErrInvalidTTL))
	}
	return s.validateTTL(op, ttl)
}

func (s *Store) validateTTL(op iqkvs.Operation, ttl time.Duration) error {
	switch {
	case ttl == 0:
		return nil
	case ttl < 0:
		return driverutil.Invalid(op, driverName, fmt.Errorf("%w: nats: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	case !s.ttl:
		return unsupported(op, "this bucket cannot expire a key: it does not allow per-message TTLs, "+
			"or it keeps history, so an expired value would uncover the one before it")
	case ttl > maxTTL:
		return driverutil.Invalid(op, driverName,
			fmt.Errorf("%w: nats: the expiry is %v and the longest is %v", iqkvs.ErrInvalidTTL, ttl, maxTTL))
	default:
		return nil
	}
}

// record is a key's last message, read with its headers.
type record struct {
	found bool
	// rev is the subject's last sequence, which is also what a conditional
	// publish names. A deleted key has one: its tombstone's.
	rev   uint64
	value []byte
	at    time.Time
	// ttl is the message's own expiry, zero for none.
	ttl time.Duration
}

// read fetches the key's last message from the stream's leader, which sees
// every write that has returned, rather than by a direct get, which a replica
// may answer.
func (s *Store) read(ctx context.Context, op iqkvs.Operation, key string) (record, error) {
	msg, err := s.api.GetLastMsg(s.streamName(), s.prefix+s.token(key), natsgo.Context(ctx))
	if errors.Is(err, natsgo.ErrMsgNotFound) {
		return record{}, nil
	}
	if err != nil {
		return record{}, s.wrap(op, err, false, true)
	}
	r := record{rev: msg.Sequence, at: msg.Time, value: msg.Data}
	if len(msg.Header) > 0 {
		if msg.Header.Get(headerOperation) != "" || msg.Header.Get(headerMarker) != "" {
			return r, nil // a deletion, a purge or an expiry's marker
		}
		if v := msg.Header.Get(headerTTL); v != "" {
			r.ttl = parseTTL(v)
		}
	}
	if r.value == nil {
		r.value = []byte{}
	}
	r.found = true
	return r, nil
}

// parseTTL reads a Nats-TTL header, which is a Go duration or a number of
// seconds. "never" and anything unreadable are no expiry.
func parseTTL(v string) time.Duration {
	if d, err := time.ParseDuration(v); err == nil {
		return d
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
		return time.Duration(n) * time.Second
	}
	return 0
}

// errMismatch is a conditional publish the server refused because the key
// had moved on.
var errMismatch = errors.New("nats: the key's last revision was not the one expected")

// publish writes value as the key's next message. When expect is not nil the
// server refuses it unless the key's last sequence is *expect, and ttl, when
// not zero, is the message's own expiry, whole seconds rounded up.
func (s *Store) publish(ctx context.Context, op iqkvs.Operation, key string, value []byte, expect *uint64, ttl time.Duration) (uint64, error) {
	var opts []jetstream.PublishOpt
	if expect != nil {
		opts = append(opts, jetstream.WithExpectLastSequencePerSubject(*expect))
	}
	if ttl > 0 {
		opts = append(opts, jetstream.WithMsgTTL(roundTTL(ttl)))
	}
	ack, err := s.js.Publish(ctx, s.prefix+s.token(key), value, opts...)
	if err != nil {
		if expect != nil && wrongLastSequence(err) {
			return 0, errMismatch
		}
		return 0, s.wrap(op, err, true, true)
	}
	return ack.Sequence, nil
}

// roundTTL rounds an expiry up to whole seconds, which is the resolution the
// server keeps, so a key never expires earlier than asked.
func roundTTL(ttl time.Duration) time.Duration {
	return driverutil.RoundUpTTL(ttl, time.Second)
}

// maxTTL is the longest expiry a key is given. The server adds an expiry to the
// message's time in nanoseconds since 1970, which stops fitting in 2262: one
// that ends after that wraps into the past and the value is gone at once. A
// century stays clear of it until 2162.
const maxTTL = 100 * 365 * 24 * time.Hour

// wrongLastSequence reports the server's refusal of a conditional publish.
func wrongLastSequence(err error) bool {
	var api *jetstream.APIError
	if errors.As(err, &api) {
		return api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence ||
			api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequenceConstant
	}
	return errors.Is(err, jetstream.ErrKeyExists) || errors.Is(err, jetstream.ErrKeyRevisionMismatch)
}

// versionOf is a revision as a portable version.
func versionOf(rev uint64) iqkvs.Version {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], rev)
	return iqkvs.Version{Driver: driverName, Token: b[:]}
}

// revisionOf reads a version this driver produced.
func revisionOf(op iqkvs.Operation, v iqkvs.Version) (uint64, error) {
	if v.Driver != driverName || len(v.Token) != 8 {
		return 0, driverutil.Wrap(op, driverName,
			fmt.Errorf("%w: nats: the version was produced by %q", iqkvs.ErrInvalidVersion, v.Driver),
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	return binary.BigEndian.Uint64(v.Token), nil
}

// conflict reports a read-and-write loop that never got its write in.
func (s *Store) conflict(op iqkvs.Operation) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: nats: the key changed under every one of %d attempts", iqkvs.ErrConflict, s.cfg.CASAttempts),
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff})
}
