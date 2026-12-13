package dynamodb_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/dynamodb"
)

// retrying returns configurations whose client retries, each in a way a caller
// comes to have: the fake service's own configuration turns retries off, which
// would hide a write that was sent again.
func retrying(f *fakeService) map[string]dynamodb.Config {
	plain := func() *aws.Config {
		return &aws.Config{Region: "local", Credentials: credentials.NewStaticCredentialsProvider("id", "secret", "")}
	}
	out := map[string]dynamodb.Config{}
	for name, adjust := range map[string]func(*dynamodb.Config){
		"the SDK's defaults": func(*dynamodb.Config) {},
		"RetryMaxAttempts":   func(c *dynamodb.Config) { c.AWS.RetryMaxAttempts = 5 },
		"a lent client": func(c *dynamodb.Config) {
			c.Client = ddb.NewFromConfig(*c.AWS, func(o *ddb.Options) {
				o.BaseEndpoint = aws.String(f.srv.URL)
				o.RetryMaxAttempts = 4
			})
			c.AWS, c.Endpoint = nil, ""
		},
	} {
		cfg := f.config()
		cfg.AWS = plain()
		adjust(&cfg)
		out[name] = cfg
	}
	return out
}

// Every write reaches the service once, however the client was told to retry,
// and a failure that leaves the write in doubt says so. A read keeps the
// retries the caller gave it.
func TestAWriteIsSentOnce(t *testing.T) {
	version := iqkvs.Version{Driver: "dynamodb", Token: make([]byte, 16)}
	items := []iqkvs.SetItem{{Key: "k", Value: []byte("1")}}
	none := iqkvs.WriteOptions{}
	writes := map[string]func(context.Context, *dynamodb.Store) error{
		"Set":    func(ctx context.Context, s *dynamodb.Store) error { return s.Set(ctx, "k", []byte("1")) },
		"Delete": func(ctx context.Context, s *dynamodb.Store) error { return s.Delete(ctx, "k") },
		"Create": func(ctx context.Context, s *dynamodb.Store) error {
			_, err := s.Create(ctx, "k", []byte("1"), none)
			return err
		},
		"Swap": func(ctx context.Context, s *dynamodb.Store) error {
			_, _, err := s.Swap(ctx, "k", []byte("1"), none)
			return err
		},
		"Increment": func(ctx context.Context, s *dynamodb.Store) error {
			_, err := s.Increment(ctx, "k", 1, 0)
			return err
		},
		"CompareAndDelete": func(ctx context.Context, s *dynamodb.Store) error {
			_, err := s.CompareAndDelete(ctx, "k", version)
			return err
		},
		"Persist":          func(ctx context.Context, s *dynamodb.Store) error { _, err := s.Persist(ctx, "k"); return err },
		"SetMany":          func(ctx context.Context, s *dynamodb.Store) error { return s.SetMany(ctx, items) },
		"DeleteMany":       func(ctx context.Context, s *dynamodb.Store) error { return s.DeleteMany(ctx, []string{"k"}) },
		"AtomicSetMany":    func(ctx context.Context, s *dynamodb.Store) error { return s.AtomicSetMany(ctx, items) },
		"AtomicDeleteMany": func(ctx context.Context, s *dynamodb.Store) error { return s.AtomicDeleteMany(ctx, []string{"k"}) },
	}
	const fault = `{"__type":"com.amazonaws.dynamodb.v20120810#InternalServerError","message":"internal"}`
	isRead := func(op string) bool { return op == "GetItem" }

	f := newFakeService(t)
	for how, cfg := range retrying(f) {
		f.set(nil)
		s, err := dynamodb.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("%s: %v", how, err)
		}
		t.Cleanup(func() { _ = s.Close() })

		for name, run := range writes {
			t.Run(how+"/"+name, func(t *testing.T) {
				f.set(func(op string, _ map[string]any) (int, string) {
					if isRead(op) {
						return 200, `{}`
					}
					return 500, fault
				})
				err := run(t.Context(), s)
				sent := slices.DeleteFunc(f.ops(), isRead)
				if len(sent) != 1 {
					t.Errorf("the write was sent as %v", sent)
				}
				var be *iqkvs.BatchError
				if errors.As(err, &be) {
					err = be.Err
				}
				if op := opError(t, err); !op.Ambiguous || op.Retry != iqkvs.RetryUnsafe {
					t.Errorf("a write in doubt is classified %v, ambiguous %v", op.Retry, op.Ambiguous)
				}
			})
		}

		t.Run(how+"/a read is still retried", func(t *testing.T) {
			var failed atomic.Bool
			f.set(func(string, map[string]any) (int, string) {
				if failed.CompareAndSwap(false, true) {
					return 500, fault
				}
				return 200, `{"Item":{"pk":{"S":"k"},"v":{"B":"MQ=="}}}`
			})
			if v, found, err := s.Get(t.Context(), "k"); err != nil || !found || string(v) != "1" {
				t.Errorf("a read refused once returned %s, found %v, error %v", valueDiff(v, []byte("1")), found, err)
			}
			if ops := strings.Join(f.ops(), " "); ops != "GetItem GetItem" {
				t.Errorf("a read refused once was sent as %q", ops)
			}
		})
	}
}
