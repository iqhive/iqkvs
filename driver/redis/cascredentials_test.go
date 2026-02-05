package redis

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
)

// TestTheCompareAndSwapPathsCarryNoCredential is the leak check over the code
// this checkpoint added.
//
// This tree has had three credential leaks, each in a place somebody had
// already thought about, and the shape is always the same: a connection
// authenticates lazily, the server answers some later command with the
// handshake's own refusal, and the refusal quotes the password back. Every
// strategy adds commands that can arrive at that moment, so each of them is
// driven through a server that answers exactly that way and every error it
// produces is walked.
//
// Every method of the shape is driven rather than the handful a swap is built
// from. The ones a strategy changed are the obvious places to look and are not
// the only ones: the sidecar modes added commands to Touch, to Persist and to
// GetAndTouch, and a walk that stopped at the swap would have looked at none of
// them. What keeps the list complete is the gate below it.
func TestTheCompareAndSwapPathsCarryNoCredential(t *testing.T) {
	for _, subject := range casSubjects() {
		t.Run(subject.name(), func(t *testing.T) {
			mr := miniredis.RunT(t)
			mr.RequireUserAuth(testUser, testPassword)
			if subject.needsDouble() {
				// The double answers the probe and the seeding below; the
				// refusal this test installs afterwards replaces it, which is
				// what the errors being walked have to come from.
				newCASDouble(t, mr)
			}
			store, err := OpenCAS(t.Context(), Config{
				Addrs:               []string{mr.Addr()},
				Username:            testUser,
				Password:            testPassword,
				DialTimeout:         time.Second,
				HealthTimeout:       time.Second,
				PipelineConnections: 1,
			}, subject.options()...)
			if err != nil {
				t.Fatalf("opening against a server that wants the password: %v", err)
			}
			t.Cleanup(func() { _ = store.Close() })

			// Something has to be there for the read paths to read, and the
			// refusal below is installed afterwards so that the seeding is not
			// refused too.
			ctx := t.Context()
			if err := store.Set(ctx, "leaky", []byte("value")); err != nil {
				t.Fatalf("seeding: %v", err)
			}
			var held iqkvs.Version
			if reader, ok := store.(iqkvs.VersionedReader); ok {
				read, _, err := reader.GetVersioned(ctx, "leaky")
				if err != nil {
					t.Fatalf("reading a version: %v", err)
				}
				held = read.Version
			}

			mr.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
				switch strings.ToUpper(cmd) {
				case "HELLO", "AUTH", "SELECT", "CLIENT", "PING":
					return false
				}
				// Every command this driver sends after the handshake answers
				// with the handshake's own refusal, quoting what it did not
				// understand, which is what a server, a proxy and several
				// managed services all do.
				c.WriteError(unknownCommand("AUTH", []string{testUser, testPassword}, 0))
				return true
			})
			t.Cleanup(func() { mr.Server().SetPreHook(nil) })

			calls := casCallsUnder(store, held)
			assertEveryServerReachingMethodIsWalked(t, store, calls)
			for _, call := range calls {
				t.Run(call.name, func(t *testing.T) {
					err := call.run(ctx)
					if err == nil {
						t.Fatal("the call succeeded against a server that refused everything")
					}
					assertNoCredential(t, err, testPassword)
				})
			}
		})
	}
}

// casCall is one operation the leak check drives.
type casCall struct {
	name string
	run  func(ctx context.Context) error
}

// casCallsUnder is every operation of a compare-and-swap store that can reach
// the server, for whichever shape the store has.
//
// It is a list, and what makes it the store's own rather than one somebody
// remembered is [assertEveryServerReachingMethodIsWalked]: it reads the method
// set of the shape in front of it and fails for a method with neither a row
// here nor a reason beside it, so a shape that gains a method gains one or the
// other rather than gaining neither.
func casCallsUnder(store CASStore, held iqkvs.Version) []casCall {
	calls := []casCall{
		{"Get", func(ctx context.Context) error {
			_, _, err := store.Get(ctx, "leaky")
			return err
		}},
		{"Set", func(ctx context.Context) error { return store.Set(ctx, "leaky", []byte("again")) }},
		{"Delete", func(ctx context.Context) error { return store.Delete(ctx, "leaky") }},
		{"CompareAndSwapValue", func(ctx context.Context) error {
			_, err := store.CompareAndSwapValue(ctx, "leaky", []byte("value"), []byte("next"), iqkvs.WriteOptions{})
			return err
		}},
		{"Append", func(ctx context.Context) error {
			_, _, err := store.(iqkvs.AppendReader).Append(ctx, "leaky", make([]byte, 0, 8))
			return err
		}},
		{"SetTTL", func(ctx context.Context) error {
			return store.(iqkvs.TTLWriter).SetTTL(ctx, "leaky", []byte("again"), time.Minute)
		}},
		{"Touch", func(ctx context.Context) error {
			_, err := store.(iqkvs.Toucher).Touch(ctx, "leaky", time.Minute)
			return err
		}},
		{"Persist", func(ctx context.Context) error {
			_, err := store.(iqkvs.Persister).Persist(ctx, "leaky")
			return err
		}},
		{"GetAndTouch", func(ctx context.Context) error {
			_, _, err := store.(iqkvs.GetToucher).GetAndTouch(ctx, "leaky", time.Minute)
			return err
		}},
		{"Expiration", func(ctx context.Context) error {
			_, err := store.(iqkvs.ExpirationReader).Expiration(ctx, "leaky")
			return err
		}},
		{"Create", func(ctx context.Context) error {
			_, err := store.(iqkvs.ConditionalWriter).Create(ctx, "fresh", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Replace", func(ctx context.Context) error {
			_, err := store.(iqkvs.ConditionalWriter).Replace(ctx, "leaky", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Swap", func(ctx context.Context) error {
			_, _, err := store.(iqkvs.Swapper).Swap(ctx, "leaky", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Exists", func(ctx context.Context) error {
			_, err := store.(iqkvs.Exister).Exists(ctx, "leaky")
			return err
		}},
		{"GetMany", func(ctx context.Context) error {
			_, err := store.(iqkvs.BatchReader).GetMany(ctx, []string{"leaky"}, nil)
			return err
		}},
		{"DeleteMany", func(ctx context.Context) error {
			return store.(iqkvs.BatchWriter).DeleteMany(ctx, []string{"leaky"})
		}},
		{"AtomicSetMany", func(ctx context.Context) error {
			return store.(iqkvs.AtomicBatcher).AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "leaky", Value: []byte("v")}})
		}},
		{"AtomicDeleteMany", func(ctx context.Context) error {
			return store.(iqkvs.AtomicBatcher).AtomicDeleteMany(ctx, []string{"leaky"})
		}},
		{"DeletePrefix", func(ctx context.Context) error {
			return store.(iqkvs.PrefixDeleter).DeletePrefix(ctx, "leak")
		}},
		{"Scan", func(ctx context.Context) error {
			for _, err := range store.(iqkvs.Scanner).Scan(ctx, iqkvs.ScanOptions{Limit: 4}) {
				if err != nil {
					return err
				}
			}
			// A sequence that yielded nothing reached no server, and the
			// caller of this row fails a call that returned no error.
			return nil
		}},
		{"Keys", func(ctx context.Context) error {
			for _, err := range store.(iqkvs.Scanner).Keys(ctx, iqkvs.ScanOptions{Limit: 4}) {
				if err != nil {
					return err
				}
			}
			// A sequence that yielded nothing reached no server, and the
			// caller of this row fails a call that returned no error.
			return nil
		}},
		{"NewIterator", func(ctx context.Context) error {
			it, err := store.(iqkvs.IteratorScanner).NewIterator(ctx, iqkvs.ScanOptions{Limit: 4})
			if err != nil {
				return err
			}
			defer func() { _ = it.Close() }()
			for it.Next(ctx) {
			}
			return it.Err()
		}},
	}
	if writer, ok := store.(iqkvs.BatchWriter); ok {
		calls = append(calls, casCall{"SetMany", func(ctx context.Context) error {
			return writer.SetMany(ctx, []iqkvs.SetItem{{Key: "leaky", Value: []byte("batched")}})
		}})
	}
	if sizer, ok := store.(iqkvs.Sizer); ok {
		calls = append(calls, casCall{"Len", func(ctx context.Context) error {
			_, err := sizer.Len(ctx)
			return err
		}})
	}
	if counter, ok := store.(iqkvs.Counter); ok {
		calls = append(calls, casCall{"Increment", func(ctx context.Context) error {
			_, err := counter.Increment(ctx, "counted", 1, 0)
			return err
		}})
	}
	if reader, ok := store.(iqkvs.VersionedReader); ok {
		calls = append(calls, casCall{"GetVersioned", func(ctx context.Context) error {
			_, _, err := reader.GetVersioned(ctx, "leaky")
			return err
		}})
	}
	if numbers, ok := store.(iqkvs.NumericVersion); ok {
		calls = append(calls, casCall{"Revision", func(ctx context.Context) error {
			_, _, err := numbers.Revision(ctx, "leaky")
			return err
		}})
	}
	if swapper, ok := store.(iqkvs.CompareAndSwapper); ok {
		calls = append(calls,
			casCall{"CompareAndSwap", func(ctx context.Context) error {
				_, _, err := swapper.CompareAndSwap(ctx, "leaky", held, []byte("next"), iqkvs.WriteOptions{})
				return err
			}},
			casCall{"CompareAndDelete", func(ctx context.Context) error {
				_, err := swapper.CompareAndDelete(ctx, "leaky", held)
				return err
			}})
	}
	return calls
}

// casMethodsThatReachNoServer are the methods of a compare-and-swap store that
// the leak check does not drive, and why each of them is not driven.
//
// A reason rather than a name, because the question a reader of this list asks
// is whether the exemption is honest. The first four answer from what the store
// already holds, the next three hand back something the caller then owns, and
// the last two would end the store the rows after them need.
func casMethodsThatReachNoServer() map[string]string {
	return map[string]string{
		"Descriptor":      "answers from the value settled at Open and reads nothing",
		"Mode":            "answers which strategy this is, from the store itself",
		"Metrics":         "reads this store's own counters",
		"ProbeReport":     "reports what the probe at Open found, which is a value this store holds",
		"OpenConnections": "counts connections at the dial function, without asking the server",
		"Client":          "hands back the client, after which what is sent through it is the caller's",
		"Unwrap":          "the same client under the other name",
		"NativeClient":    "the same client with its type erased",
		"Bytes":           "answers the documented unknown without sending anything",
		"Ping":            "sends the one command this test's server still answers, so it cannot produce the refusal; the ping's own scrub is decided in credentials_test.go against a server that refuses it",
		"Close":           "releases the store, which would leave every row after it with nothing to drive",
	}
}

// assertEveryServerReachingMethodIsWalked holds the list of calls to the shape
// it is a list for.
//
// The comment above casCallsUnder used to say it was built from the store's own
// interfaces, and it was not: it was eight calls, and the three methods this
// checkpoint's sidecar work added commands to were none of them. This is what
// makes the claim true. A method added to one of the three shapes appears here
// as a name with no row and no reason, and the check that reads this file for
// credentials fails until somebody decides which it is.
func assertEveryServerReachingMethodIsWalked(t *testing.T, store CASStore, calls []casCall) {
	t.Helper()
	walked := map[string]bool{}
	for _, call := range calls {
		walked[call.name] = true
	}
	exempt := casMethodsThatReachNoServer()

	shape := reflect.TypeOf(store)
	for methodIndex := 0; methodIndex < shape.NumMethod(); methodIndex++ {
		method := shape.Method(methodIndex)
		name := method.Name
		if walked[name] {
			continue
		}
		if reason, ok := exempt[name]; ok {
			if reason == "" {
				t.Errorf("%s is exempt from the credential walk and no reason is given", name)
			}
			continue
		}
		t.Errorf("%s is a method of %s and the credential walk neither drives it nor says why it does not", name, shape)
	}
	for name := range walked {
		if _, ok := shape.MethodByName(name); !ok {
			t.Errorf("the credential walk drives %s, which %s does not have", name, shape)
		}
	}
}
