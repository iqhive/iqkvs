package dynamodb

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/iqhive/iqkvs/internal/driverutil"
)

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
