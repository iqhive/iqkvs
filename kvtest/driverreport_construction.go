package kvtest

import (
	"errors"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// item1Usable checks the pair the constructor returns.
func item1Usable(t *testing.T, s Subject) {
	store, err := s.Construction.Valid(t)
	switch {
	case err != nil && store != nil:
		t.Fatalf("the constructor returned both a store and an error (%v), so a caller cannot tell what happened",
			withoutSecrets(err.Error(), s.Construction.Secrets))
	case err != nil:
		t.Fatalf("the documented configuration was refused: %v",
			withoutSecrets(err.Error(), s.Construction.Secrets))
	case store == nil:
		t.Fatal("the constructor returned no store and no error, which is the one pair a caller cannot check for")
	}
	defer closeStore(t, store)

	// A store that cannot serve a read is not a usable store, whatever the
	// constructor returned.
	if _, _, err := store.Get(testutil.CleanupContext(t), "driver-report-item-1"); err != nil {
		t.Errorf("the store the constructor returned cannot serve a read: %v", err)
	}
}

// item1Validation checks that an invalid configuration is refused, that the
// refusal is inspectable, and that it carries no credential.
func item1Validation(t *testing.T, s Subject) {
	for _, bad := range s.Construction.Invalid {
		t.Run(bad.Name, func(t *testing.T) {
			store, err := bad.Open(t)
			if store != nil {
				closeStore(t, store)
				t.Error("an invalid configuration produced a store, which the caller will use")
			}
			if err == nil {
				t.Fatal("an invalid configuration was accepted")
			}

			sentinel := bad.Sentinel
			if sentinel == nil {
				sentinel = iqkvs.ErrInvalidArgument
			}
			if !errors.Is(err, sentinel) {
				t.Errorf("the refusal does not wrap %v, so a caller cannot tell a misconfiguration from an outage: %v",
					sentinel, withoutSecrets(err.Error(), s.Construction.Secrets))
			}
			// the error-classification contract: a validation error is never retryable. A caller that
			// retried one would loop for ever on a typo.
			if iqkvs.IsRetryable(err) {
				t.Error("the refusal of an invalid configuration is marked retryable")
			}
			assertNoSecret(t, "the constructor's error", err.Error(), s.Construction.Secrets)
		})
	}
}

// item1Rendering checks the rendering a caller would log at startup.
func item1Rendering(t *testing.T, s Subject) {
	rendered := s.Construction.Render()
	if strings.TrimSpace(rendered) == "" {
		t.Fatal("the configuration renders as nothing, so it cannot serve the startup log it exists for")
	}
	assertNoSecret(t, "the rendered configuration", rendered, s.Construction.Secrets)
}
