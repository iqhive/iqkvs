package firestore_test

import (
	"path/filepath"
	"testing"

	"github.com/iqhive/iqkvs/kvtest"
)

// TestNoFailureMessageInThisModulePrintsWhatItFound holds this module to the
// rule the root module is held to.
func TestNoFailureMessageInThisModulePrintsWhatItFound(t *testing.T) {
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatalf("finding this package: %v", err)
	}
	complaints, err := kvtest.CheckPrintedSecrets(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	for _, complaint := range complaints {
		t.Errorf("%s", complaint)
	}
}
