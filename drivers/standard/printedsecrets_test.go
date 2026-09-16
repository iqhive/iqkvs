package standard

import (
	"path/filepath"
	"testing"

	"github.com/iqhive/iqkvs/kvtest"
)

// TestNoFailureMessageInThisModulePrintsWhatItFound holds this module to the
// rule the root module is held to.
//
// The rule is that a failure message must not print the text it has just found
// a credential in, because such a message fires exactly when the text carries
// one, so quoting it is quoting a credential by construction. A test log is
// read by more people than a production log.
//
// It exists here rather than only in the root module because the check reads
// source and a module cannot read a tree it does not build.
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
