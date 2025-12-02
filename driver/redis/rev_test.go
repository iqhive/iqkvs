package redis

import (
	"os"
	"strings"
	"testing"
)

// TestRevisionNamesTheLinkedClient checks that the descriptor's revision is
// about the binary rather than about what somebody wrote down.
//
// A version written out as a constant is right on the day it is written. This
// one is read from the build information, and the fallback is only reached by a
// binary that carries none, so the test that matters is that the two agree with
// the module requirement beside them.
func TestRevisionNamesTheLinkedClient(t *testing.T) {
	revision := clientRevision()
	if !strings.HasPrefix(revision, "rueidis v") {
		t.Errorf("the revision is %q, which does not name the client library and a version", revision)
	}

	module, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatalf("reading the module requirements: %v", err)
	}
	if !strings.Contains(string(module), clientModule+" "+clientVersionWrittenAgainst) {
		t.Errorf("the fallback version %q is not the one go.mod requires, so a binary with no build information would publish the wrong revision",
			clientVersionWrittenAgainst)
	}
}
