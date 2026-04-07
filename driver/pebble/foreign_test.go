package pebble_test

import (
	"errors"
	"strings"
	"testing"

	pdb "github.com/cockroachdb/pebble/v2"

	"github.com/iqhive/iqkvs"
)

// A key written through the escape hatch in some other format is reported as
// corrupt rather than returned as a value, and a key the caller never wrote is
// never read as one of the driver's own records.
func TestForeignValuesAreCorrupt(t *testing.T) {
	s := open(t)
	// 'd' is the prefix of the caller's keyspace; the escape hatch is the
	// only way to put something there that this driver did not encode.
	if err := s.DB().Set([]byte("dforeign"), []byte("FOREIGN-PAYLOAD"), pdb.NoSync); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Get(t.Context(), "foreign"); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("a foreign value read as %v, want ErrCorrupt", err)
	}
	// An error that says the value is corrupt must not quote it.
	if _, _, err := s.Get(t.Context(), "foreign"); err != nil && strings.Contains(err.Error(), "FOREIGN-PAYLOAD") {
		t.Errorf("the error quotes the value it refused: %v", err)
	}
}
