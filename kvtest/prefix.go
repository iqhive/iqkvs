package kvtest

import (
	"crypto/rand"
	"encoding/base32"
)

// prefixEntropy uses a filename-safe alphabet so prefixes work with both
// remote keys and directory-backed stores.
func prefixEntropy() string {
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		panic(err)
	}
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(entropy[:])
}
