package codec_test

import (
	"fmt"

	"github.com/iqhive/iqkvs/codec"
)

// ExampleJSON encodes and decodes a value, and shows what a codec publishes
// about itself.
//
// A codec is not only an encoder: it says which capabilities it invalidates,
// so that a typed store built over it can withdraw them from its descriptor
// rather than letting a caller compare encoded bytes and get a wrong answer.
func ExampleJSON() {
	type session struct {
		User string
	}

	c := codec.JSON[session]()

	// Encode appends to a buffer the caller owns, so a hot path can reuse one
	// and the encoding costs no allocation of its own.
	encoded, err := c.Encode(nil, session{User: "ada"})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(string(encoded))

	decoded, err := c.Decode(encoded)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(decoded.User)

	// Output:
	// {"User":"ada"}
	// ada
}
