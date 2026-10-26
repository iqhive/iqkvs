// Command iqkvs-consumer-memoryonly is a synthetic consumer that imports
// everything a user of the in-process engines would import, and nothing else.
//
// CI builds it with the workspace disabled and then asserts two things: that
// its module graph is exactly itself and iqkvs, and that its transitive package
// imports contain nothing outside the standard library. That is what makes
// "the root module has no dependencies" a fact rather than an intention.
//
// As public packages land, add them here. A package that cannot be added
// without pulling in a dependency does not belong in the root module.
//
// Internal packages are deliberately absent: Go's import rules already prevent
// a consumer from reaching them, and the root module's own single-line module
// graph covers their dependencies.
package main

import (
	"fmt"

	_ "github.com/iqhive/iqkvs"
	_ "github.com/iqhive/iqkvs/codec"
	_ "github.com/iqhive/iqkvs/emulate"
	_ "github.com/iqhive/iqkvs/kvtest"
	_ "github.com/iqhive/iqkvs/memory"
	_ "github.com/iqhive/iqkvs/namespace"
	_ "github.com/iqhive/iqkvs/null"
)

func main() {
	fmt.Println("iqkvs memory-only consumer built successfully")
}
