// Command hero supplies iqkvs scenes to the shared github.com/iqhive/banner CLI.
// Run go run ./examples/hero or go run ./examples/hero -svg docs/hero.svg from the repository root. The 25-second loop
// keeps the original scenes with longer reading holds and staged supporting points.
// See README.md in this directory for layout, timing and shared-package development.
package main

//go:generate go run . -svg ../../docs/hero.svg

import (
	"io"
	"os"

	"github.com/iqhive/banner"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }
func run(args []string, stdout, stderr io.Writer) int {
	return banner.RunCLI(args, stdout, stderr, build)
}
