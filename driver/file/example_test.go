package file_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/file"
)

// ExampleOpen keeps values on the local filesystem, with nothing running and
// no dependency beyond the standard library.
//
// One process at a time: the directory is locked, and a second Open fails
// rather than corrupting anything.
func ExampleOpen() {
	ctx := context.Background()

	dir, err := os.MkdirTemp("", "iqkvs-example")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = os.RemoveAll(dir) }()

	store, err := file.Open(ctx, file.Config{Dir: filepath.Join(dir, "data")})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = store.Close() }()

	if err := store.Set(ctx, "greeting", []byte("hello")); err != nil {
		fmt.Println(err)
		return
	}
	value, found, err := store.Get(ctx, "greeting")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(found, string(value))

	// A write that returned has reached the disk, and the descriptor says so.
	// With Sync off it would say OSBuffered instead, which is the whole of the
	// trade and is visible to Require rather than buried in a comment.
	fmt.Println(iqkvs.Inspect(store).Durability)

	// Output:
	// true hello
	// fsynced
}
