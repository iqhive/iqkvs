package generic_test

import (
	"fmt"

	"github.com/iqhive/iqkvs/memory/generic"
)

// A store of typed keys and typed values, with nothing encoded on the way in or
// decoded on the way out, and a construction that refuses to build anything the
// collector would have to trace.
func ExampleNewReadMostly() {
	type coordinate struct{ Lat, Lon float64 }

	s := generic.NewReadMostly[int64, coordinate](generic.Config[coordinate]{
		RequirePointerFree: true,
	})
	defer func() { _ = s.Close() }()

	if err := s.Set(51, coordinate{Lat: 51.5, Lon: -0.12}); err != nil {
		fmt.Println(err)
		return
	}

	where, ok := s.Get(51)
	fmt.Println(where.Lat, ok)
	fmt.Println(s.Descriptor().GCPointersPerEntry, "pointers traced per entry")

	// Output:
	// 51.5 true
	// 0 pointers traced per entry
}

// What a value type costs, before a store is built from it. The count is per
// entry, so it is also the factor by which the collector's work grows with the
// number of entries.
func ExampleDescribeType() {
	type route struct {
		ID   int64
		Name string
		Hops []string
	}

	fmt.Println(generic.DescribeType[int64]())
	fmt.Println(generic.DescribeType[route]().Pointers, generic.DescribeType[route]().FirstPointer)

	// Output:
	// int64 (8 bytes, pointer-free)
	// 2 route.Name
}
