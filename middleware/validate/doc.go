// Package validate rejects requests a store would have to reject anyway.
//
// A backend refuses an oversized key by sending it, waiting for a round trip,
// and returning an error; some refuse it by truncating instead, and one or two
// accept it and lose it. This wrapper applies the store's declared limits
// before any of that, so the failure happens in the caller's own goroutine,
// with a message naming the key's length and the limit, before a byte moves.
//
// It checks what the descriptor says. A store that declares no key limit gets
// no key check, because inventing one here would refuse work the backend would
// have accepted. What it adds beyond the descriptor is the portable rules,
// which are stricter than any single backend and are what a caller enables
// when they want code that will still work after the backend changes.
//
// Nothing is allocated on a request that passes.
package validate
