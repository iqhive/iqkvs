package iqkvs

// A 32-bit build of any package that imports this one fails in
// internal/wordsize with "undefined: iqkvs_requires_a_64_bit_platform", which
// says why, rather than with the constant overflows behind it, which do not.
// The library is 64-bit only.
import _ "github.com/iqhive/iqkvs/internal/wordsize"
