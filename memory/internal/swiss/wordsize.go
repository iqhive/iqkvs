package swiss

// This package does not import the root package, which is how every other
// package that fails on a 32-bit build reaches the refusal in
// internal/wordsize, and MaxEntries overflows a 32-bit int. Importing the
// refusal here keeps the go command from building this package on a 32-bit
// platform at all, so the error a user sees is the one that says why.
import _ "github.com/iqhive/iqkvs/internal/wordsize"
