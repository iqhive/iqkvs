//go:build 386 || arm || mips || mipsle || amd64p32 || armbe || mips64p32 || mips64p32le || ppc || riscv || s390 || sparc

package wordsize

// This file is built only for the GOARCH values whose int is 32 bits: the four
// the go command builds for, and the ones it knows of and does not. Building
// for any of them fails here, on purpose, with a name that says why. The
// library is 64-bit only, and without this the build failed with
// constant-overflow errors in the engines, which say nothing about the reason.
const _ = iqkvs_requires_a_64_bit_platform
