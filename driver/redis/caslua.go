package redis

import "github.com/iqhive/iqkvs/internal/rediswire"

// The programs the script and function strategies run are a wire format rather
// than an implementation detail, so they live in [rediswire] where both Redis
// drivers read one copy of them. What is here is the spelling this package's
// own code uses.
//
// Why the text is shared and not only the behaviour. A server caches a program
// under the digest of its source, so two drivers whose text differed by a byte
// would be two entries in that cache for one program, and two functions
// registered under one library name: whichever driver loaded the library last
// would replace the other's programs with its own. One copy of the text is the
// only arrangement in which that cannot happen, and the digest computed beside
// it is then the same digest on both sides.

// fromWire adapts a shared program to this driver's script type.
//
// The two types are separate on purpose. What this driver carries is unexported
// and what the shared package publishes is not, and a driver that exported the
// server's script identities would be publishing something a caller could come
// to depend on.
func fromWire(s rediswire.Script) luaScript {
	return luaScript{name: s.Name, keys: s.Keys, source: s.Source, sha: s.SHA}
}

// scriptsFor returns the programs one representation needs.
func scriptsFor(rep casRepresentation) casScripts {
	w := rediswire.ScriptsFor(rep)
	return casScripts{
		set:  fromWire(w.Set),
		swap: fromWire(w.Swap),
		drop: fromWire(w.Drop),
		many: fromWire(w.Many),
	}
}

// functionLibraryName is what the library is loaded under, and what the probe
// asks the server for. It is the project's name rather than a driver's because
// both Redis drivers run the same programs.
const functionLibraryName = rediswire.FunctionLibraryName

// FunctionLibrary returns the Redis Functions library the function mode calls.
//
// An operator loads it, with FUNCTION LOAD or FUNCTION LOAD REPLACE, before a
// store in that mode will open. It is not loaded by the constructor because
// loading it is provisioning, and the read-only diagnostics rule forbids a library from changing
// a server it was merely asked to talk to.
//
// It is the same text for both Redis drivers, under the same library name, so
// an operator who has loaded it for one has loaded it for the other. That is
// deliberate: two libraries with the same functions under different names would
// be two deployments to keep in step.
func FunctionLibrary() string { return rediswire.FunctionLibrary() }
