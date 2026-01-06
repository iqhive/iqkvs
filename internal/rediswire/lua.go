package rediswire

import (
	// The script cache is addressed by SHA-1 because that is what the Redis
	// protocol's EVALSHA takes. It is an identifier for a program this
	// repository wrote, not a defence against anything, and the protocol gives
	// no choice of digest.
	"crypto/sha1" //nolint:gosec // EVALSHA's identifier is SHA-1 by the protocol's definition.
	"encoding/hex"
	"strings"
)

// The programs the script and function strategies run.
//
// Every one of them reads its keys from KEYS and its arguments from ARGV, and
// none of them builds a command by joining strings: every redis.call names its
// command as a literal. the telemetry contract makes that a control rather than a style,
// and driver/redis holds each program to it, because a program that assembled a
// command out of a caller's bytes would be this repository's version of an
// injection.
//
// They are constants rather than a table because a package-level table is
// prohibited here, and they are assembled by [ScriptsFor] so that one
// representation's four programs are chosen together.
//
// They are in this package rather than in a driver because the text is the
// wire format. A server caches a program under the digest of its source, so a
// byte of difference between the two drivers would be two entries in that cache
// and two functions registered under one library name, and the second driver to
// load the library would silently replace the first driver's programs with its
// own. One copy of the text is the only arrangement in which that cannot
// happen.

// Representation is what a strategy stores for one key.
//
// It is the axis criterion 34 varies that changes the bytes on the
// server, which is why it is named here: two of the three keep a version and
// each keeps it somewhere different, and a store written under one is not
// readable as another.
type Representation uint8

const (
	// RepPlain stores the caller's bytes and keeps no version.
	RepPlain Representation = iota
	// RepEnvelope stores the version in front of the caller's bytes.
	RepEnvelope
	// RepSidecar stores the caller's bytes unchanged and the version in a key
	// beside them.
	RepSidecar
)

// VariableKeys marks a script whose key count is the size of the batch it is
// called with rather than a number fixed when the program was written.
const VariableKeys = -1

// Script is one program, the number of keys it takes and the identity the
// server caches it under.
//
// The key count is part of the script rather than of the call site because it
// is what separates keys from arguments on the wire: a script invoked with the
// wrong count reads a key as an argument, which in a cluster also means the
// command reaches the wrong node.
type Script struct {
	// Name is what the function is registered as in the library, and what an
	// error names.
	Name string
	// Keys is how many keys the script takes, or [VariableKeys] for a script
	// whose key count is the batch's size.
	Keys int
	// Source is the program. Everything it reads comes from KEYS and ARGV, and
	// nothing in it is built by concatenating a command name.
	Source string
	// SHA is the identity EVALSHA asks for, computed once so that the steady
	// state of a call is one round trip.
	SHA string
}

// Scripts are the programs one representation needs.
type Scripts struct {
	// Set writes a value and maintains the version.
	Set Script
	// Swap writes a value only if the version or the value is the expected
	// one.
	Swap Script
	// Drop removes a key only if the version is the expected one.
	Drop Script
	// Many writes several values in one command, which is what an indivisible
	// batch becomes.
	Many Script
}

// All returns the programs this representation has, so that a caller can walk
// them without naming each.
//
// A representation that keeps no version has one program and three zero values
// beside it, and those are skipped rather than returned: there is no program to
// hold to anything.
func (c Scripts) All() []Script {
	out := make([]Script, 0, 4)
	for _, script := range []Script{c.Set, c.Swap, c.Drop, c.Many} {
		if script.Name != "" {
			out = append(out, script)
		}
	}
	return out
}

// newScript computes a program's identity once.
func newScript(name string, keys int, source string) Script {
	sum := sha1.Sum([]byte(source)) //nolint:gosec // the protocol names the digest; see the import.
	return Script{Name: name, Keys: keys, Source: source, SHA: hex.EncodeToString(sum[:])}
}

// luaEnvelopeHelpers reads the version out of a stored value.
//
// A value with no envelope is another client's, and it is reported as a
// negative version so that it matches no expectation a caller can hold: a
// compare-and-swap against it refuses rather than replacing data whose shape
// this driver does not understand.
const luaEnvelopeHelpers = `local function iqver(raw)
  if not raw then return 0 end
  if string.sub(raw, 1, 4) ~= 'iq1|' then return -1 end
  local bar = string.find(raw, '|', 5, true)
  if not bar then return -1 end
  local field = string.sub(raw, 5, bar - 1)
  local n = tonumber(field)
  if not n or n < 1 then return -1 end
  if tostring(n) ~= field then return -1 end
  return n
end
local function iqpayload(raw)
  local bar = string.find(raw, '|', 5, true)
  return string.sub(raw, bar + 1)
end
local function iqwrite(key, value, px)
  if px > 0 then
    redis.call('SET', key, value, 'PX', px)
  elseif px < 0 then
    redis.call('SET', key, value, 'KEEPTTL')
  else
    redis.call('SET', key, value)
  end
end
`

// luaEnvelopeSet writes a value into a fresh envelope at the next version.
const luaEnvelopeSet = luaEnvelopeHelpers + `local raw = redis.call('GET', KEYS[1])
local cond = ARGV[3]
if cond == 'NX' and raw then return {'0'} end
if cond == 'XX' and not raw then return {'0'} end
local cur = iqver(raw)
local prev = false
if raw then
  if cur > 0 then prev = iqpayload(raw) else prev = raw end
end
if cur < 0 then cur = 0 end
local nextv = cur + 1
iqwrite(KEYS[1], 'iq1|' .. tostring(nextv) .. '|' .. ARGV[1], tonumber(ARGV[2]))
if ARGV[4] == '1' and prev then return {'1', tostring(nextv), prev} end
return {'1', tostring(nextv)}
`

// luaEnvelopeSwap writes only if the version, or the value, is the expected one.
const luaEnvelopeSwap = luaEnvelopeHelpers + `local raw = redis.call('GET', KEYS[1])
local cur = iqver(raw)
if ARGV[1] == 'val' then
  if not raw then return {'0'} end
  local p = raw
  if cur > 0 then p = iqpayload(raw) end
  if p ~= ARGV[2] then return {'0'} end
  if cur < 0 then cur = 0 end
else
  if cur < 0 then return {'0'} end
  if tostring(cur) ~= ARGV[2] then return {'0'} end
end
local nextv = cur + 1
iqwrite(KEYS[1], 'iq1|' .. tostring(nextv) .. '|' .. ARGV[3], tonumber(ARGV[4]))
return {'1', tostring(nextv)}
`

// luaEnvelopeDrop removes a key only if its version is the expected one.
const luaEnvelopeDrop = luaEnvelopeHelpers + `local cur = iqver(redis.call('GET', KEYS[1]))
if cur < 1 then return 0 end
if tostring(cur) ~= ARGV[1] then return 0 end
redis.call('UNLINK', KEYS[1])
return 1
`

// luaEnvelopeMany writes a batch of values, each into its own fresh envelope.
const luaEnvelopeMany = luaEnvelopeHelpers + `for i = 1, #KEYS do
  local cur = iqver(redis.call('GET', KEYS[i]))
  if cur < 0 then cur = 0 end
  iqwrite(KEYS[i], 'iq1|' .. tostring(cur + 1) .. '|' .. ARGV[i * 2 - 1], tonumber(ARGV[i * 2]))
end
return 1
`

// luaSidecarHelpers write a value and its version key with one expiry between
// them.
//
// Keeping the two expiries together is the whole difficulty of the sidecar: a
// version key that outlives its value would answer for a key that is not there,
// and one that dies first would leave a value whose version restarts at one.
const luaSidecarHelpers = `local function iqversion(datakey, verkey)
  if redis.call('EXISTS', datakey) == 0 then return 0 end
  local raw = redis.call('GET', verkey)
  if not raw then return -1 end
  local n = tonumber(raw)
  if not n or n < 1 then return -1 end
  return n
end
local function iqwrite(datakey, verkey, value, version, px)
  if px > 0 then
    redis.call('SET', verkey, version, 'PX', px)
    redis.call('SET', datakey, value, 'PX', px)
  elseif px < 0 then
    redis.call('SET', verkey, version, 'KEEPTTL')
    redis.call('SET', datakey, value, 'KEEPTTL')
  else
    redis.call('SET', verkey, version)
    redis.call('SET', datakey, value)
  end
end
`

// luaSidecarSet writes a value and moves its version on.
const luaSidecarSet = luaSidecarHelpers + `local exists = redis.call('EXISTS', KEYS[1])
local cond = ARGV[3]
if cond == 'NX' and exists == 1 then return {'0'} end
if cond == 'XX' and exists == 0 then return {'0'} end
local prev = false
if ARGV[4] == '1' and exists == 1 then prev = redis.call('GET', KEYS[1]) end
local cur = iqversion(KEYS[1], KEYS[2])
if cur < 0 then cur = 0 end
local nextv = cur + 1
iqwrite(KEYS[1], KEYS[2], ARGV[1], tostring(nextv), tonumber(ARGV[2]))
if prev then return {'1', tostring(nextv), prev} end
return {'1', tostring(nextv)}
`

// luaSidecarSwap writes only if the version, or the value, is the expected one.
const luaSidecarSwap = luaSidecarHelpers + `local cur = iqversion(KEYS[1], KEYS[2])
if ARGV[1] == 'val' then
  if redis.call('EXISTS', KEYS[1]) == 0 then return {'0'} end
  if redis.call('GET', KEYS[1]) ~= ARGV[2] then return {'0'} end
  if cur < 0 then cur = 0 end
else
  if cur < 0 then return {'0'} end
  if tostring(cur) ~= ARGV[2] then return {'0'} end
end
local nextv = cur + 1
iqwrite(KEYS[1], KEYS[2], ARGV[3], tostring(nextv), tonumber(ARGV[4]))
return {'1', tostring(nextv)}
`

// luaSidecarDrop removes a value and its version key together.
const luaSidecarDrop = luaSidecarHelpers + `local cur = iqversion(KEYS[1], KEYS[2])
if cur < 1 then return 0 end
if tostring(cur) ~= ARGV[1] then return 0 end
redis.call('UNLINK', KEYS[1], KEYS[2])
return 1
`

// luaSidecarMany writes a batch of values and moves each version on.
const luaSidecarMany = luaSidecarHelpers + `for i = 1, #KEYS, 2 do
  local at = math.floor((i + 1) / 2)
  local cur = iqversion(KEYS[i], KEYS[i + 1])
  if cur < 0 then cur = 0 end
  iqwrite(KEYS[i], KEYS[i + 1], ARGV[at * 2 - 1], tostring(cur + 1), tonumber(ARGV[at * 2]))
end
return 1
`

// luaValueSwap writes only if the value already stored is the expected one.
//
// It is the one program an unversioned mode needs, because such a mode stores
// exactly what the caller gave and keeps no bookkeeping: every other operation
// is the command the store from Open already sends.
const luaValueSwap = `local cur = redis.call('GET', KEYS[1])
if not cur then return 0 end
if cur ~= ARGV[1] then return 0 end
local px = tonumber(ARGV[3])
if px > 0 then
  redis.call('SET', KEYS[1], ARGV[2], 'PX', px)
elseif px < 0 then
  redis.call('SET', KEYS[1], ARGV[2], 'KEEPTTL')
else
  redis.call('SET', KEYS[1], ARGV[2])
end
return 1
`

// ScriptsFor returns the programs one representation needs.
//
// The unversioned representation has one, and the zero values beside it are not
// an oversight: there is nothing to maintain, so a write is the store's own
// command and only the comparison is a program. [Scripts.All] skips them.
func ScriptsFor(rep Representation) Scripts {
	switch rep {
	case RepEnvelope:
		return Scripts{
			Set:  newScript("iqkvs_env_set", 1, luaEnvelopeSet),
			Swap: newScript("iqkvs_env_swap", 1, luaEnvelopeSwap),
			Drop: newScript("iqkvs_env_drop", 1, luaEnvelopeDrop),
			Many: newScript("iqkvs_env_many", VariableKeys, luaEnvelopeMany),
		}
	case RepSidecar:
		return Scripts{
			Set:  newScript("iqkvs_side_set", 2, luaSidecarSet),
			Swap: newScript("iqkvs_side_swap", 2, luaSidecarSwap),
			Drop: newScript("iqkvs_side_drop", 2, luaSidecarDrop),
			Many: newScript("iqkvs_side_many", VariableKeys, luaSidecarMany),
		}
	case RepPlain:
		return Scripts{Swap: newScript("iqkvs_value_swap", 1, luaValueSwap)}
	default:
		return Scripts{Swap: newScript("iqkvs_value_swap", 1, luaValueSwap)}
	}
}

// FunctionLibraryName is what the library is loaded under, and what a probe
// asks the server for.
//
// It is the project's name rather than a driver's because both Redis drivers
// run the same programs: a library loaded for one is the library the other
// calls, and two libraries with the same functions under different names would
// be two deployments to keep in step.
const FunctionLibraryName = "iqkvs"

// FunctionLibrary returns the Redis Functions library the function mode calls.
//
// An operator loads it, with FUNCTION LOAD or FUNCTION LOAD REPLACE, before a
// store in that mode will open. It is not loaded by a constructor because
// loading it is provisioning, and the read-only diagnostics rule forbids a library from changing
// a server it was merely asked to talk to.
//
// The bodies are the same text the script mode sends. A Redis Function takes
// its keys and its arguments as parameters, so the parameters are named KEYS
// and ARGV and each program is the same bytes in both deliveries, which is what
// makes candidate (c) a comparison of delivery rather than of algorithm.
func FunctionLibrary() string {
	var b strings.Builder
	b.WriteString("#!lua name=" + FunctionLibraryName + "\n\n")
	scripts := ScriptsFor(RepSidecar).All()
	scripts = append(scripts, ScriptsFor(RepPlain).All()...)
	for _, script := range scripts {
		b.WriteString("local function " + script.Name + "(KEYS, ARGV)\n")
		b.WriteString(script.Source)
		b.WriteString("end\n")
		b.WriteString("redis.register_function('" + script.Name + "', " + script.Name + ")\n\n")
	}
	return b.String()
}
