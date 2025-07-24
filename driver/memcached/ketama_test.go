package memcached

import (
	"hash/crc32"
	"strconv"
	"testing"
)

// TestTheTwoDistributionsAreDifferentFunctions is the same finding without a
// socket, which is what makes it a statement about the two clients' code rather
// than about a run.
func TestTheTwoDistributionsAreDifferentFunctions(t *testing.T) {
	servers := []string{"a:11211", "b:11211", "c:11211"}
	ring := newKetamaRing(servers)

	// The maintained client's own rule, written here from its source rather
	// than called, so that this test states what it expects instead of
	// comparing an implementation with itself.
	adapterPick := func(key string) int {
		return int(crc32.ChecksumIEEE([]byte(key)) % uint32(len(servers)))
	}

	same := 0
	const keys = 1000
	for i := range keys {
		key := "k" + strconv.Itoa(i)
		if ring.pick(key) == adapterPick(key) {
			same++
		}
	}
	if same == keys {
		t.Fatal("ketama and the modulus placed every key on the same server, which two unrelated hashes do not do")
	}
	t.Logf("ketama and the maintained client's modulus agree about %d of %d keys over three servers", same, keys)
}

// TestTheRingIsTheSameWhateverOrderTheServersAreGivenIn decides that two
// processes configured with the same servers in different orders agree.
//
// It matters because a deployment lists its servers in whatever order its
// configuration management produces, and a ring that depended on the order
// would put the same key in two places across a fleet.
func TestTheRingIsTheSameWhateverOrderTheServersAreGivenIn(t *testing.T) {
	forwards := []string{"a:11211", "b:11211", "c:11211"}
	backwards := []string{"c:11211", "b:11211", "a:11211"}
	first := newKetamaRing(forwards)
	second := newKetamaRing(backwards)

	for i := range 1000 {
		key := "k" + strconv.Itoa(i)
		if forwards[first.pick(key)] != backwards[second.pick(key)] {
			t.Fatalf("key %q goes to %s in one order and %s in the other",
				key, forwards[first.pick(key)], backwards[second.pick(key)])
		}
	}
}

// TestRemovingAServerMovesOnlyItsKeys is the property consistent hashing exists
// for, and the reason this driver does not use a modulus.
//
// A modulus over the number of servers moves almost every key when a server is
// added or removed, and moving a key in a cache means the value is gone. The
// ring moves only the keys the departed server held.
func TestRemovingAServerMovesOnlyItsKeys(t *testing.T) {
	all := []string{"a:11211", "b:11211", "c:11211", "d:11211"}
	fewer := []string{"a:11211", "b:11211", "c:11211"}
	before := newKetamaRing(all)
	after := newKetamaRing(fewer)

	const keys = 4000
	moved, held := 0, 0
	for i := range keys {
		key := "k" + strconv.Itoa(i)
		was := all[before.pick(key)]
		if was == "d:11211" {
			held++
			continue
		}
		if fewer[after.pick(key)] != was {
			moved++
		}
	}
	if held == 0 {
		t.Fatal("the removed server held none of the keys, so this decides nothing")
	}
	if moved != 0 {
		t.Errorf("%d keys of the %d the remaining servers held moved when a fourth server was removed", moved, keys-held)
	}
}

// TestTheRingPlacesTheseKeysOnTheseServers pins the ring itself, which nothing
// did.
//
// Every other check on the placement compares the ring with itself. The
// comparison against the maintained client asks whether two rules differ, the
// order-independence case asks whether one ring equals another built the same
// way, and the removal case asks what moves when a server goes: all three go on
// passing when the ring changes, because both sides of each of them change
// together. That was shown rather than reasoned, by building the ring with a
// different number of points per server in a scratch copy: the whole of this
// package passed, and so did the comparison against two live servers. A change
// to the ring moves keys between servers and presents as a cache that has lost
// everything, so the one thing that must not move quietly is exactly the thing
// nothing was watching.
//
// The expected servers were computed outside this repository from the published
// libketama algorithm, which is forty MD5 digests of the address followed by a
// hyphen and the digest's number, each digest read as four little-endian
// positions of four bytes. So this is a check against the algorithm rather than
// a photograph of whatever the code did on the day, and a failure here means
// one of two things: the ring stopped being libketama, or it never was.
func TestTheRingPlacesTheseKeysOnTheseServers(t *testing.T) {
	servers := []string{"a:11211", "b:11211", "c:11211"}
	ring := newKetamaRing(servers)

	for _, tc := range []struct {
		key  string
		want string
	}{
		{"k0", "c:11211"},
		{"k1", "b:11211"},
		{"k2", "b:11211"},
		{"k3", "c:11211"},
		{"k4", "b:11211"},
		{"k5", "b:11211"},
		{"k6", "b:11211"},
		{"k7", "a:11211"},
		{"k8", "c:11211"},
		{"k9", "a:11211"},
		{"user:1", "b:11211"},
		{"user:2", "a:11211"},
		{"session/abc", "b:11211"},
		// The empty key and a one-byte key, because a hash of nothing is a
		// position like any other and a ring that special-cased either would
		// send those keys somewhere no other client sends them.
		{"", "a:11211"},
		{"a", "a:11211"},
	} {
		if got := servers[ring.pick(tc.key)]; got != tc.want {
			t.Errorf("the ring places %q on %s, and libketama places it on %s; every key has moved and every value behind them is gone",
				tc.key, got, tc.want)
		}
	}
}
