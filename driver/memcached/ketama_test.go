package memcached

import (
	"hash/crc32"
	"strconv"
	"testing"
)

// TestTheAdapterAndTheInHouseClientsDisagreeAboutWhereAKeyLives pins the answer
// to the question section 32 leaves open.
//
// memcached servers do not know about each other, so which server holds a key
// is entirely the client's decision. If two clients decide differently then
// changing Config.Protocol against a live deployment of more than one server
// moves keys, and what a caller sees is a cache that has lost everything rather
// than an error. Whether they agree therefore has to be checked rather than
// assumed, and whichever answer it gives has to be pinned by a test and stated
// in the mapping document, because a difference nobody wrote down is a
// migration that loses a cache.
//
// The answer is that they do not agree. The three clients written here use
// ketama consistent hashing, which is what section 32 names. The maintained
// client uses a modulus of a CRC over the number of servers, which is a
// different function and a different arithmetic.
func TestTheAdapterAndTheInHouseClientsDisagreeAboutWhereAKeyLives(t *testing.T) {
	first := newFakeServer(t)
	second := newFakeServer(t)
	addrs := []string{first.Addr(), second.Addr()}

	const keys = 1000
	ctx := t.Context()

	adapter, err := Open(ctx, Config{Addrs: addrs, Protocol: ProtocolAdapter, Timeout: testTimeout})
	if err != nil {
		t.Fatalf("opening the adapter: %v", err)
	}
	defer func() { _ = adapter.Close() }()

	for i := range keys {
		key := "ketama/" + strconv.Itoa(i)
		if err := adapter.Set(ctx, key, []byte(key)); err != nil {
			t.Fatalf("writing %d keys through the adapter: %v", keys, err)
		}
	}
	if total := first.Len() + second.Len(); total != keys {
		t.Fatalf("the two servers hold %d of the %d keys written", total, keys)
	}

	meta, err := Open(ctx, Config{Addrs: addrs, Protocol: ProtocolMeta, Timeout: testTimeout})
	if err != nil {
		t.Fatalf("opening the meta client: %v", err)
	}
	defer func() { _ = meta.Close() }()

	agreed := 0
	for i := range keys {
		key := "ketama/" + strconv.Itoa(i)
		switch _, found, err := meta.Get(ctx, key); {
		case err != nil:
			t.Fatalf("reading through the meta client: %v", err)
		default:
			if found {
				agreed++
			}
		}
	}

	// The number is pinned rather than described, because the point of the test
	// is that somebody wrote the answer down. Two clients that agreed would
	// find every key; these find about half, which is what two unrelated
	// hash functions over two servers give.
	if agreed == keys {
		t.Fatalf("the two clients agreed about every key, and MAPPING.md says they do not; if this is now true the document has to change with it")
	}
	if agreed == 0 {
		t.Fatalf("the two clients agreed about no key at all, which is not a hash disagreement but a test that wrote and read nothing")
	}
	t.Logf("%d of %d keys written by the adapter were found by the meta client, so the two clients place about %d per cent of keys on the same server",
		agreed, keys, agreed*100/keys)
}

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

// TestOneServerMakesTheQuestionDisappear decides the case a deployment can rely
// on: with one server every client agrees, because there is nothing to choose.
func TestOneServerMakesTheQuestionDisappear(t *testing.T) {
	server := newFakeServer(t)
	ctx := t.Context()

	adapter, err := Open(ctx, Config{Addrs: []string{server.Addr()}, Protocol: ProtocolAdapter, Timeout: testTimeout})
	if err != nil {
		t.Fatalf("opening the adapter: %v", err)
	}
	defer func() { _ = adapter.Close() }()
	meta, err := Open(ctx, Config{Addrs: []string{server.Addr()}, Protocol: ProtocolMeta, Timeout: testTimeout})
	if err != nil {
		t.Fatalf("opening the meta client: %v", err)
	}
	defer func() { _ = meta.Close() }()

	for i := range 200 {
		key := "single/" + strconv.Itoa(i)
		if err := adapter.Set(ctx, key, []byte(key)); err != nil {
			t.Fatalf("writing: %v", err)
		}
		if _, found, err := meta.Get(ctx, key); err != nil || !found {
			t.Fatalf("the meta client did not find %q written by the adapter: found=%v err=%v", key, found, err)
		}
	}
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
