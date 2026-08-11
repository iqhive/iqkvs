package legacy_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/legacy"
	"github.com/iqhive/iqkvs/memory"
)

// The incumbent's own tests, run against Adapt over a store from this
// repository.
//
// These are the seven test functions of the incumbent's
// storage_memory_test.go, with their assertions unchanged. The
// only edits are the constructor, which is Adapt over memory.NewBalanced rather
// than NewKVSMemory, and TestStorageExpire's expiry check, which the incumbent
// made through an unexported method and this one makes through
// iqkvs.ExpirationReader because that is where the same fact lives here.
//
// The suite's eighth function, testKVS, is in ported_interface_test.go. Its
// Bigtable arm is not ported; the reason is there.

const (
	dummyKey   = "test"  // storage_memory_test.go:8
	dummyValue = "12345" // storage_memory_test.go:9
)

// adapted builds the store the ported tests run against.
func adapted(t *testing.T, opts ...legacy.Option) legacy.GenericKVStore {
	t.Helper()
	return legacy.Adapt(memory.NewBalanced(memory.Config{}), opts...)
}

// TestStorageSave is storage_memory_test.go:11-16.
func TestStorageSave(t *testing.T) {
	mock := adapted(t)
	if err := mock.StorageSave(dummyKey, []byte(dummyValue)); err != nil {
		t.Errorf("StorageSave failed: %v", err)
	}
}

// TestStorageLoad is storage_memory_test.go:18-30.
func TestStorageLoad(t *testing.T) {
	mock := adapted(t)
	if err := mock.StorageSave(dummyKey, []byte(dummyValue)); err != nil {
		t.Errorf("StorageLoad failed: %v", err)
	}
	value, err := mock.StorageLoad(dummyKey)
	if err != nil {
		t.Errorf("StorageLoad failed: %v", err)
	}
	if string(value) != dummyValue {
		t.Errorf("StorageLoad failed, want: %s, got: %s", dummyValue, string(value))
	}
}

// TestStorageExpire is storage_memory_test.go:32-50.
//
// The incumbent read the expiry back with storageLoadWithExpiration, an
// unexported method on its own type. The fact it asserted -- the key has an
// expiry, that expiry is in the future, and the value is unchanged -- is what
// iqkvs.ExpirationReader reports, so that is what this asks.
func TestStorageExpire(t *testing.T) {
	store := memory.NewBalanced(memory.Config{})
	mock := legacy.Adapt(store)
	if err := mock.StorageSave(dummyKey, []byte(dummyValue)); err != nil {
		t.Errorf("StorageSave failed: %v", err)
	}
	if err := mock.StorageExpire(dummyKey, 60); err != nil {
		t.Errorf("StorageExpire failed: %v", err)
	}

	reader, ok := iqkvs.FeaturesOf(store).ExpirationReader()
	if !ok {
		t.Fatal("this store cannot report an expiry, so the ported assertion has nothing to read")
	}
	info, err := reader.Expiration(t.Context(), dummyKey)
	if err != nil {
		t.Errorf("StorageLoad failed: %v", err)
	}
	if info.State != iqkvs.ExpirationScheduled {
		t.Fatalf("invalid expire time: the key is %v", info.State)
	}
	if info.Remaining <= 0 {
		t.Errorf("invalid expire time: %v remaining", info.Remaining)
	}
	value, err := mock.StorageLoad(dummyKey)
	if err != nil {
		t.Errorf("StorageLoad failed: %v", err)
	}
	if string(value) != dummyValue {
		t.Errorf("StorageLoad failed, want: %s, got: %s", dummyValue, string(value))
	}
}

// TestStorageExists is storage_memory_test.go:52-64.
func TestStorageExists(t *testing.T) {
	mock := adapted(t)
	if err := mock.StorageSave(dummyKey, []byte(dummyValue)); err != nil {
		t.Errorf("StorageSave failed: %v", err)
	}
	exists, err := mock.StorageExists(dummyKey)
	if err != nil {
		t.Errorf("StorageExists failed: %v", err)
	}
	if !exists {
		t.Errorf("want: %v, got: %v", true, exists)
	}
}

// TestStorageIncr is storage_memory_test.go:66-78, and it is the sharpest of
// the seven: a value saved as the text "12345" by StorageSave is incremented in
// place to 12346, so an ordinary value and a counter are the same thing to this
// interface. Adapt preserves that, which is why it requires a store whose
// counters are decimal text.
func TestStorageIncr(t *testing.T) {
	mock := adapted(t)
	if err := mock.StorageSave(dummyKey, []byte(dummyValue)); err != nil {
		t.Errorf("StorageSave failed: %v", err)
	}
	incred, err := mock.StorageIncr(dummyKey)
	if err != nil {
		t.Errorf("StorageIncr failed: %v", err)
	}
	if incred != 12346 {
		t.Errorf("incorrect value, want: %v, got: %v", 12346, incred)
	}
}

// TestStorageDecr is storage_memory_test.go:80-92.
func TestStorageDecr(t *testing.T) {
	mock := adapted(t)
	if err := mock.StorageSave(dummyKey, []byte(dummyValue)); err != nil {
		t.Errorf("StorageSave failed: %v", err)
	}
	decred, err := mock.StorageDecr(dummyKey)
	if err != nil {
		t.Errorf("StorageDecr failed: %v", err)
	}
	if decred != 12344 {
		t.Errorf("incorrect value, want: %v, got: %v", 12344, decred)
	}
}

// TestStoragePrefixScan is storage_memory_test.go:94-106.
func TestStoragePrefixScan(t *testing.T) {
	mock := adapted(t)
	if err := mock.StorageSave(dummyKey, []byte(dummyValue)); err != nil {
		t.Errorf("StorageSave failed: %v", err)
	}
	keys, err := mock.StoragePrefixScan("t")
	if err != nil {
		t.Errorf("StoragePrefixScan failed: %v", err)
	}
	if keys[0] != "test" {
		t.Errorf("incorrect scanning results, got:%v", keys)
	}
}
