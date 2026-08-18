package main

import "fmt"

// This file is the incumbent call site, unchanged.
//
// Every line of it is written against the incumbent's GenericKVStore and
// against apierror's miss test, and none of it is edited by the migration.
// That is the claim the acceptance criteria item 20 makes and this module is what makes it
// checkable: if migrating needed a change here, the diff would be larger than
// one line and this file would say so.

// sessionStore is the interface this call site was written against. It is the
// incumbent's GenericKVStore, and legacy.GenericKVStore is the same method set,
// so a value of either satisfies it without this file importing anything.
type sessionStore interface {
	StorageLoad(key string) ([]byte, error)
	StorageSave(key string, value []byte) error
	StorageExpire(key string, seconds int) error
	StorageExists(key string) (bool, error)
	StoragePrefixScan(keyprefix string) ([]string, error)
	StorageDelete(key string) error
	StorageIncr(key string) (int, error)
	StorageDecr(key string) (int, error)
	Ready() bool
}

// loadSession reads a session, treating a miss the way the incumbent's callers
// treat one: with the 404 test, not by comparing against a sentinel this
// repository defines.
func loadSession(kvs sessionStore, id string) (string, bool, error) {
	value, err := kvs.StorageLoad("session:" + id)
	if is404(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return string(value), true, nil
}

// saveSession writes a session and gives it an expiry, which on the incumbent
// is two calls because the interface has no third.
func saveSession(kvs sessionStore, id, value string, seconds int) error {
	if err := kvs.StorageSave("session:"+id, []byte(value)); err != nil {
		return err
	}
	return kvs.StorageExpire("session:"+id, seconds)
}

// countVisit is the incumbent's counter: an ordinary value and a counter share
// a representation, so this works on a key StorageSave wrote as decimal text.
func countVisit(kvs sessionStore, id string) (int, error) {
	return kvs.StorageIncr("visits:" + id)
}

// listSessions is the incumbent's prefix scan, which materialises.
func listSessions(kvs sessionStore) ([]string, error) {
	return kvs.StoragePrefixScan("session:")
}

// describe is what the call site does with a store it was handed.
func describe(kvs sessionStore) string {
	return fmt.Sprintf("ready=%v", kvs.Ready())
}
