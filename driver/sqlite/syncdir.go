package sqlite

// This no-op hook provides no additional directory-entry durability.
func syncDir(path string) error {
	_ = path
	return nil
}
