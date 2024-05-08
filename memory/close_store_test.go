package memory_test

import "testing"

// closeStore is shared by the memory contract cases.
func closeStore(t *testing.T, built any) {
	t.Helper()
	if c, ok := built.(interface{ Close() error }); ok {
		if err := c.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}
}
