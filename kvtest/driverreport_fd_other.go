//go:build !linux

package kvtest

// openDescriptors reports that this platform does not publish a descriptor
// count, so the leak check compares goroutines alone and says so.
func openDescriptors() int { return 0 }

// descriptorsCounted reports that this platform publishes no descriptor count,
// so the leak check's descriptor half decides nothing here.
func descriptorsCounted() bool { return false }
