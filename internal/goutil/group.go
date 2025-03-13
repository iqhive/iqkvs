// Package goutil supplies small reflection and scheduling adapters.
package goutil

import "sync"

// StartGroup preserves task evaluation and wait-group lifetime.
func StartGroup(group *sync.WaitGroup, task func()) {
	group.Add(1)
	go func() { defer group.Done(); task() }()
}
