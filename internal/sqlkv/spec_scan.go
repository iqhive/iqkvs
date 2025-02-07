package sqlkv

// ScanSpec is the enumeration group's strategies.
type ScanSpec struct {
	// Paging is how a page is cut.
	Paging PagingStrategy
}

// PagingStrategy is how a scan page is bounded in bytes.
type PagingStrategy uint8

// The paging strategies. The zero value withdraws enumeration.
const (
	// PagingStepped stops stepping once the page's value bytes reach the
	// budget, counted in Go (SQLite).
	PagingStepped PagingStrategy = iota + 1
	// PagingWindowed cuts the page on the server with a running-sum window
	// under the LIMIT (PostgreSQL).
	PagingWindowed
)
