package retry

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/backoff"
)

// Defaults are what a caller who passes no options gets.
//
// The delays are much longer than the ones [iqkvs.Update] uses between
// compare-and-swap attempts, and for the reason that separates the two cases: a
// contended swap is resolved inside this process in microseconds, while a
// backend that just refused a connection needs long enough to have done
// something about it. A first retry after ten milliseconds is soon enough to
// hide a dropped packet and late enough not to be the same packet again.
const (
	// DefaultMaxAttempts includes the first attempt, so the default is one
	// call and two retries.
	DefaultMaxAttempts = 3

	// DefaultBaseDelay is the first interval, of which a random half is taken.
	DefaultBaseDelay = 10 * time.Millisecond

	// DefaultMaxDelay is the longest interval the doubling reaches.
	DefaultMaxDelay = time.Second

	// DefaultBudgetRetries and DefaultBudgetWindow bound the retries this
	// wrapper issues in aggregate, across every caller sharing it.
	DefaultBudgetRetries = 100
	DefaultBudgetWindow  = time.Second
)

// Options configures the wrapper.
type Options struct {
	// MaxAttempts is the total number of attempts, the first included. One
	// means never retry. Zero means [DefaultMaxAttempts].
	MaxAttempts int

	// BaseDelay is the first backoff interval and MaxDelay is the longest the
	// doubling reaches. Zero means the defaults.
	BaseDelay time.Duration
	MaxDelay  time.Duration

	// BudgetRetries is how many retries the wrapper may issue in
	// BudgetWindow, in aggregate rather than per call. Zero means the
	// defaults; a negative count means no budget at all, which is a choice a
	// caller has to make deliberately.
	BudgetRetries int
	BudgetWindow  time.Duration
}

// Option configures the wrapper.
type Option func(*Options)

// MaxAttempts sets the total number of attempts, the first included.
func MaxAttempts(n int) Option { return func(o *Options) { o.MaxAttempts = n } }

// Backoff sets the first interval and the longest one the doubling reaches.
func Backoff(base, max time.Duration) Option {
	return func(o *Options) { o.BaseDelay, o.MaxDelay = base, max }
}

// Budget bounds the retries this wrapper issues in aggregate.
//
// It is the difference between one caller retrying and a fleet of them doing
// it at once. A backend that has just become unwell receives, from a fleet with
// no budget, every caller's whole retry schedule on top of the load that was
// already too much for it; the budget is what makes the aggregate bounded
// rather than only each call.
//
// A negative count turns the budget off, which is worth writing out rather than
// reaching by passing zero.
func Budget(retries int, per time.Duration) Option {
	return func(o *Options) { o.BudgetRetries, o.BudgetWindow = retries, per }
}

// Store retries failures that are safe to retry.
type Store struct {
	inner iqkvs.Store
	desc  iqkvs.Descriptor

	attempts int
	base     time.Duration
	steps    int
	budget   *budget
	driver   string

	// again is the operation gate, settled once as an array so that the
	// decision is an index rather than a map lookup.
	again [operationCount]bool

	features      iqkvs.FeatureSet
	innerFeatures iqkvs.FeatureSet

	// retries counts the attempts made beyond the first, for whatever is
	// instrumenting the stack. An atomic rather than a field under the budget's
	// mutex, because a retry that had to take a lock to be counted would be one
	// the counting had made slower.
	retries atomic.Uint64
}

// Wrap returns a store that retries what it is safe to retry.
//
// It panics on a configuration it could not honour, which is the same moment
// [validate.Wrap] panics for the same reason: a bound the wrapper silently
// ignored would be worse than one nobody asked for.
func Wrap(inner iqkvs.Store, opts ...Option) *Store {
	if inner == nil {
		panic("iqkvs/retry: Wrap requires a store")
	}

	o := Options{
		MaxAttempts:   DefaultMaxAttempts,
		BaseDelay:     DefaultBaseDelay,
		MaxDelay:      DefaultMaxDelay,
		BudgetRetries: DefaultBudgetRetries,
		BudgetWindow:  DefaultBudgetWindow,
	}
	for _, fn := range opts {
		fn(&o)
	}
	settle(&o)

	s := &Store{
		inner:    inner,
		attempts: o.MaxAttempts,
		base:     o.BaseDelay,
		steps:    doublings(o.BaseDelay, o.MaxDelay),
		driver:   iqkvs.Inspect(inner).Driver,
	}
	if o.BudgetRetries >= 0 {
		s.budget = newBudget(o.BudgetRetries, o.BudgetWindow)
	}
	for op, r := range rules() {
		s.again[op] = r.again
	}

	s.desc = iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
		Wrapper: "retry",
		// Nothing is dropped, downgraded or added. Attempting an operation
		// again neither gives the store an operation it did not have nor takes
		// one away, and a wrapper that adjusted a capability here would be
		// describing a store that does not exist.
		Mutate: func(d *iqkvs.Descriptor) {
			d.Notes = append(d.Notes, s.note(o))
		},
	})
	s.innerFeatures = iqkvs.FeaturesOf(inner)
	// Within as well, because one capability covers several interfaces and
	// this wrapper forwards each one to one: over a store that has only part
	// of a group, the set would otherwise offer a method whose every call
	// refuses.
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities).Within(s.innerFeatures, 0)
	return s
}

// settle applies the defaults a zero leaves and refuses what cannot be honoured.
func settle(o *Options) {
	switch {
	case o.MaxAttempts == 0:
		o.MaxAttempts = DefaultMaxAttempts
	case o.MaxAttempts < 1:
		panic(fmt.Sprintf("iqkvs/retry: MaxAttempts is %d; one means never retry and fewer means nothing",
			o.MaxAttempts))
	}
	if o.BaseDelay == 0 {
		o.BaseDelay = DefaultBaseDelay
	}
	if o.MaxDelay == 0 {
		o.MaxDelay = max(DefaultMaxDelay, o.BaseDelay)
	}
	switch {
	case o.BaseDelay < 0:
		panic(fmt.Sprintf("iqkvs/retry: BaseDelay is %s", o.BaseDelay))
	case o.MaxDelay < o.BaseDelay:
		panic(fmt.Sprintf("iqkvs/retry: MaxDelay is %s and BaseDelay is %s, so the interval would shrink",
			o.MaxDelay, o.BaseDelay))
	}
	if o.BudgetRetries == 0 {
		o.BudgetRetries = DefaultBudgetRetries
	}
	if o.BudgetWindow <= 0 {
		o.BudgetWindow = DefaultBudgetWindow
	}
}

// doublings returns how many times base doubles before it reaches max.
func doublings(base, max time.Duration) int {
	n := 0
	for d := base; d < max && n < 62; d *= 2 {
		n++
	}
	return n
}

// note is the sentence the descriptor carries, which names what is retried and
// what bounds it.
func (s *Store) note(o Options) string {
	var b strings.Builder
	b.WriteString("retryable, unambiguous failures are attempted up to ")
	b.WriteString(strconv.Itoa(s.attempts))
	b.WriteString(" times for ")
	first := true
	for op, r := range rules() {
		if !r.again {
			continue
		}
		if !first {
			b.WriteString(", ")
		}
		first = false
		b.WriteString(iqkvs.Operation(op).String())
	}
	b.WriteString("; every other operation is returned as it failed")
	if s.budget == nil {
		b.WriteString("; no aggregate budget")
		return b.String()
	}
	b.WriteString("; the budget is ")
	b.WriteString(strconv.Itoa(o.BudgetRetries))
	b.WriteString(" retries per ")
	b.WriteString(o.BudgetWindow.String())
	return b.String()
}

// Descriptor describes the store.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Features returns the optional interfaces this store offers.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Unwrap returns the store underneath, whose failures are not retried.
func (s *Store) Unwrap() iqkvs.Store { return s.inner }

// Retries is how many attempts beyond the first this wrapper has made.
//
// the telemetry contract asks for a retry count among the metrics a program publishes, and
// nothing outside this wrapper can see one: a retry is invisible to the caller
// by design and invisible to the store, which sees two ordinary calls. So the
// number is kept here and read by whatever is instrumenting the stack, which
// finds it by unwrapping rather than by being told where in the stack it is.
func (s *Store) Retries() uint64 { return s.retries.Load() }

// Close closes the store underneath.
//
// It is not retried. A close that failed may have released the resources
// anyway, and calling it again is the caller's decision to make.
func (s *Store) Close() error { return iqkvs.Close(s.inner) }

// run calls the operation, and calls it again while that is safe.
//
// The first call is made before anything else is consulted, so an operation
// that succeeds pays for nothing this package does: no lock, no clock, no
// allocation.
//
// A call made with a nil context is made once, and what the store answered is
// the answer. The wait between attempts is made under the caller's context,
// and waiting under a nil one panicked, which a store that answers a nil
// context with a failure it calls retryable reached: kvtest.Faulty injecting
// failures does, because it decides to fail before it looks at the context.
func (s *Store) run(ctx context.Context, op iqkvs.Operation, call func() error) error {
	err := call()
	if err == nil || !s.again[op] || ctx == nil {
		return err
	}

	for attempt := 1; attempt < s.attempts; attempt++ {
		if !retryableNow(err) {
			return err
		}
		if !s.budget.take() {
			return s.spent(op, err)
		}
		if werr := backoff.Sleep(ctx, attempt-1, s.base, s.steps); werr != nil {
			// The caller has stopped waiting, so what they are owed is the
			// reason they stopped rather than the backend's last word.
			return werr
		}
		s.retries.Add(1)
		if err = call(); err == nil {
			return nil
		}
	}
	return err
}

// retryableNow reports whether this failure may be attempted again.
//
// It is [iqkvs.IsRetryable] plus the one thing that function cannot see: a
// batch that was partly applied. Retrying the whole of one repeats the items
// that succeeded, and retrying part of one needs a call this interface does not
// have, so it is handed back with its indexes intact for the caller to decide.
func retryableNow(err error) bool {
	if !iqkvs.IsRetryable(err) {
		return false
	}
	var batch *iqkvs.BatchError
	if errors.As(err, &batch) && batch.Partial {
		return false
	}
	return true
}

// spent reports a failure this wrapper stopped retrying because the budget was
// exhausted, rather than because the failure said to stop.
//
// It is an [iqkvs.OpError] so that the caller can classify it: what happened is
// a capacity condition of this wrapper, it is worth trying again later, and it
// is not ambiguous, because the budget is consulted only for failures that
// already said they were not.
func (s *Store) spent(op iqkvs.Operation, last error) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.driver,
		Kind:      iqkvs.KindCapacity,
		Retry:     iqkvs.RetryBackoff,
		Err:       fmt.Errorf("iqkvs/retry: the retry budget is spent: %w", last),
	}
}

// unsupported reports an operation the store underneath does not have.
func (s *Store) unsupported(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.driver,
		Kind:      iqkvs.KindUnsupported,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrUnsupported,
	}
}

// budget is a token bucket shared by every caller of one wrapper.
type budget struct {
	mu     sync.Mutex
	tokens float64
	last   time.Time

	size float64       // tokens when full
	per  time.Duration // how long a full refill takes
}

func newBudget(retries int, per time.Duration) *budget {
	return &budget{tokens: float64(retries), last: time.Now(), size: float64(retries), per: per}
}

// take spends one retry, or reports that there are none left.
//
// A nil budget is no budget, which is what a caller who passed a negative count
// asked for, and it takes no lock to say so.
func (b *budget) take() bool {
	if b == nil {
		return true
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens = min(b.size, b.tokens+b.size*float64(elapsed)/float64(b.per))
		b.last = now
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
