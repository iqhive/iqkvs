package prometheus

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/observe"
)

// Namespace is the prefix every metric this package publishes carries.
const Namespace = "iqkvs"

// DefaultBacklogTimeout bounds the count an expiration-backlog scrape makes.
const DefaultBacklogTimeout = 2 * time.Second

// Options configure the metrics.
type Options struct {
	// SanitizeKey turns a key into a bounded label. Nil records no key, which
	// is the default and what the telemetry contract requires of anything else.
	SanitizeKey func(string) string

	// Buckets are the duration histogram's buckets in seconds. Nil means a set
	// spanning a microsecond to a second, which is the range a key-value
	// operation falls in whether it is an in-process map or a remote backend.
	Buckets []float64

	// BatchBuckets are the batch-size histogram's buckets. Nil means powers of
	// four from one to four thousand and ninety-six.
	BatchBuckets []float64

	// ExpirationBacklog publishes the backlog gauge, which costs a count per
	// scrape. Off by default.
	ExpirationBacklog bool

	// BacklogTimeout bounds that count. Zero means [DefaultBacklogTimeout].
	BacklogTimeout time.Duration

	// Spans is accepted and ignored: a metrics recorder starts no spans. It is
	// here so that the three instrumentation packages have the same shape.
	Spans observe.SpanMode
}

// Option configures the metrics.
type Option func(*Options)

// WithKeySanitizer records a key as a label, put through fn first.
//
// the telemetry contract requires key recording to be explicit, and this is that
// explicitness. The result is a label value, so a sanitizer that returns the
// key unchanged makes one time series per key, which is how a metrics backend
// is brought down. A sanitizer returning the empty string records no key.
func WithKeySanitizer(fn func(string) string) Option {
	return func(o *Options) { o.SanitizeKey = fn }
}

// WithBuckets sets the duration histogram's buckets, in seconds.
func WithBuckets(b []float64) Option { return func(o *Options) { o.Buckets = b } }

// WithBatchBuckets sets the batch-size histogram's buckets.
func WithBatchBuckets(b []float64) Option { return func(o *Options) { o.BatchBuckets = b } }

// WithExpirationBacklog publishes the backlog gauge the telemetry contract names.
//
// It costs a call to [iqkvs.Sizer.Len] per scrape, which on a remote backend is
// a round trip, so it is off by default. A scrape that makes a round trip per
// store is a scrape that fails when the backend is slow, and a metrics endpoint
// that fails when the backend is slow is one nobody can use to find out that
// the backend is slow.
func WithExpirationBacklog() Option { return func(o *Options) { o.ExpirationBacklog = true } }

// WithBacklogTimeout bounds the count the backlog gauge makes.
func WithBacklogTimeout(d time.Duration) Option {
	return func(o *Options) { o.BacklogTimeout = d }
}

// Metrics is the set of collectors a program publishes.
//
// One Metrics may instrument several stores: the driver label tells them apart,
// and registering one set of collectors per store would make a program's
// metrics depend on how many stores it happened to open.
type Metrics struct {
	opts Options

	operations *prometheus.CounterVec
	duration   *prometheus.HistogramVec
	bytesIn    *prometheus.CounterVec
	bytesOut   *prometheus.CounterVec
	batchSize  *prometheus.HistogramVec
	partial    *prometheus.CounterVec

	// mu guards the gathered sources, which a Wrap adds to and a scrape reads.
	mu      sync.RWMutex
	sources []gathered

	entries    *prometheus.Desc
	keyBytes   *prometheus.Desc
	valueBytes *prometheus.Desc
	evicted    *prometheus.Desc
	expired    *prometheus.Desc
	rejected   *prometheus.Desc
	retries    *prometheus.Desc
	backlog    *prometheus.Desc
}

// New builds the collectors and registers them, where a registry is given.
//
// A nil registry registers nothing and is not an error: the caller gets a
// [Metrics] they can register themselves, which is what a program with its own
// registry wiring wants and what a test wants.
func New(reg prometheus.Registerer, opts ...Option) (*Metrics, error) {
	var o Options
	for _, fn := range opts {
		fn(&o)
	}
	if o.Buckets == nil {
		o.Buckets = prometheus.ExponentialBuckets(0.000001, 4, 11)
	}
	if o.BatchBuckets == nil {
		o.BatchBuckets = prometheus.ExponentialBuckets(1, 4, 7)
	}
	if o.BacklogTimeout <= 0 {
		o.BacklogTimeout = DefaultBacklogTimeout
	}

	// instance is on every metric and is empty by default. Two stores of the
	// same driver are otherwise one label set, which Prometheus refuses to
	// collect twice and which is right to refuse: a label set is the grouping
	// key, and two things published under one key are one thing. A program with
	// two Redis stores names them with [Metrics.WrapInstance] and gets two
	// series; a program that does not gets one, summed, which is what a label
	// set means everywhere else too.
	labels := []string{"driver", "instance", "operation"}
	m := &Metrics{
		opts: o,
		operations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "operations_total",
			Help: "Operations completed, by driver, operation and result class.",
		}, append(append([]string{}, labels...), "result")),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace, Name: "operation_duration_seconds",
			Help: "How long an operation took, by driver and operation.", Buckets: o.Buckets,
		}, labels),
		bytesIn: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "request_bytes_total",
			Help: "Value bytes written, by driver and operation. Keys and protocol framing are not counted.",
		}, labels),
		bytesOut: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "response_bytes_total",
			Help: "Value bytes read, by driver and operation. Keys and protocol framing are not counted.",
		}, labels),
		batchSize: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace, Name: "batch_size",
			Help: "Keys per batch, by driver and operation.", Buckets: o.BatchBuckets,
		}, labels),
		partial: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "partial_failures_total",
			Help: "Keys of a batch that failed while others succeeded, by driver and operation.",
		}, labels),
	}
	if o.SanitizeKey != nil {
		// The key joins every label set at once rather than on some metrics,
		// because a caller filtering by key wants the same filter to work on
		// the counter and on the histogram.
		m.operations = prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "operations_total",
			Help: "Operations completed, by driver, operation, result class and sanitized key.",
		}, []string{"driver", "instance", "operation", "result", "key"})
	}

	one := []string{"driver", "instance"}
	m.entries = prometheus.NewDesc(Namespace+"_entries", "Entries the store is holding, including any awaiting reclamation.", one, nil)
	m.keyBytes = prometheus.NewDesc(Namespace+"_key_bytes", "Bytes of keys the store is holding.", one, nil)
	m.valueBytes = prometheus.NewDesc(Namespace+"_value_bytes", "Bytes of values the store is holding.", one, nil)
	m.evicted = prometheus.NewDesc(Namespace+"_evicted_total", "Entries removed to stay within a limit.", one, nil)
	m.expired = prometheus.NewDesc(Namespace+"_expired_total", "Entries removed because they expired.", one, nil)
	m.rejected = prometheus.NewDesc(Namespace+"_rejected_total", "Writes turned away for want of room.", one, nil)
	m.retries = prometheus.NewDesc(Namespace+"_retries_total", "Attempts beyond the first made by a retrying wrapper below.", one, nil)
	m.backlog = prometheus.NewDesc(Namespace+"_expiration_backlog",
		"Entries whose deadline has passed and which nothing has reclaimed.", one, nil)

	if reg == nil {
		return m, nil
	}
	for _, c := range m.collectors() {
		if err := reg.Register(c); err != nil {
			return nil, err
		}
	}
	return m, nil
}

// collectors is everything this Metrics publishes.
func (m *Metrics) collectors() []prometheus.Collector {
	return []prometheus.Collector{
		m.operations, m.duration, m.bytesIn, m.bytesOut, m.batchSize, m.partial, m,
	}
}

// Describe implements [prometheus.Collector] for the gathered metrics.
func (m *Metrics) Describe(ch chan<- *prometheus.Desc) {
	ch <- m.entries
	ch <- m.keyBytes
	ch <- m.valueBytes
	ch <- m.evicted
	ch <- m.expired
	ch <- m.rejected
	ch <- m.retries
	if m.opts.ExpirationBacklog {
		ch <- m.backlog
	}
}

// series is one label set's worth of gathered numbers.
type series struct {
	entries, keyBytes, valueBytes int64
	evicted, expired, rejected    uint64
	retries                       uint64
	haveRetries, haveStats        bool
	backlog                       int64
	haveBacklog                   bool
}

// Collect reads each wrapped store's own counters at scrape time.
//
// Sources sharing a label set are summed. Prometheus refuses to collect one
// label set twice and is right to: a label set is the grouping key, and two
// stores published under one key are one store as far as anything downstream
// can tell. Naming them with [Metrics.WrapInstance] is how they are told apart.
func (m *Metrics) Collect(ch chan<- prometheus.Metric) {
	m.mu.RLock()
	sources := m.sources
	m.mu.RUnlock()

	type key struct{ driver, instance string }
	totals := map[key]*series{}
	order := make([]key, 0, len(sources))

	for _, g := range sources {
		k := key{g.src.Driver, g.instance}
		total, seen := totals[k]
		if !seen {
			total = &series{}
			totals[k] = total
			order = append(order, k)
		}
		if g.src.Retries != nil {
			total.retries += g.src.Retries()
			total.haveRetries = true
		}
		if g.src.Stats == nil {
			continue
		}
		st := g.src.Stats()
		total.haveStats = true
		total.entries += st.Entries
		total.keyBytes += st.KeyBytes
		total.valueBytes += st.ValueBytes
		total.evicted += st.Evicted
		total.expired += st.Expired
		total.rejected += st.Rejected

		if !m.opts.ExpirationBacklog || g.src.Len == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), m.opts.BacklogTimeout)
		visible, err := g.src.Len(ctx)
		cancel()
		if err != nil || visible < 0 {
			// A scrape that could not count publishes no backlog rather than a
			// number derived from a failure. The absence is the signal.
			continue
		}
		if backlog := st.Entries - visible; backlog >= 0 {
			total.backlog += backlog
			total.haveBacklog = true
		}
	}

	for _, k := range order {
		total := totals[k]
		if total.haveRetries {
			ch <- prometheus.MustNewConstMetric(m.retries, prometheus.CounterValue,
				float64(total.retries), k.driver, k.instance)
		}
		if !total.haveStats {
			continue
		}
		ch <- prometheus.MustNewConstMetric(m.entries, prometheus.GaugeValue, float64(total.entries), k.driver, k.instance)
		ch <- prometheus.MustNewConstMetric(m.keyBytes, prometheus.GaugeValue, float64(total.keyBytes), k.driver, k.instance)
		ch <- prometheus.MustNewConstMetric(m.valueBytes, prometheus.GaugeValue, float64(total.valueBytes), k.driver, k.instance)
		ch <- prometheus.MustNewConstMetric(m.evicted, prometheus.CounterValue, float64(total.evicted), k.driver, k.instance)
		ch <- prometheus.MustNewConstMetric(m.expired, prometheus.CounterValue, float64(total.expired), k.driver, k.instance)
		ch <- prometheus.MustNewConstMetric(m.rejected, prometheus.CounterValue, float64(total.rejected), k.driver, k.instance)
		if total.haveBacklog {
			ch <- prometheus.MustNewConstMetric(m.backlog, prometheus.GaugeValue, float64(total.backlog), k.driver, k.instance)
		}
	}
}

// gathered is one store's counters and the instance name it publishes under.
type gathered struct {
	src      observe.Source
	instance string
}

// bound is the recorder for one store, carrying the instance label that store
// publishes under.
//
// One recorder per store rather than one per Metrics, because the instance name
// belongs to the store and a field on Metrics set around each Wrap would be a
// race with every other Wrap.
type bound struct {
	m        *Metrics
	instance string
}

// Observed records one completed operation.
func (b *bound) Observed(_ context.Context, ev observe.Event) {
	m := b.m
	driver := ev.Driver
	op := observe.OperationName(ev.Operation)

	switch {
	case m.opts.SanitizeKey != nil:
		m.operations.WithLabelValues(driver, b.instance, op, observe.ResultClass(ev), ev.Key).Inc()
	default:
		m.operations.WithLabelValues(driver, b.instance, op, observe.ResultClass(ev)).Inc()
	}
	m.duration.WithLabelValues(driver, b.instance, op).Observe(ev.Elapsed.Seconds())
	if ev.BytesIn > 0 {
		m.bytesIn.WithLabelValues(driver, b.instance, op).Add(float64(ev.BytesIn))
	}
	if ev.BytesOut > 0 {
		m.bytesOut.WithLabelValues(driver, b.instance, op).Add(float64(ev.BytesOut))
	}
	if ev.Keys > 1 {
		m.batchSize.WithLabelValues(driver, b.instance, op).Observe(float64(ev.Keys))
	}
	if ev.PartialFailures > 0 {
		m.partial.WithLabelValues(driver, b.instance, op).Add(float64(ev.PartialFailures))
	}
}

// Gather records where a wrapped store's own counters are read from.
func (b *bound) Gather(src observe.Source) {
	b.m.mu.Lock()
	defer b.m.mu.Unlock()
	b.m.sources = append(b.m.sources, gathered{src: src, instance: b.instance})
}

// Wrap returns a store whose operations are counted by these metrics.
func (m *Metrics) Wrap(store iqkvs.Store) iqkvs.Store { return m.WrapInstance(store, "") }

// WrapInstance is [Metrics.Wrap] with a name for this particular store.
//
// The name is a label. Two stores of one driver wrapped without names are one
// label set and are summed, which is what a label set means; naming them is how
// a program with a session cache and a rate-limit counter on two Redis
// instances gets two series rather than one.
func (m *Metrics) WrapInstance(store iqkvs.Store, instance string) iqkvs.Store {
	return observe.Wrap(store, &bound{m: m, instance: instance}, "prometheus", observe.Options{
		SanitizeKey: m.opts.SanitizeKey,
	})
}

// Wrap builds the metrics, registers them and returns an instrumented store.
//
// It is the one-line form for a program with one store. A program with several
// builds one [Metrics] with [New] and calls [Metrics.Wrap] for each of them,
// because registering one set of collectors per store would make its metrics
// depend on how many stores it happened to open.
func Wrap(store iqkvs.Store, reg prometheus.Registerer, opts ...Option) (iqkvs.Store, error) {
	m, err := New(reg, opts...)
	if err != nil {
		return nil, err
	}
	return m.Wrap(store), nil
}
