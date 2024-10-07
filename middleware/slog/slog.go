package slog

import (
	"context"
	stdslog "log/slog"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/observe"
)

// The attribute keys, which are this package's whole vocabulary.
//
// Named constants rather than literals at each call site, because an attribute
// key is the thing a query is written against and a typo in one of them is a
// field that silently never appears.
const (
	AttrDriver    = "driver"
	AttrOperation = "operation"
	AttrResult    = "result"
	AttrKind      = "kind"
	AttrDuration  = "duration"
	AttrKeys      = "keys"
	AttrBytesIn   = "bytes_in"
	AttrBytesOut  = "bytes_out"
	AttrPartial   = "partial_failures"
	AttrKey       = "key"
	AttrError     = "error"
)

// Options configure the logging wrapper.
type Options struct {
	// Success is the level a completed operation is logged at. The zero value
	// is [stdslog.LevelDebug].
	Success stdslog.Level
	// Failure is the level a failed operation is logged at. The zero value is
	// [stdslog.LevelWarn].
	Failure stdslog.Level

	// Message is the record's message. Empty means "iqkvs operation".
	Message string

	// SanitizeKey turns a key into something safe to log. Nil logs no key.
	SanitizeKey func(string) string

	// ErrorText logs the failure's own text as well as its classification.
	ErrorText bool

	// Spans says whether to start spans, which this recorder does not do: it
	// is here so that the field exists in one place and a caller reading two
	// of these packages side by side sees the same shape.
	Spans observe.SpanMode
}

// Option configures the logging wrapper.
type Option func(*Options)

// WithLevels sets the levels a success and a failure are logged at.
func WithLevels(success, failure stdslog.Level) Option {
	return func(o *Options) { o.Success, o.Failure = success, failure }
}

// WithMessage sets the record's message.
func WithMessage(m string) Option { return func(o *Options) { o.Message = m } }

// WithKeySanitizer logs a key, put through fn first.
//
// the telemetry contract requires key recording to be explicit, and this is that
// explicitness. A sanitizer that returns the empty string for a key logs no key
// for it, which is how a caller logs the keys of one namespace and not another.
func WithKeySanitizer(fn func(string) string) Option {
	return func(o *Options) { o.SanitizeKey = fn }
}

// WithErrorText logs the failure's own text as well as its classification.
//
// Off by default. A driver's error text is the driver's, and one that renders a
// configuration into it puts an address and possibly a credential into every
// record this wrapper writes. Every driver in this repository redacts; a store
// this wrapper is put in front of is not necessarily one of them.
func WithErrorText() Option { return func(o *Options) { o.ErrorText = true } }

// recorder writes one record per operation.
type recorder struct {
	log     *stdslog.Logger
	success stdslog.Level
	failure stdslog.Level
	message string
	text    bool
}

// Observed writes the record.
//
// The level check happens before anything is built, which is what makes a
// program with debug logging off pay one comparison per operation rather than
// the cost of an attribute list it will throw away.
func (r *recorder) Observed(ctx context.Context, ev observe.Event) {
	level := r.success
	if ev.Failed {
		level = r.failure
	}
	if !r.log.Enabled(ctx, level) {
		return
	}

	attrs := make([]stdslog.Attr, 0, 10)
	attrs = append(attrs,
		stdslog.String(AttrDriver, ev.Driver),
		stdslog.String(AttrOperation, observe.OperationName(ev.Operation)),
		stdslog.String(AttrResult, observe.ResultClass(ev)),
		stdslog.Duration(AttrDuration, ev.Elapsed),
	)
	if ev.Keys > 1 {
		attrs = append(attrs, stdslog.Int(AttrKeys, ev.Keys))
	}
	if ev.BytesIn > 0 {
		attrs = append(attrs, stdslog.Int(AttrBytesIn, ev.BytesIn))
	}
	if ev.BytesOut > 0 {
		attrs = append(attrs, stdslog.Int(AttrBytesOut, ev.BytesOut))
	}
	if ev.PartialFailures > 0 {
		attrs = append(attrs, stdslog.Int(AttrPartial, ev.PartialFailures))
	}
	// Empty unless a sanitizer produced it, which is the only way a key
	// reaches this package at all.
	if ev.Key != "" {
		attrs = append(attrs, stdslog.String(AttrKey, ev.Key))
	}
	if ev.Failed {
		attrs = append(attrs, stdslog.String(AttrKind, ev.Kind.String()))
		if r.text && ev.Err != nil {
			attrs = append(attrs, stdslog.String(AttrError, ev.Err.Error()))
		}
	}
	r.log.LogAttrs(ctx, level, r.message, attrs...)
}

// Wrap returns a store that logs every operation to log.
//
// The result is an [iqkvs.Store] rather than a type of this package's own,
// because there is nothing about a logging wrapper a caller reaches past the
// interface for. [iqkvs.Close] releases it, and [iqkvs.Inspect] and
// [iqkvs.FeaturesOf] see through it the way they see through every wrapper.
func Wrap(store iqkvs.Store, log *stdslog.Logger, opts ...Option) iqkvs.Store {
	if log == nil {
		panic("iqkvs/slog: Wrap requires a logger")
	}
	o := Options{Success: stdslog.LevelDebug, Failure: stdslog.LevelWarn, Message: "iqkvs operation"}
	for _, fn := range opts {
		fn(&o)
	}
	if o.Message == "" {
		o.Message = "iqkvs operation"
	}
	r := &recorder{
		log:     log,
		success: o.Success,
		failure: o.Failure,
		message: o.Message,
		text:    o.ErrorText,
	}
	return observe.Wrap(store, r, "slog", observe.Options{
		Spans:       o.Spans,
		SanitizeKey: o.SanitizeKey,
	})
}
