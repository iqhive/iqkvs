package file_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
)

// newCapturingLogger returns a logger that writes every attribute it is given
// to w, so that a test can assert what a driver logs and, more importantly,
// what it does not.
func newCapturingLogger(w io.Writer) *slog.Logger {
	return slog.New(&capturingHandler{w: w})
}

type capturingHandler struct {
	w     io.Writer
	attrs []slog.Attr
}

func (h *capturingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *capturingHandler) Handle(_ context.Context, r slog.Record) error {
	fmt.Fprintf(h.w, "%s %s", r.Level, r.Message)
	for _, a := range h.attrs {
		fmt.Fprintf(h.w, " %s=%v", a.Key, a.Value)
	}
	r.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(h.w, " %s=%v", a.Key, a.Value)
		return true
	})
	fmt.Fprintln(h.w)
	return nil
}

func (h *capturingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &capturingHandler{w: h.w, attrs: append(append([]slog.Attr{}, h.attrs...), attrs...)}
}

func (h *capturingHandler) WithGroup(string) slog.Handler { return h }
