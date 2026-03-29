package log

import (
	"context"
	"io"
	"log/slog"
)

const (
	KeyRunID      = "run_id"
	KeyTicketID   = "ticket_id"
	KeyStage      = "stage"
	KeyState      = "state"
	KeyFromState  = "from_state"
	KeyExitCode   = "exit_code"
	KeyService    = "service"
	KeyRetryCount = "retry_count"
	KeyCommand    = "command"
	KeyError      = "error"
)

// Options configures the logger created by New.
type Options struct {
	JSON  bool
	Level slog.Level
}

// New creates a new slog.Logger writing to w with the given options.
// By default it uses a text (logfmt) handler; set JSON: true for JSON output.
func New(w io.Writer, opts Options) *slog.Logger {
	handlerOpts := &slog.HandlerOptions{Level: opts.Level}

	var handler slog.Handler
	if opts.JSON {
		handler = slog.NewJSONHandler(w, handlerOpts)
	} else {
		handler = slog.NewTextHandler(w, handlerOpts)
	}

	return slog.New(handler)
}

type contextKey struct{}

// NewContext returns a derived context with logger stored as a value.
func NewContext(ctx context.Context, logger *slog.Logger) context.Context {
	return context.WithValue(ctx, contextKey{}, logger)
}

// FromContext retrieves the logger from ctx. If none is stored, it returns
// slog.Default() so callers always receive a usable logger.
func FromContext(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(contextKey{}).(*slog.Logger); ok {
		return l
	}
	return slog.Default()
}
