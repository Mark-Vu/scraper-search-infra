package observability

import (
	"log/slog"
	"os"
)

// NewLogger returns a JSON structured logger so logs are easy to ship to
// CloudWatch / Loki / Datadog without re-parsing.
func NewLogger(component string) *slog.Logger {
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})
	return slog.New(h).With("component", component)
}
