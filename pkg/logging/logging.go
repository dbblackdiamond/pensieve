// Package logging provides a process-wide structured logger built on log/slog.
//
// The default logger writes JSON to stdout at info level. Configure replaces it
// (typically once, at startup, from PENSIEVE_LOG_LEVEL). Logger is safe for
// concurrent use.
package logging

import (
	"log/slog"
	"os"
	"strings"
	"sync"
)

var (
	mu     sync.RWMutex
	logger = newLogger(slog.LevelInfo)
)

func newLogger(level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
}

// Logger returns the current process-wide logger.
func Logger() *slog.Logger {
	mu.RLock()
	defer mu.RUnlock()
	return logger
}

// Configure replaces the process-wide logger with one at the given level.
func Configure(level slog.Level) {
	mu.Lock()
	defer mu.Unlock()
	logger = newLogger(level)
}

// ParseLevel maps a case-insensitive level name to a slog.Level, defaulting to
// info for unrecognized input.
func ParseLevel(s string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
