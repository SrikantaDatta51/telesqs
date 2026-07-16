package telesqs

import (
	"fmt"
	"os"
	"time"
)

// logLevel gates logf output. "debug" logs everything; "info" (default)
// suppresses debug-tagged lines; "error" suppresses everything but errors.
var logLevel = "info"

// SetLogLevel sets the package-wide log level ("debug", "info", or
// "error"). Call once at startup from cfg.LogLevel.
func SetLogLevel(level string) {
	logLevel = level
}

// maxLogLineBytes bounds a single formatted log line. A metric's tags/fields
// map can be arbitrarily large (a misbehaving exec script, a bad payload);
// without a cap, one bad line can flood stderr and any log-tailing tooling
// piped from it (docker compose logs, journalctl, etc.) with megabytes of a
// single message. Long lines are snipped with a visible marker instead.
const maxLogLineBytes = 2000

// logf writes a timestamped line to stderr, gated by logLevel. Callers pass
// a level prefix in the format string convention "[level] message" so this
// stays a single simple function rather than four near-identical ones.
func logf(format string, args ...interface{}) {
	if logLevel == "error" && !strHasPrefix(format, "[error]") {
		return
	}
	if logLevel == "info" && strHasPrefix(format, "[debug]") {
		return
	}
	msg := fmt.Sprintf(format, args...)
	if len(msg) > maxLogLineBytes {
		msg = msg[:maxLogLineBytes] + fmt.Sprintf("...[snipped %d bytes]", len(msg)-maxLogLineBytes)
	}
	ts := time.Now().UTC().Format(time.RFC3339)
	fmt.Fprintf(os.Stderr, "%s %s\n", ts, msg)
}

func strHasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}
