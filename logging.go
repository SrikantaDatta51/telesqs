package main

import (
	"fmt"
	"os"
	"time"
)

// logLevel gates logf output. "debug" logs everything; "info" (default)
// suppresses debug-tagged lines; "error" suppresses everything but errors.
var logLevel = "info"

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
	ts := time.Now().UTC().Format(time.RFC3339)
	fmt.Fprintf(os.Stderr, "%s "+format+"\n", append([]interface{}{ts}, args...)...)
}

func strHasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}
