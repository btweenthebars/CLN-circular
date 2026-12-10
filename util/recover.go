package util

import (
	"fmt"
	"os"
	"runtime/debug"
)

// Recover turns a panic in an RPC method into the method's error: glightning
// has no recover of its own, and a panic would end the plugin (and every run,
// soft avoid list and learned belief with it). Deferred directly by each
// method's Call (recover only works in the deferred function itself); its
// stack goes to stderr (lightningd's log), never stdout, which is the plugin's
// JSON-RPC channel.
func Recover(method string, err *error) {
	if p := recover(); p != nil {
		fmt.Fprintf(os.Stderr, "%s panicked: %v\n%s", method, p, debug.Stack())
		*err = fmt.Errorf("%s: internal error (%v): the call stopped there (what it had paid stands) - see the log", method, p)
	}
}
