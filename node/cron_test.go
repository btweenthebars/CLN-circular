package node

import (
	"sync/atomic"
	"testing"
)

// A cron job that panics is recovered (the plugin goes on), and runs again
// when due.
func TestACronJobThatPanicsIsRecovered(t *testing.T) {
	c := newCron()
	var runs atomic.Int32
	addCronJob(c, "1m", func() {
		runs.Add(1)
		var m map[string]int
		m["x"] = 1 // a nil map: panics
	})
	job := c.Entries()[0].WrappedJob
	job.Run()
	job.Run()
	if runs.Load() != 2 {
		t.Fatalf("ran %d times, want 2", runs.Load())
	}
}
