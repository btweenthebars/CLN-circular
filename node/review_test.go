package node

import (
	"github.com/stretchr/testify/assert"
	"testing"
	"time"
)

// Kept past what a stuck HTLC can be held (2000 blocks, ~14 days), then
// forgotten (a failure that never came).
func TestTimedOutProbesAreForgottenAfterTwoWeeks(t *testing.T) {
	now := time.Now()
	timedOutProbes.Store("old", now.Add(-16*24*time.Hour))
	timedOutProbes.Store("new", now.Add(-13*24*time.Hour))
	timedOutProbes.Store("legacy", true)
	forgetOldTimedOut(now)
	_, old := timedOutProbes.Load("old")
	_, fresh := timedOutProbes.Load("new")
	_, legacy := timedOutProbes.Load("legacy")
	assert.Equal(t, []bool{false, true, false}, []bool{old, fresh, legacy})
	timedOutProbes.Delete("new")
}
