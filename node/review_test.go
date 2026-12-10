package node

import (
	"github.com/stretchr/testify/assert"
	"testing"
	"time"
)

func TestTimedOutProbesAreForgottenAfterADay(t *testing.T) {
	now := time.Now()
	timedOutProbes.Store("old", now.Add(-25*time.Hour))
	timedOutProbes.Store("new", now.Add(-time.Hour))
	timedOutProbes.Store("legacy", true)
	forgetOldTimedOut(now)
	_, old := timedOutProbes.Load("old")
	_, fresh := timedOutProbes.Load("new")
	_, legacy := timedOutProbes.Load("legacy")
	assert.Equal(t, []bool{false, true, false}, []bool{old, fresh, legacy})
	timedOutProbes.Delete("new")
}
