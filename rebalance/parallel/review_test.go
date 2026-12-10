package parallel

import (
	"circular/util"
	"github.com/stretchr/testify/assert"
	"testing"
)

// review 12-06 M9: splits=-1 made make(chan, -1) panic, and the plugin exited.
func TestParamsOutOfRange(t *testing.T) {
	for _, tc := range []struct {
		splits, maxhops int
		amount          uint64
		want            string
	}{
		{-1, 0, 400000000, "splits -1: 1 to 100"},
		{101, 0, 400000000, "splits 101: 1 to 100"},
		{4, 21, 400000000, "maxhops 21: at most 20"},
		{4, 0, (MAX_AMOUNT_SAT + 1) * 1000, "over 2100000000000000 sat"},
	} {
		a := &AbstractRebalance{}
		a.splits, a.maxHops, a.amount, a.splitAmount = tc.splits, tc.maxhops, tc.amount, 100000000
		err := a.validateGenericParameters()
		if assert.Error(t, err, "%+v", tc) {
			assert.Contains(t, err.Error(), tc.want)
		}
	}
	a := &AbstractRebalance{}
	a.splits, a.amount, a.splitAmount = 100, 400000000, 100000000
	assert.NoError(t, a.validateGenericParameters())

	assert.NoError(t, checkTimes(MAX_MAXTIME_S, MAX_RETRYEVERY_S))
	assert.NoError(t, checkTimes(-1, 0))
	assert.ErrorContains(t, checkTimes(MAX_MAXTIME_S+1, 0), "maxtime")
	assert.ErrorContains(t, checkTimes(0, MAX_RETRYEVERY_S+1), "retryevery")
}

func TestQuoteRefusesTheSameChannel(t *testing.T) {
	_, err := (&RebalanceQuote{OutScid: "1x1x1", InScid: "1x1x1"}).quotePair(nil)
	assert.ErrorIs(t, err, util.ErrSameScid)
}

// Init runs before validation: a negative splits must not panic there.
func TestInitTakesANegativeSplits(t *testing.T) {
	a := &AbstractRebalance{}
	assert.NotPanics(t, func() { a.Init(400000000, 1000, 100000000, 0, -1, 1, 8) })
	assert.Equal(t, 1, cap(a.RebalanceResultChan))
	assert.ErrorContains(t, a.validateGenericParameters(), "splits -1: 1 to 100")
}
