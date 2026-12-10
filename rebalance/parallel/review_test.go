package parallel

import (
	"circular/util"
	"github.com/stretchr/testify/assert"
	"math"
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

// Amounts that × 1000 would wrap around (to 384 msat here) are refused, not
// run as small ones.
func TestAmountsThatWouldWrapAround(t *testing.T) {
	wraps := uint64(math.MaxUint64/1000 + 1)
	for _, tc := range []struct {
		amount, split, min uint64
		want               string
	}{
		{wraps, 100000, 0, "amount over"},
		{400000, wraps, 0, "splitamount over"},
	} {
		a := &AbstractRebalance{}
		a.Init(tc.amount, 100, tc.split, tc.min, 4, 1, 0)
		assert.ErrorContains(t, a.validateGenericParameters(), tc.want, "%+v", tc)
	}
	a := &AbstractRebalance{}
	a.Init(400000, 100, 100000, wraps, 4, 1, 0)
	assert.NoError(t, a.validateGenericParameters())
	assert.Equal(t, uint64(100000000), a.minSplit, "a minsplit above splitamount is splitamount (before × 1000)")

	pull := &RebalancePull{}
	pull.Init(400000, 100, 100000, 0, 4, 1, 0)
	pull.DepleteUpToAmount = wraps
	pull.setDefaults()
	assert.ErrorContains(t, pull.validateParameters(), "depleteuptoamount over")
	push := &RebalancePush{}
	push.Init(400000, 100, 100000, 0, 4, 1, 0)
	push.FillUpToAmount = wraps
	push.setDefaults()
	assert.ErrorContains(t, push.validateParameters(), "filluptoamount over")

	_, err := (&RebalanceQuote{OutScid: "1x1x1", InScid: "2x1x1", Amount: wraps}).quotePair(nil)
	assert.ErrorContains(t, err, "amount over")
	_, err = (&RebalanceQuote{OutScid: "1x1x1", InScid: "2x1x1", MaxHops: 21}).quotePair(nil)
	assert.ErrorContains(t, err, "maxhops 21: at most 20", "the pair quote: like pull, push and circular")

	a = &AbstractRebalance{}
	a.Init(400000, 100, 100000, 0, 4, 1, 0)
	assert.NoError(t, a.setStepping(100, 500, math.MaxInt64))
	assert.Equal(t, uint64(math.MaxUint64), a.probeMsat, "the largest, not wrapped")
	assert.Equal(t, uint64(400000000), a.probeSize(), "kept to what is left")
}
