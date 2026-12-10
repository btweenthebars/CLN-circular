package rebalance

import (
	"circular/graph"
	"circular/util"
	"github.com/stretchr/testify/assert"
	"math"
	"testing"
)

// review 12-06: a probe's timeout is its own 30 s, not the payments' 120.
func TestAProbeTimeoutSaysItsOwnWait(t *testing.T) {
	n, out, in := shortRoute()
	r := probing(n, out, in, 20000000)
	r.ProbeOnly = true
	r.sendProbe = func(*graph.Route) error { return util.ErrSendPayTimeout }
	res := r.Run()
	assert.Contains(t, res.Message, "the probe timed out after 30s.")
	assert.NotContains(t, res.Message, "120")
}

// review 12-06: the route that worked before keeps to the run's maxhops.
func TestAKnownRouteKeepsToMaxhops(t *testing.T) {
	n := &network{Graph: graph.NewGraph(), liquidity: map[string]uint64{}}
	out := addChannel(n.Graph, "1x1x1", self, outP, 0)
	in := addChannel(n.Graph, "5x1x1", inP, self, 0)
	addChannel(n.Graph, "2x1x1", outP, "02a", 0)
	addChannel(n.Graph, "3x1x1", "02a", inP, 0)
	addChannel(n.Graph, "6x1x1", outP, "02b", 0)
	addChannel(n.Graph, "7x1x1", "02b", "02c", 0)
	addChannel(n.Graph, "8x1x1", "02c", inP, 0)
	known := []string{id("1x1x1", self, outP), id("6x1x1", outP, "02b"), id("7x1x1", "02b", "02c"),
		id("8x1x1", "02c", inP), id("5x1x1", inP, self)}
	r := rebalanceOn(n, out, in, 100000000)
	r.Route, r.MaxHops = known, 4
	assert.Nil(t, r.knownRoute(map[string]bool{}), "5 channels, maxhops 4: searched instead")
	assert.Equal(t, "success", r.Run().Status)
	assert.Equal(t, id("2x1x1", outP, "02a"), n.paid[0][1], "the search found the 4-channel route")
	r = rebalanceOn(n, out, in, 100000000)
	r.Route, r.MaxHops = known, 5
	assert.NotNil(t, r.knownRoute(map[string]bool{}), "within maxhops: used")
}

func TestMaxhopsAboveWhatAnOnionCarries(t *testing.T) {
	assert.NoError(t, CheckMaxHops(20))
	assert.NoError(t, CheckMaxHops(0), "the default")
	assert.Error(t, CheckMaxHops(21))
	n, out, in := shortRoute()
	r := rebalanceOn(n, out, in, 100000000)
	r.MaxHops = 1000
	err := r.Setup()
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "maxhops 1000: at most 20")
	}
}

func TestTheSameChannelInAndOut(t *testing.T) {
	res, err := (&RebalanceByScid{OutScid: "1x1x1", InScid: "1x1x1"}).Call()
	assert.Nil(t, res)
	assert.ErrorIs(t, err, util.ErrSameScid)
}

// An amount that × 1000 would wrap around (to 384 msat here) is refused, not
// run as a small one.
func TestAnAmountThatWouldWrapAround(t *testing.T) {
	n, out, in := shortRoute()
	r := rebalanceOn(n, out, in, 0)
	r.Amount = math.MaxUint64/1000 + 1
	assert.ErrorContains(t, r.Setup(), "amount over 2100000000000000 sat")
}
