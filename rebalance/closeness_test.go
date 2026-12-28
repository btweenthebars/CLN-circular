package rebalance

import (
	"circular/graph"
	"github.com/stretchr/testify/assert"
	"testing"
)

// A run's second pass (firstattempts) goes first to the candidates whose
// payments got closest to arriving, and only to those whose attempts ran
// out while another payment could still help: each split says both.
func TestASplitSaysHowCloseItCame(t *testing.T) {
	// three ways from the out-peer to the in-peer, tried fewest hops first,
	// then cheapest: through 02a (4 hops) and 02d (4 hops, dearer), where
	// the out-peer cannot send on (3 hops left), then 02b -> 02c (5 hops),
	// where 02c cannot send to the in-peer (2 hops left)
	ways := func() (*network, *graph.Channel, *graph.Channel) {
		n := &network{Graph: graph.NewGraph(), liquidity: map[string]uint64{}}
		out := addChannel(n.Graph, "1x1x1", self, outP, 0)
		in := addChannel(n.Graph, "9x1x1", inP, self, 0)
		addChannel(n.Graph, "2x1x1", outP, "02a", 0)
		addChannel(n.Graph, "3x1x1", "02a", inP, 0)
		addChannel(n.Graph, "4x1x1", outP, "02d", 5)
		addChannel(n.Graph, "5x1x1", "02d", inP, 0)
		addChannel(n.Graph, "6x1x1", outP, "02b", 0)
		addChannel(n.Graph, "7x1x1", "02b", "02c", 0)
		addChannel(n.Graph, "8x1x1", "02c", inP, 0)
		n.liquidity[id("2x1x1", outP, "02a")] = 0
		n.liquidity[id("4x1x1", outP, "02d")] = 0
		n.liquidity[id("8x1x1", "02c", inP)] = 0
		return n, out, in
	}
	run := func(attempts int) (*Result, *network) {
		n, out, in := ways()
		r := rebalanceOn(n, out, in, 100000000)
		r.Attempts = attempts
		return r.Run(), n
	}

	// the first two ways fail with 3 hops left, the third with 2: the
	// fewest, wherever it came in the order
	result, n := run(3)
	assert.Equal(t, 3, len(n.paid))
	assert.Equal(t, 2, result.HopsLeft)
	assert.True(t, result.OutOfAttempts, "its attempts ran out on a failure along the route")
	assert.Equal(t, SideRoute, result.FailedAt)

	result, n = run(2)
	assert.Equal(t, 2, len(n.paid))
	assert.Equal(t, 3, result.HopsLeft, "the way that came closer was not tried")
	assert.True(t, result.OutOfAttempts)

	// with attempts to spare, it ends because no way is left: more attempts
	// would not help
	result, n = run(10)
	assert.Equal(t, 3, len(n.paid))
	assert.Equal(t, 2, result.HopsLeft)
	assert.False(t, result.OutOfAttempts, result.Message)
	assert.Equal(t, SideRoute, result.FailedAt)

	// it failed at the in-peer, on our channel: 1 hop left, and the split
	// ends there, not out of attempts
	n, out, in := ways()
	n.liquidity[id("2x1x1", outP, "02a")] = 10000000000
	n.liquidity[id("9x1x1", inP, self)] = 0
	r := rebalanceOn(n, out, in, 100000000)
	r.Attempts = 5
	result = r.Run()
	assert.Equal(t, 1, len(n.paid))
	assert.Equal(t, 1, result.HopsLeft)
	assert.Equal(t, SideIn, result.FailedAt)
	assert.False(t, result.OutOfAttempts)

	// the out-peer itself fails for good (maxnodefails): its channel's
	// fault, not out of attempts
	n, out, in = ways()
	r = rebalanceOn(n, out, in, 100000000)
	r.Attempts, r.MaxNodeFails = 5, 2
	result = r.Run()
	assert.Equal(t, 2, len(n.paid))
	assert.Equal(t, SideOut, result.FailedAt)
	assert.False(t, result.OutOfAttempts)
	assert.Equal(t, 3, result.HopsLeft)

	// a new run starts over: the graph now believes every way short, so it
	// sends nothing, and failed nowhere along a route
	n, out, in = ways()
	r = rebalanceOn(n, out, in, 100000000)
	r.Attempts = 3
	assert.Equal(t, 2, r.Run().HopsLeft)
	paid := len(n.paid)
	result = r.Run()
	assert.Equal(t, paid, len(n.paid), "no way left to try")
	assert.Zero(t, result.HopsLeft, "no payment: unknown, not the last run's")
	assert.False(t, result.OutOfAttempts)
}
