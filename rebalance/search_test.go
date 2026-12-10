package rebalance

import (
	"circular/graph"
	"circular/util"
	"github.com/stretchr/testify/assert"
	"testing"
)

// review 12-06 M10: a rebalance with no route within maxppm ran up to 9
// searches per attempt (the risk search, one fee search per hop count, the
// cheapest); now the risk search, one fee search, and the cheapest once.
func TestNoRouteSearchesAreBounded(t *testing.T) {
	n := &network{Graph: graph.NewGraph(), liquidity: map[string]uint64{}}
	out := addChannel(n.Graph, "1x1x1", self, outP, 0)
	in := addChannel(n.Graph, "5x1x1", inP, self, 0)
	addChannel(n.Graph, "2x1x1", outP, "02a", 0)
	addChannel(n.Graph, "3x1x1", "02a", inP, 90000) // 900 ppm on 100k sats: over maxppm 500
	r := rebalanceOn(n, out, in, 100000000)
	r.MaxPPM, r.Attempts, r.MaxHops = 500, 3, 8
	before := graph.Searches.Load()
	res := r.Run()
	assert.Equal(t, "failure", res.Status)
	assert.Contains(t, res.Message, "Cheapest route found was 900 ppm")
	searches := graph.Searches.Load() - before
	risk := int64(0)
	if r.riskPPM() > 0 {
		risk = 1
	}
	assert.LessOrEqual(t, searches, (risk+1)*int64(r.Attempts)+1, "risk + one fee search per attempt, the cheapest once")
	assert.Empty(t, n.paid)

	// the cheapest hint: once per split (per amount)
	r = rebalanceOn(n, out, in, 100000000)
	r.MaxPPM, r.MaxHops = 500, 8
	before = graph.Searches.Load()
	_, err := r.getRoute(map[string]bool{})
	assert.Error(t, err)
	first := graph.Searches.Load() - before
	before = graph.Searches.Load()
	_, err = r.getRoute(map[string]bool{})
	assert.Contains(t, err.Error(), "900 ppm", "the hint kept")
	assert.Equal(t, first-1, graph.Searches.Load()-before, "no cheapest search the second time")
	r.Amount = 50000000 // shrunk: its own hint
	before = graph.Searches.Load()
	_, _ = r.getRoute(map[string]bool{})
	assert.Equal(t, first, graph.Searches.Load()-before)
}

func TestTheFewestChannelsStillWin(t *testing.T) {
	g := graph.NewGraph()
	out := addChannel(g, "1x1x1", self, outP, 0)
	in := addChannel(g, "5x1x1", inP, self, 0)
	addChannel(g, "2x1x1", outP, "02a", 0) // 4 channels, free
	addChannel(g, "3x1x1", "02a", inP, 0)
	addChannel(g, "6x1x1", outP, inP, 20000) // 3 channels, 200 ppm: within maxfee
	route, err := g.GetCircularRoute(out, in, 100000000, map[string]bool{}, 8, graph.MaxFeeForPPM(100000000, 500))
	if assert.NoError(t, err) {
		assert.Equal(t, 3, len(route.Hops), "the shorter wins over the cheaper")
	}
	route, err = g.GetCircularRoute(out, in, 100000000, map[string]bool{}, 8, graph.MaxFeeForPPM(100000000, 100))
	if assert.NoError(t, err) {
		assert.Equal(t, 4, len(route.Hops), "the shorter is over maxfee: the longer")
	}
	before := graph.Searches.Load()
	_, err = g.GetCircularRoute(out, in, 100000000, map[string]bool{"02a": true, inP: true}, 8, 1)
	assert.ErrorIs(t, err, util.ErrNoRoute)
	assert.Equal(t, int64(1), graph.Searches.Load()-before, "no route: one search")
}
