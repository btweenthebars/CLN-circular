package rebalance

import (
	"circular/graph"
	"circular/util"
	"github.com/stretchr/testify/assert"
	"testing"
)

// review 12-06 M10: a rebalance with no route within maxppm ran up to 9
// searches per attempt (the risk search, one fee search per hop count, the
// cheapest). Now, after the risk search, one fee search (at maxhops) and the
// cheapest; with no risk rate, the fee searches up to SHORT_HOPS one by one,
// then one at maxhops, and the cheapest.
func TestNoRouteSearchesAreBounded(t *testing.T) {
	n := &network{Graph: graph.NewGraph(), liquidity: map[string]uint64{}}
	out := addChannel(n.Graph, "1x1x1", self, outP, 0)
	in := addChannel(n.Graph, "5x1x1", inP, self, 0)
	addChannel(n.Graph, "2x1x1", outP, "02a", 0)
	addChannel(n.Graph, "3x1x1", "02a", inP, 90000) // 900 ppm on 100k sats: over maxppm 500
	for _, tc := range []struct {
		risk     int
		searches int64
		why      string
	}{
		{200, 3, "the risk search, one fee search, the cheapest"},
		{-1, graph.SHORT_HOPS - 1 + 1 + 1, "the fee search's limits 2 to SHORT_HOPS, maxhops, the cheapest"},
	} {
		r := rebalanceOn(n, out, in, 100000000)
		r.MaxPPM, r.Attempts, r.MaxHops, r.RiskPPM = 500, 3, 8, tc.risk
		before := graph.Searches.Load()
		res := r.Run()
		assert.Equal(t, "failure", res.Status)
		assert.Contains(t, res.Message, "Cheapest route found was 900 ppm")
		assert.Equal(t, tc.searches, graph.Searches.Load()-before, tc.why)
		assert.Empty(t, n.paid)
	}
}

// With soft avoid, the hint comes from the search whose answer is reported:
// the only route, over maxppm, goes through the soft-avoided 02a. The first
// try, without 02a, searches no cheapest route; the second, with it, says
// what that route costs (9558dba kept the first try's "none" and said there
// was no route).
func TestTheHintComesFromTheAnswerReported(t *testing.T) {
	n := &network{Graph: graph.NewGraph(), liquidity: map[string]uint64{}}
	out := addChannel(n.Graph, "1x1x1", self, outP, 0)
	in := addChannel(n.Graph, "5x1x1", inP, self, 0)
	addChannel(n.Graph, "2x1x1", outP, "02a", 0)
	addChannel(n.Graph, "3x1x1", "02a", inP, 90000) // 900 ppm on 100k sats: over maxppm 500
	r := rebalanceOn(n, out, in, 100000000)
	r.MaxPPM, r.MaxHops, r.RiskPPM = 500, 8, 200
	r.Soft = NewSoftAvoid([]string{"02a"}, 0)
	before := graph.Searches.Load()
	_, err := r.searchRoute(map[string]bool{})
	var tooExpensive util.ErrRouteTooExpensive
	if assert.ErrorAs(t, err, &tooExpensive) {
		assert.Equal(t, uint64(900), tooExpensive.FeePPM, "the cheapest route, through 02a")
	}
	assert.Equal(t, int64(2+2+1), graph.Searches.Load()-before,
		"each try: the risk search and one fee search; the cheapest only in the second")

	_, err = r.findRoute(map[string]bool{"02a": true}, false)
	assert.ErrorIs(t, err, util.ErrNoRoute, "no hint: no route")
	_, err = r.findRoute(map[string]bool{}, false)
	assert.ErrorIs(t, err, util.ErrNoRoute, "no hint: none within maxppm is no route")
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
	route, err = g.GetCircularRoute(out, in, 100000000, map[string]bool{}, 8, graph.MaxFeeForPPM(100000000, 500))
	if assert.NoError(t, err) {
		assert.Equal(t, 3, len(route.Hops))
		assert.Equal(t, int64(2), graph.Searches.Load()-before, "found at 3 channels: the limits 2 and 3")
	}
	before = graph.Searches.Load()
	_, err = g.GetCircularRoute(out, in, 100000000, map[string]bool{"02a": true, inP: true}, 8, 1)
	assert.ErrorIs(t, err, util.ErrNoRoute)
	assert.Equal(t, int64(graph.SHORT_HOPS-1+1), graph.Searches.Load()-before, "no route: 2 to SHORT_HOPS, then maxhops")
	before = graph.Searches.Load()
	_, err = g.GetLikelyCircularRoute(out, in, 100000000, map[string]bool{"02a": true, inP: true}, 8, 1, 200)
	assert.ErrorIs(t, err, util.ErrNoRoute)
	assert.Equal(t, int64(2), graph.Searches.Load()-before, "after the risk search: one fee search, at maxhops")
	before = graph.Searches.Load()
	_, err = g.GetCircularRoute(out, in, 100000000, map[string]bool{"02a": true, inP: true}, 3, 1)
	assert.ErrorIs(t, err, util.ErrNoRoute)
	assert.Equal(t, int64(2), graph.Searches.Load()-before, "maxhops 3: the limits 2 and 3, no more")
}

// A route found at maxhops longer than SHORT_HOPS is looked for again with
// the limits in between: the 7-channel route within maxfee wins over the
// free one of 8.
func TestALongRouteIsLookedForAgainWithFewerChannels(t *testing.T) {
	g := graph.NewGraph()
	out := addChannel(g, "1x1x1", self, outP, 0)
	in := addChannel(g, "9x1x1", inP, self, 0)
	addChannel(g, "10x1x1", outP, "02a1", 0) // 7 channels: 02a1..02a4
	addChannel(g, "11x1x1", "02a1", "02a2", 0)
	addChannel(g, "12x1x1", "02a2", "02a3", 0)
	addChannel(g, "13x1x1", "02a3", "02a4", 0)
	addChannel(g, "14x1x1", "02a4", inP, 10000) // 100 ppm
	addChannel(g, "20x1x1", outP, "02b1", 0)    // 8 channels, free: 02b1..02b5
	addChannel(g, "21x1x1", "02b1", "02b2", 0)
	addChannel(g, "22x1x1", "02b2", "02b3", 0)
	addChannel(g, "23x1x1", "02b3", "02b4", 0)
	addChannel(g, "24x1x1", "02b4", "02b5", 0)
	addChannel(g, "25x1x1", "02b5", inP, 0)
	before := graph.Searches.Load()
	route, err := g.GetCircularRoute(out, in, 100000000, map[string]bool{}, 8, graph.MaxFeeForPPM(100000000, 500))
	if assert.NoError(t, err) {
		assert.Equal(t, 7, len(route.Hops), "the fewest channels within maxfee")
		assert.Equal(t, int64(graph.SHORT_HOPS-1+1+2), graph.Searches.Load()-before, "2 to SHORT_HOPS, maxhops, then 6 and 7")
	}
	before = graph.Searches.Load()
	route, err = g.GetCircularRoute(out, in, 100000000, map[string]bool{}, 8, graph.MaxFeeForPPM(100000000, 50))
	if assert.NoError(t, err) {
		assert.Equal(t, 8, len(route.Hops), "the 7 is over maxfee: the 8, found at maxhops")
		assert.Equal(t, int64(graph.SHORT_HOPS-1+1+2), graph.Searches.Load()-before, "6 and 7 found none: maxhops's route, not searched again")
	}
}

// review of 304fc19: two ways to 02m tie on hops and fee, the one through
// 02x1 with a delay that runs past MAX_ROUTE_DELAY one hop later. The tie
// was settled by map order, so about half the searches kept the long delay
// and found no route (and a search at a lower hop limit could find what one
// at maxhops missed). It goes to the shorter delay: found every time.
func TestATieGoesToTheShorterDelay(t *testing.T) {
	g := graph.NewGraph()
	out := addChannel(g, "1x1x1", self, outP, 0)
	in := addChannel(g, "9x1x1", inP, self, 0)
	addChannel(g, "2x1x1", outP, "02m", 0)
	addChannel(g, "3x1x1", "02m", "02x1", 0)
	addChannel(g, "4x1x1", "02x1", inP, 0).Delay = 1830 // 144 + 10 + 1830 + 10 + 10 = 2004 at outP
	addChannel(g, "5x1x1", "02m", "02x2", 0)
	addChannel(g, "6x1x1", "02x2", inP, 0)
	maxFee := graph.MaxFeeForPPM(100000000, 500)
	for i := 0; i < 40; i++ {
		for _, maxHops := range []int{5, 8} {
			route, err := g.GetCircularRoute(out, in, 100000000, map[string]bool{}, maxHops, maxFee)
			if !assert.NoError(t, err, "try %d, maxhops %d", i, maxHops) {
				return
			}
			assert.Equal(t, "02x2", route.Hops[3].Source, "through the short delay")
			assert.LessOrEqual(t, route.Hops[0].Delay, uint(graph.MAX_ROUTE_DELAY))
		}
	}
}

// review of 3458780: at 02u, the label over u->v (free, 1830 blocks after)
// and the one over u->w (1000 msat) tie on cost and hops; u->v's expansion
// beats u->w's on its outbound fee, and a -1000 msat inbound fee on a->u
// brings both children to 0. Taken first by map order, u->v blocked u->w and
// then ran past MAX_ROUTE_DELAY: no route, ~88% of the time. The shorter
// delay is expanded first: found every time. The long delta on u->v itself
// too: the two labels' own delays are then equal, and the delay their
// children start from tells them apart.
func TestTheShorterDelayIsExpandedFirst(t *testing.T) {
	for _, onUV := range []bool{false, true} {
		shorterDelayFirst(t, onUV)
	}
}

func shorterDelayFirst(t *testing.T, onUV bool) {
	g := graph.NewGraph()
	out := addChannel(g, "1x1x1", self, outP, 0)
	in := addChannel(g, "9x1x1", inP, self, 0)
	addChannel(g, "2x1x1", outP, "02a", 0)
	addChannel(g, "3x1x1", "02a", "02u", 0)
	g.SetInboundFee("3x1x1/"+util.GetDirection("02a", "02u"), -1000, 0)
	uv := addChannel(g, "4x1x1", "02u", "02v", 0)
	addChannel(g, "5x1x1", "02u", "02w", 1000)
	vin := addChannel(g, "6x1x1", "02v", inP, 0)
	addChannel(g, "7x1x1", "02w", inP, 0)
	if onUV {
		uv.Delay = 1830
	} else {
		vin.Delay = 1830
	}
	maxFee := graph.MaxFeeForPPM(100000000, 500)
	for i := 0; i < 40; i++ {
		for _, maxHops := range []int{6, 8, 20} {
			route, err := g.GetCircularRoute(out, in, 100000000, map[string]bool{}, maxHops, maxFee)
			if !assert.NoError(t, err, "try %d, maxhops %d, on u->v %v", i, maxHops, onUV) {
				return
			}
			assert.Equal(t, "02w", route.Hops[4].Source, "through the short delay")
			_, err = g.GetCheapestCircularRoute(out, in, 100000000, map[string]bool{}, maxHops)
			assert.NoError(t, err, "the hint finds it too")
		}
	}
}
