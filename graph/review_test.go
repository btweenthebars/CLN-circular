package graph

import (
	"github.com/elementsproject/glightning/glightning"
	"github.com/stretchr/testify/assert"
	"testing"
	"time"
)

// review 12-06: the log's "reset" counted every old channel, learned or not.
func TestRefreshCountsOnlyBeliefs(t *testing.T) {
	g := NewGraph()
	old := time.Now().Add(-48 * time.Hour).Unix()
	for _, id := range []string{"1x1x1/0", "2x1x1/0"} {
		g.Channels[id] = &Channel{Channel: &glightning.Channel{AmountMsat: glightning.AmountFromMSat(1000000)},
			Timestamp: old}
		g.Channels[id].Liquidity = 500000 // the default: half
	}
	g.Channels["2x1x1/0"].Liquidity, g.Channels["2x1x1/0"].Upper = 100000, true // learned
	assert.Equal(t, 1, g.RefreshLiquidity(time.Hour))
	assert.Equal(t, uint64(500000), g.Channels["2x1x1/0"].Liquidity, "reset all the same")
}
