package rebalance

import (
	"circular/graph"
	"circular/node"
	"circular/util"
	"github.com/elementsproject/glightning/glightning"
	"github.com/elementsproject/glightning/jrpc2"
)

type RebalanceByNode struct {
	OutNode  string `json:"outnode"`
	InNode   string `json:"innode"`
	Amount   uint64 `json:"amount,omitempty"`
	MaxPPM   uint64 `json:"maxppm,omitempty"`
	Attempts int    `json:"attempts,omitempty"`
	MaxHops  int    `json:"maxhops,omitempty"`
	// MaxNodeFails: see Rebalance.MaxNodeFails
	MaxNodeFails int        `json:"maxnodefails,omitempty"`
	RiskPPM      util.Int   `json:"riskppm,omitempty"` // see Rebalance.RiskPPM
	Node         *node.Node `json:"-"`
}

func (r *RebalanceByNode) Name() string {
	return "circular-node"
}

func (r *RebalanceByNode) New() interface{} {
	return &RebalanceByNode{}
}

func (r *RebalanceByNode) getBestOutgoingChannel() (*graph.Channel, error) {
	// Score each candidate by what it can send, adjusted for outbound fee:
	// prefer channels that can send more and charge less. Spendable is what
	// the liquidity check uses, so a channel that passes it wins over one with
	// a larger balance held up by reserves or HTLCs in flight.
	// We approximate score = spendable / (1 + fee_rate_ppm/1_000_000).
	// Since we're comparing ratios, multiply through: score = spendable * 1_000_000 / (1_000_000 + fee_rate_ppm).
	best := r.Node.GetBestPeerChannel(r.OutNode, func(channel *glightning.PeerChannel) uint64 {
		local := channel.SpendableMsat.MSat()
		if local == 0 {
			return 0
		}
		// Look up graph channel to get fee rate
		gc, err := r.Node.GetOutgoingChannelFromScid(channel.ShortChannelId)
		if err != nil {
			return local // fallback: use raw balance
		}
		denom := uint64(1000000) + gc.FeePerMillionth
		return local * 1000000 / denom
	})
	if best == nil {
		return nil, util.ErrNoPeerChannel
	}
	return r.Node.GetOutgoingChannelFromScid(best.ShortChannelId)
}

func (r *RebalanceByNode) getBestIncomingChannel() (*graph.Channel, error) {
	// the channel that can receive the most, as the liquidity check counts it
	best := r.Node.GetBestPeerChannel(r.InNode, func(channel *glightning.PeerChannel) uint64 {
		return channel.ReceivableMsat.MSat()
	})
	if best == nil {
		return nil, util.ErrNoPeerChannel
	}
	return r.Node.GetIncomingChannelFromScid(best.ShortChannelId)
}

func (r *RebalanceByNode) Call() (res jrpc2.Result, err error) {
	defer util.Recover("RebalanceByNode", &err)
	r.Node = node.GetNode()
	if r.InNode == "" || r.OutNode == "" {
		return nil, util.ErrNoRequiredParameter
	}

	err = r.validatePeers()
	if err != nil {
		return nil, err
	}

	// get channels from the nodes
	outgoingChannel, err := r.getBestOutgoingChannel()
	if err != nil {
		return nil, err
	}
	incomingChannel, err := r.getBestIncomingChannel()
	if err != nil {
		return nil, err
	}

	rebalance := NewRebalance(outgoingChannel, incomingChannel, r.Amount, r.MaxPPM, r.Attempts, r.MaxHops)
	rebalance.MaxNodeFails = r.MaxNodeFails
	rebalance.RiskPPM = int(r.RiskPPM)

	err = rebalance.Setup()
	if err != nil {
		return nil, err
	}

	return rebalance.Run(), nil
}

func (r *RebalanceByNode) validatePeers() error {
	if r.Node.PeerCount() == 0 {
		return util.ErrNoPeers
	}
	//validate that the nodes are not self
	if r.InNode == r.Node.Id || r.OutNode == r.Node.Id {
		return util.ErrSelfNode
	}
	//validate that the nodes are not the same
	if r.InNode == r.OutNode {
		return util.ErrSameIncomingAndOutgoingNode
	}

	//validate that the nodes are actually peers
	if !r.Node.HasPeer(r.InNode) || !r.Node.HasPeer(r.OutNode) {
		return util.ErrNoPeer
	}
	return nil
}
