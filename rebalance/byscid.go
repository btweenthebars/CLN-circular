package rebalance

import (
	"circular/node"
	"circular/util"
	"github.com/elementsproject/glightning/jrpc2"
)

type RebalanceByScid struct {
	OutScid  string `json:"outscid"`
	InScid   string `json:"inscid"`
	Amount   uint64 `json:"amount,omitempty"`
	MaxPPM   uint64 `json:"maxppm,omitempty"`
	Attempts int    `json:"attempts,omitempty"`
	MaxHops  int    `json:"maxhops,omitempty"`
	// MaxNodeFails: see Rebalance.MaxNodeFails
	MaxNodeFails int        `json:"maxnodefails,omitempty"`
	RiskPPM      util.Int   `json:"riskppm,omitempty"` // see Rebalance.RiskPPM
	Node         *node.Node `json:"-"`
}

func (r *RebalanceByScid) Name() string {
	return "circular"
}

func (r *RebalanceByScid) New() interface{} {
	return &RebalanceByScid{}
}

func (r *RebalanceByScid) Call() (res jrpc2.Result, err error) {
	defer util.Recover("RebalanceByScid", &err)
	r.Node = node.GetNode()
	if r.InScid == "" || r.OutScid == "" {
		return nil, util.ErrNoRequiredParameter
	}
	if r.InScid == r.OutScid {
		return nil, util.ErrSameScid
	}

	outgoingChannel, err := r.Node.GetOutgoingChannelFromScid(r.OutScid)
	if err != nil {
		return nil, err
	}

	incomingChannel, err := r.Node.GetIncomingChannelFromScid(r.InScid)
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
