package parallel

import (
	"circular/graph"
	rebalance2 "circular/rebalance"
	"circular/util"
	"github.com/elementsproject/glightning/glightning"
	"github.com/elementsproject/glightning/jrpc2"
)

const (
	DEFAULT_MIN_OUT_PPM        = 50
	DEFAULT_FILL_UP_TO_PERCENT = 0.8
	DEFAULT_FILL_UP_TO_AMOUNT  = 10000000
)

type RebalancePush struct {
	OutScid         string     `json:"outscid"`
	InList          []string   `json:"inlist,omitempty"`
	MinOutPPM       uint64     `json:"minoutppm,omitempty"`
	Amount          uint64     `json:"amount,omitempty"`
	MaxPPM          uint64     `json:"maxppm,omitempty"`
	Splits          int        `json:"splits,omitempty"`
	SplitAmount     uint64     `json:"splitamount,omitempty"`
	MinSplit        uint64     `json:"minsplit,omitempty"`
	Attempts        int        `json:"attempts,omitempty"`
	MaxHops         int        `json:"maxhops,omitempty"`
	FillUpToPercent float64    `json:"filluptopercent,omitempty"`
	FillUpToAmount  uint64     `json:"filluptoamount,omitempty"`
	MaxNodeFails    int        `json:"maxnodefails,omitempty"`
	MaxFailStreak   util.Int   `json:"maxfailstreak,omitempty"`
	RiskPPM         util.Int   `json:"riskppm,omitempty"`
	MaxTime         util.Int   `json:"maxtime,omitempty"`         // seconds; 0: the node's default (circular-max-time); below 0: no limit
	MaxFee          util.Int   `json:"maxfee,omitempty"`          // sats for the whole run; 0: the node's default (circular-max-fee); below 0: no budget
	FeeRatio        util.Float `json:"feeratio,omitempty"`        // splits pay at most this share of what the filled channel earns, less our fee on the drained one; 0: circular-fee-ratio; below 0: off
	RetryEvery      int        `json:"retryevery,omitempty"`      // seconds; slow mode: when a round falls short, wait this long and try again (min 60; maxtime 6h if none)
	StepPPM         int        `json:"stepppm,omitempty"`         // slow mode: after a round moved nothing, probe this much higher, up to capppm
	CapPPM          int        `json:"capppm,omitempty"`          // the highest maxppm stepppm may reach (required with it)
	Probe           int        `json:"probe,omitempty"`           // sats a stepped-up round tries (default 20% of what is left)
	MaxIdleRounds   util.Int   `json:"maxidlerounds,omitempty"`   // slow mode: end after this many rounds in a row at the most the run can pay that moved nothing (default 3 with stepppm; -1 never)
	ProbeFailStreak util.Int   `json:"probefailstreak,omitempty"` // slow mode: a probe round stops after this many failed payments in a row (default 100 with stepppm; -1: as maxfailstreak)
	ProbeOnly       bool       `json:"probeonly,omitempty"`       // pay nothing: probes in place of payments (payments nobody can settle); what they find the routes carry is the result
	Avoid           util.Keys  `json:"avoid,omitempty"`           // node ids, short channel ids or scid/direction this run never routes through (with the saved list, circular-avoid)
	MaxRunNodeFails util.Int   `json:"maxrunnodefails,omitempty"` // a node that fails this many of the run's payments, across its splits, is routed around for the rest of it (default 10; -1 never)
	SoftAvoid       util.Keys  `json:"softavoid,omitempty"`       // nodes (or channels) its routes leave out at first, let back when a split finds no route without them or after softavoidstreak failed payments in a row
	SoftAvoidScore  util.Float `json:"softavoidscore,omitempty"`  // also soft-avoid the nodes circular-nodes scores at least this (0: none)
	SoftAvoidStreak util.Int   `json:"softavoidstreak,omitempty"` // failed payments in a row that let the soft-avoided nodes back for the rest of the run (default 60; -1 never)
	FirstAttempts   util.Int   `json:"firstattempts,omitempty"`   // payments a candidate's first visit makes (default 10): every candidate gets one before any gets the rest of its attempts; -1: one pass, all at once
	AbstractRebalance
}

func (r *RebalancePush) Name() string {
	return "circular-push"
}

func (r *RebalancePush) New() interface{} {
	return &RebalancePush{}
}

func (r *RebalancePush) Call() (jrpc2.Result, error) {
	return runCall("RebalancePush", r.prepare, func() *Run {
		run := startRun("push", r.OutScid, r.Amount, r.MaxPPM)
		probeOnlyRun(run, r.ProbeOnly)
		return run
	}, func() (jrpc2.Result, error) {
		r.FireCandidates()
		return r.WaitForResult()
	}, func() { r.halt.Store(true) })
}

// prepare reads the parameters and finds the candidates, in the order a run
// tries them.
func (r *RebalancePush) prepare() error {
	r.AbstractRebalance.RebalanceMethods = r
	if r.OutScid == "" {
		return util.ErrNoRequiredParameter
	}
	r.Init(r.Amount, r.MaxPPM, r.SplitAmount, r.MinSplit, r.Splits, r.Attempts, r.MaxHops)
	r.maxNodeFails = r.MaxNodeFails
	r.maxFailStreak = int(r.MaxFailStreak)
	r.riskPPM = int(r.RiskPPM)
	r.setMaxTime(int(r.MaxTime))
	r.setMaxFee(int(r.MaxFee))
	r.setFeeRatio(r.FeeRatio.V)
	r.setRetryEvery(r.RetryEvery)

	r.CandidatesList = r.InList
	if r.CandidatesList != nil {
		r.Node.Logln(glightning.Debug, "Using inlist:", r.CandidatesList)
		// if an inlist was supplied, ignore minoutppm. To do this we put it to zero
		r.MinOutPPM = 0
	}

	r.setDefaults()
	if err := r.setStepping(r.StepPPM, r.CapPPM, r.Probe); err != nil {
		return err
	}
	r.setMaxIdleRounds(int(r.MaxIdleRounds))
	r.setProbeFailStreak(int(r.ProbeFailStreak))
	r.setFirstAttempts(int(r.FirstAttempts))
	if err := r.setProbeOnly(r.ProbeOnly); err != nil {
		return err
	}
	if err := r.setAvoid(r.Avoid.V, int(r.MaxRunNodeFails)); err != nil {
		return err
	}
	if err := r.setSoftAvoid(r.SoftAvoid.V, r.SoftAvoidScore.V, int(r.SoftAvoidStreak)); err != nil {
		return err
	}

	if err := r.validateParameters(); err != nil {
		return err
	}

	outgoingChannel, err := r.Node.GetOutgoingChannelFromScid(r.OutScid)
	if err != nil {
		return err
	}
	r.TargetChannel = outgoingChannel
	if err := avoidsEnd(r.callAvoid, r.Node.Id, r.TargetChannel); err != nil {
		return err
	}

	r.excludePeer = r.TargetChannel.Destination
	if err = r.FindCandidates(r.excludePeer); err != nil {
		return err
	}
	r.prefetchEarnings()
	return nil
}

func (r *RebalancePush) IsGoodCandidate(peerChannel *glightning.PeerChannel) bool {
	// first of all, if the peer charges more than maxppm to send to us, even
	// with the best of its inbound discounts, there's no point in trying to
	// use it
	incomingChannel, err := r.Node.GetIncomingChannelFromScid(peerChannel.ShortChannelId)
	if err != nil {
		r.Node.Logln(glightning.Unusual, err)
		return false
	}
	if !r.inPeerFeeFits(incomingChannel) {
		return false
	}

	// we need to get the outgoing channel from the peer to compute outgoing PPM and check it's above the minoutppm
	outgoingChannel, err := r.Node.GetOutgoingChannelFromScid(peerChannel.ShortChannelId)
	if err != nil {
		r.Node.Logln(glightning.Unusual, err)
		return false
	}

	return outgoingChannel.ComputeFeePPM(r.splitAmount) > r.MinOutPPM
}

// inPeerFeeFits reports whether what the peer charges to send a split to us
// over in, from the target channel's peer, with the best of its inbound
// discounts, is within maxppm. Its fee for in alone used to rule out
// candidates whose discounts made them fit. A peer that does not fit marks
// the round as held back by its price (roundPriced): at a higher maxppm, it
// could be a candidate.
func (r *RebalancePush) inPeerFeeFits(in *graph.Channel) bool {
	if r.Node.Graph.LeastForwardFee(in, r.TargetChannel, r.splitAmount) <= graph.MaxFeeForPPM(r.splitAmount, r.maxPPM) {
		return true
	}
	r.roundPriced = true
	r.roundLeftOut = true // what it could pay is not known: stepping may go to capppm
	return false
}

// CanUseChannel checks that the channel keeps at least the fill threshold as
// remote balance after receiving a split, and that its peer is connected.
func (r *RebalancePush) CanUseChannel(channel *glightning.PeerChannel) error {
	fillAmount := util.Min(r.FillUpToAmount,
		uint64(float64(channel.TotalMsat.MSat())*r.FillUpToPercent))
	r.Node.Logln(glightning.Debug, "fillAmount:", fillAmount)

	// The split moves the split amount out of the peer's balance, less what
	// its HTLCs in flight already take. Receivable is only a limit on a
	// single HTLC (see RebalancePull.CanUseChannel).
	if remoteBalance(channel) < addSaturating(fillAmount, r.splitAmount) || channel.ReceivableMsat.MSat() < r.splitAmount {
		return util.ErrChannelFilled
	}

	if channel.State != rebalance2.NORMAL {
		return util.ErrChannelNotInNormalState
	}

	if r.Node.IsPeerConnected(channel) == false {
		return util.ErrIncomingPeerDisconnected
	}

	return nil
}

// room is how much a run may fill channel, our in channel: the whole splits
// in the peer's balance above what it keeps for them (filluptopercent /
// filluptoamount), msat.
func (r *RebalancePush) room(channel *glightning.PeerChannel) uint64 {
	keep := util.Min(r.FillUpToAmount, uint64(float64(channel.TotalMsat.MSat())*r.FillUpToPercent))
	return wholeSplits(subSaturating(remoteBalance(channel), keep), r.splitAmount, r.splitAmount)
}

// Fire drains the target channel into candidate, our in channel.
func (r *RebalancePush) Fire(candidate *graph.Channel, amount uint64) {
	r.launch(r.TargetChannel, candidate, candidate, amount)
}

func (r *RebalancePush) validateParameters() error {
	if err := r.validateGenericParameters(); err != nil {
		return err
	}
	if err := checkTimes(int(r.MaxTime), int(r.RetryEvery)); err != nil {
		return err
	}
	if err := util.CheckAmount("filluptoamount", r.FillUpToAmount); err != nil {
		return err
	}
	if r.FillUpToPercent > 1 || r.FillUpToPercent < 0 {
		return util.ErrDepleteUpToPercentInvalid
	}
	return nil
}

func (r *RebalancePush) setDefaults() {
	if r.MinOutPPM == 0 {
		r.MinOutPPM = DEFAULT_MIN_OUT_PPM
	}
	if r.FillUpToPercent <= 0 {
		r.FillUpToPercent = DEFAULT_FILL_UP_TO_PERCENT
	}
	if r.FillUpToAmount == 0 {
		r.FillUpToAmount = DEFAULT_FILL_UP_TO_AMOUNT
	}

	// convert to msat
	r.FillUpToAmount = util.Msat(r.FillUpToAmount)
}

func (r *RebalancePush) GetCandidateDirection(id string) string {
	return util.GetDirection(id, r.Node.Id)
}

// EnqueueCandidate puts a candidate at the front of the queue
func (r *RebalancePush) EnqueueCandidate(result *rebalance2.Result) {
	scid := result.Route.Hops[len(result.Route.Hops)-1].ShortChannelId
	candidate, err := r.Node.GetIncomingChannelFromScid(scid)
	if err != nil {
		r.Node.Logln(glightning.Unusual, err)
		r.leftQueue(result.Candidate, err.Error())
		return
	}

	r.routes[scid] = result.Channels

	r.QueueLock.Lock()
	r.Candidates.PushFront(candidate)
	r.QueueLock.Unlock()
}

// AddSuccess records the success under the in channel it filled.
func (r *RebalancePush) AddSuccess(result *rebalance2.Result) {
	scid := ""
	if result.Route != nil && len(result.Route.Hops) > 0 {
		scid = result.Route.Hops[len(result.Route.Hops)-1].ShortChannelId
	}
	r.AddSuccessGeneric(scid, result.In, result.PPM, result.Amount)
	r.addInvolving(scid, result.In, result.Route)
}
