package parallel

import (
	"circular/graph"
	"circular/node"
	rebalance2 "circular/rebalance"
	"circular/util"
	"github.com/elementsproject/glightning/glightning"
	"github.com/gammazero/deque"
	"sync"
	"sync/atomic"
	"time"
)

type RebalanceMethods interface {
	IsGoodCandidate(peerChannel *glightning.PeerChannel) bool
	CanUseChannel(channel *glightning.PeerChannel) error
	Fire(candidate *graph.Channel, amount uint64)
	EnqueueCandidate(result *rebalance2.Result)
	GetCandidateDirection(id string) string
	AddSuccess(result *rebalance2.Result)
}

type AbstractRebalance struct {
	TotalAttempts       uint64
	Node                *node.Node
	TargetChannel       *graph.Channel
	Candidates          *deque.Deque[*graph.Channel]
	AmountRebalanced    uint64
	InFlightAmount      uint64
	AmountLock          *sync.Mutex
	QueueLock           *sync.Mutex
	RebalanceResultChan chan *rebalance2.Result
	CandidatesList      []string
	Result              *Result
	amount              uint64
	maxPPM              uint64
	splits              int
	splitAmount         uint64
	minSplit            uint64 // msat: a split whose route was short, with no other route left, sends less over it, down to this
	attempts            int
	maxNodeFails        int // see Rebalance.MaxNodeFails
	// maxFailStreak: after this many failed payments in a row, across
	// splits, with no split succeeding in between, no more splits are fired
	// (0: DEFAULT_MAX_FAIL_STREAK; below 0: never). failStreak counts them.
	maxFailStreak int
	failStreak    int
	streakStopped bool
	// halt is read by the splits in flight before each payment: set when the
	// run stops firing splits, it ends them too
	halt atomic.Bool
	// riskPPM: see Rebalance.RiskPPM
	riskPPM int
	// movedMsat is what the successful splits delivered, for Result.AvgPPM
	movedMsat uint64
	// failedAt counts, per node, the payments of every split it failed, for
	// Result.WorstNodes
	failedAt map[string]int
	// gone says, per candidate id, why it last left the queue with no split
	// in flight: skipped (why it could not be used), or how its last split
	// failed (goneFailed, goneRefused); for Result.Stopped when the run runs
	// out of candidates
	gone map[string]string
	// heldByStop: the last time the run could fire a split, circular-stop
	// held it back
	heldByStop bool
	// sent counts the payments of every split as they are sent, those in
	// flight included (Rebalance.Sent)
	sent atomic.Int64
	// progressEvery is how often a run in progress logs how it is going
	// (0: PROGRESS_EVERY)
	progressEvery time.Duration
	// maxTime: once the run has taken this long, it stops as for
	// maxFailStreak (0: no limit); timeStopped: it has
	maxTime     time.Duration
	timeStopped bool
	// firstStop is the first reason the run stopped firing splits
	// (noteStop), circular-stop aside
	firstStop string
	// maxFeeMsat: the run pays at most this in fees (0: no budget); a split
	// is fired only if what was paid, plus the most the splits in flight can
	// still cost (feeReserved), plus the most it can cost, fits. feeStopped:
	// with nothing in flight, the next split did not fit.
	maxFeeMsat  uint64
	feeReserved uint64
	feeStopped  bool
	// feeRatio (0: off) and earnSince: see setFeeRatio and splitEconomics;
	// earnings caches what each filled channel earns, for the run; forwards
	// reads it (Node.Earned; tests replace it)
	feeRatio  float64
	earnSince time.Time
	earnings  map[string]earning
	// feeratioSkipped: the candidates notWorth left out, by id
	feeratioSkipped map[string]bool
	forwards        func(scid string, since time.Time) (uint64, uint64, error)
	maxHops         int
	splitsInFlight  int
	// routes holds, for each candidate's short channel id, the channel ids of
	// the last route that worked for it: its next split tries that route
	// before searching.
	routes map[string][]string
	// candidateSide is the side of the route our candidates are on: the out
	// channel for circular-pull, the in channel for circular-push
	candidateSide rebalance2.Side
	// launched holds the candidates fired, by id, and retried those given
	// another try after a stale policy was read again
	launched map[string]*graph.Channel
	retried  map[string]bool
	// targetCap, if not 0, is how many splits the target channel takes at
	// once, learned when it refused one. capSuccesses counts the splits that
	// succeeded since it last changed, and capSetAt is the number of splits
	// fired by then. probing says it grew and the growth is not judged yet;
	// probeSeq is the number of the split that judges it, once fired.
	// capBackoff multiplies the successes needed before it grows (0 counts
	// as 1).
	targetCap    int
	capSuccesses int
	capSetAt     int
	probing      bool
	probeSeq     int
	capBackoff   int
	// fireSeq counts the splits fired, and firedAt holds, by candidate, the
	// number of the split in flight for it
	fireSeq int
	firedAt map[string]int
	// busyRefusals counts, by candidate, the busy refusals by the target its
	// limit does not explain
	busyRefusals map[string]int
	// targetRechecked: the target was read again after refusing with nothing
	// in flight, and nothing succeeded since; refusedAlone: the candidate it
	// refused alone after that; targetStopped: it takes no more
	targetRechecked bool
	refusedAlone    string
	targetStopped   bool
	// refresh reads our channels with peers again; tests replace
	// Node.RefreshPeerChannels with it
	refresh func(peerIds ...string) error
	// retryEvery (slow mode; 0: off): when a round falls short, the run
	// waits this long and fires another, until its target, maxTime, its fee
	// budget or circular-stop. rounds counts them. refind finds the
	// candidates again for a new round (FindCandidates; tests replace it),
	// skipping excludePeer, the target's peer.
	retryEvery  time.Duration
	rounds      int
	refind      func() error
	excludePeer string
	// Stepping (stepPPM, 0: off): after a round that moved nothing, the
	// next probes stepPPM higher (up to capPPM) with probeMsat (0: 20% of
	// what is left); after a probe that moved something, the rest goes at
	// the highest rate it paid plus half a step. roundGoal (0: amount) is
	// what this round fires up to, as an AmountRebalanced level; stepProbe
	// says it is a probe; roundStartMoved/Fees and roundMaxPaid are what the
	// round moved and paid; history the rounds so far.
	stepPPM         uint64
	capPPM          uint64
	probeMsat       uint64
	roundGoalMsat   uint64
	stepProbe       bool
	roundStartMoved uint64
	roundStartFees  uint64
	roundMaxPaid    uint64
	history         []*RoundInfo
	// pay, when set, sends every split's payments instead of lightningd
	// (tests)
	pay func(route *graph.Route) (*graph.PrettyRoute, error)
	// roundTopLimit is the highest limit a split of this round had (below
	// maxPPM when a fee ratio held them all lower); roundMost, with a fee
	// ratio, the most any of them could pay at any maxppm (economics.most):
	// stepping goes no higher
	roundTopLimit uint64
	roundMost     uint64
	// roundLeftOut: a candidate was left out for its peer's fee
	// (circular-push): roundMost says nothing of what it could pay
	roundLeftOut bool
	// maxIdleRounds (0: off): this many rounds in a row that moved nothing
	// at the most the run can pay, held back by the price, end the run;
	// idleRounds counts them; roundCheapest is the cheapest route over its
	// limit a split of this round found
	maxIdleRounds int
	idleRounds    int
	// probeFailStreak (0: none): a probe round's fail streak limit, when
	// lower than the run's
	probeFailStreak int
	roundCheapest   uint64
	// roundPriced: something in this round shows its maxppm held it back
	// (priceHeld; in circular-push, a candidate left out for its peer's
	// fee): only then does a round that moved nothing step the price up
	roundPriced bool
	// probeOnly: the run pays nothing (see setProbeOnly); probe, when set,
	// sends every split's probes instead of lightningd (tests)
	probeOnly bool
	probe     func(route *graph.Route) error
	// probeProven holds the channels (not our own) of the routes a
	// probe-only run counted, and probeCarried what each candidate's routes
	// carried (msat)
	probeProven  map[string]bool
	probeCarried map[string]uint64
	// callAvoid is the call's own avoid list (keys as node.AvoidKey); the
	// splits share runFailures, which drops a node for the rest of the
	// round after maxRunNodeFails failures (droppedBefore: earlier rounds')
	callAvoid       []string
	maxRunNodeFails int
	runFailures     *rebalance2.RunFailures
	droppedBefore   []rebalance2.DroppedNode
	// softAvoid: what the run's routes leave out at first (softavoid,
	// softavoidscore), shared by its splits; softScores: the memory scores
	// that put nodes on it
	softAvoid  *rebalance2.SoftAvoid
	softScores map[string]float64
	// Two passes (see twopass.go). firstAttempts (0: one pass) is how many
	// payments a candidate's first visit makes. For the round: pool holds
	// the candidates waiting for their second visit, secondPass those that
	// had it, secondFired those fired for it, order when each was first
	// fired, carried those whose routes carried something, and pendingFail
	// those whose failed first visit is not recorded yet. For the run: tried
	// holds the candidates fired, and secondVisits counts the second visits.
	firstAttempts int
	pool          []*pooled
	secondPass    map[string]bool
	secondFired   map[string]bool
	order         map[string]int
	carried       map[string]bool
	pendingFail   map[string]bool
	tried         map[string]bool
	secondVisits  int
	RebalanceMethods
}

func (r *AbstractRebalance) Init(amount, maxppm, splitamount, minsplit uint64, splits, attempts, maxhops int) {
	r.Node = node.GetNode()
	r.AmountLock = &sync.Mutex{}
	r.QueueLock = &sync.Mutex{}
	r.TotalAttempts = 0
	r.Node.Logf(glightning.Debug, "%+v", r)
	r.amount = amount
	r.maxPPM = maxppm
	r.splitAmount = splitamount
	r.minSplit = minsplit
	r.splits = splits
	r.routes = make(map[string][]string)
	r.launched = make(map[string]*graph.Channel)
	r.retried = make(map[string]bool)
	r.attempts = attempts
	r.maxHops = maxhops
	r.setGenericDefaults()
	// a negative splits (refused by validateGenericParameters after this)
	// must not panic here: glightning has no recover, the plugin would exit
	capacity := r.splits
	if capacity < 1 {
		capacity = 1
	}
	r.RebalanceResultChan = make(chan *rebalance2.Result, capacity)
	r.Node.Logln(glightning.Debug, "AbstractRebalance initialized")
}

// launch runs one split of amount (msat) from out to in, through candidate,
// one of the two, and sends its result on RebalanceResultChan.
func (r *AbstractRebalance) launch(out, in, candidate *graph.Channel, amount uint64) {
	key := candidate.ShortChannelId
	r.candidateSide = rebalance2.SideIn
	if candidate == out {
		r.candidateSide = rebalance2.SideOut
	}
	r.launched[candidateId(candidate)] = candidate
	// our channels, as last read from lightningd: their fees may have changed
	// since the run started
	if fresh, err := r.Node.Graph.GetChannel(candidateId(out)); err == nil {
		out = fresh
	}
	if fresh, err := r.Node.Graph.GetChannel(candidateId(in)); err == nil {
		in = fresh
	}
	rebalance := r.newSplit(out, in, candidate, amount)
	r.Node.Logln(glightning.Debug, "Firing candidate: ", key, " for ", amount/1000, " sats, attempts: ", rebalance.Attempts, ", maxppm: ", rebalance.MaxPPM)

	go func() {
		result := rebalance2.NewResult("failure", amount/1000, out.Destination, in.Source)
		defer func() {
			if rec := recover(); rec != nil {
				r.Node.Logf(glightning.Unusual, "panic in rebalance goroutine: %v", rec)
			}
			result.Requested = amount
			result.Candidate = candidateId(candidate)
			r.RebalanceResultChan <- result
		}()
		result = rebalance.Run()
	}()
}

// newSplit is the rebalance of a split of amount from out to in, over
// candidate: with the run's settings, and with a fee ratio, the most the
// candidate's economics allow.
func (r *AbstractRebalance) newSplit(out, in, candidate *graph.Channel, amount uint64) *rebalance2.Rebalance {
	e := r.splitEconomics(candidate)
	limit := e.limit
	if limit > r.roundTopLimit {
		r.roundTopLimit = limit
	}
	if e.most > r.roundMost {
		r.roundMost = e.most
	}
	rebalance := rebalance2.NewRebalance(out, in, amount, limit, r.splitAttempts(candidate), r.maxHops)
	if r.feeRatio > 0 && limit < r.maxPPM {
		rebalance.RunMaxPPM = r.maxPPM
		rebalance.LimitWhy = e.why(r.feeRatio)
	}
	rebalance.Node = r.Node
	rebalance.MaxNodeFails = r.maxNodeFails
	rebalance.RiskPPM = r.riskPPM
	rebalance.Halt = &r.halt
	rebalance.Sent = &r.sent
	rebalance.MinAmount = r.minSplit
	if rebalance.MinAmount > amount {
		rebalance.MinAmount = amount
	}
	rebalance.Route = r.routes[candidate.ShortChannelId]
	rebalance.Exclude = r.splitExclude()
	rebalance.RunFailures = r.runFailures
	rebalance.Soft = r.softAvoid
	if r.probeOnly {
		rebalance.ProbeOnly, rebalance.ProbeWant = true, r.probeWant(candidate)
	} else if rebalance.Route == nil {
		// what a probe-only run found between these two channels, once
		rebalance.Route = r.Node.ProvenRoute(out.ShortChannelId, in.ShortChannelId, true)
	}
	if r.pay != nil {
		rebalance.SetPay(r.pay)
	}
	if r.probe != nil {
		rebalance.SetProbe(r.probe)
	}
	return rebalance
}

// candidateId is the id ("scid/direction") of a candidate channel.
func candidateId(c *graph.Channel) string {
	return c.ShortChannelId + "/" + util.GetDirection(c.Source, c.Destination)
}
