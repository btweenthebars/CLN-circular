package parallel

import (
	"circular/graph"
	"circular/node"
	rebalance2 "circular/rebalance"
	"circular/util"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/elementsproject/glightning/glightning"

	"github.com/elementsproject/glightning/jrpc2"
)

// RebalanceQuote is circular-quote: it takes the parameters of
// circular-pull (inscid), circular-push (outscid) or circular (both), and
// says what a run would try first, without paying anything.
type RebalanceQuote struct {
	InScid             string     `json:"inscid,omitempty"`
	OutScid            string     `json:"outscid,omitempty"`
	OutList            []string   `json:"outlist,omitempty"`
	InList             []string   `json:"inlist,omitempty"`
	MaxOutPPM          uint64     `json:"maxoutppm,omitempty"`
	MinOutPPM          uint64     `json:"minoutppm,omitempty"`
	Amount             uint64     `json:"amount,omitempty"`
	MaxPPM             uint64     `json:"maxppm,omitempty"`
	Splits             int        `json:"splits,omitempty"`
	SplitAmount        uint64     `json:"splitamount,omitempty"`
	MinSplit           uint64     `json:"minsplit,omitempty"`
	DepleteUpToPercent float64    `json:"depleteuptopercent,omitempty"`
	DepleteUpToAmount  uint64     `json:"depleteuptoamount,omitempty"`
	FillUpToPercent    float64    `json:"filluptopercent,omitempty"`
	FillUpToAmount     uint64     `json:"filluptoamount,omitempty"`
	Attempts           int        `json:"attempts,omitempty"`
	MaxHops            int        `json:"maxhops,omitempty"`
	MaxNodeFails       int        `json:"maxnodefails,omitempty"`
	MaxFailStreak      util.Int   `json:"maxfailstreak,omitempty"` // accepted, so a run's call can be quoted; no payment is made
	RiskPPM            util.Int   `json:"riskppm,omitempty"`
	MaxTime            util.Int   `json:"maxtime,omitempty"` // accepted, like maxfailstreak
	MaxFee             util.Int   `json:"maxfee,omitempty"`  // accepted, like maxfailstreak
	FeeRatio           util.Float `json:"feeratio,omitempty"`
	RetryEvery         int        `json:"retryevery,omitempty"`      // accepted, like maxfailstreak
	StepPPM            int        `json:"stepppm,omitempty"`         // accepted, like maxfailstreak
	CapPPM             int        `json:"capppm,omitempty"`          // accepted, like maxfailstreak
	Probe              int        `json:"probe,omitempty"`           // accepted, like maxfailstreak
	MaxIdleRounds      util.Int   `json:"maxidlerounds,omitempty"`   // accepted, like maxfailstreak
	ProbeFailStreak    util.Int   `json:"probefailstreak,omitempty"` // accepted, like maxfailstreak
	// Measure probes the candidates' routes (payments nobody can settle:
	// nothing is paid) for what they carry now, instead of guessing
	Measure bool `json:"measure,omitempty"`
	// MeasureProbes and MeasureTime (seconds) raise or lower what a measure
	// may spend (default MEASURE_MAX_PROBES and MEASURE_MAX_TIME); either
	// one turns measure on
	MeasureProbes int `json:"measureprobes,omitempty"`
	MeasureTime   int `json:"measuretime,omitempty"`
	// ProbeOnly is accepted, so a probe-only run's call can be quoted: the
	// quote itself probes nothing for it
	ProbeOnly bool `json:"probeonly,omitempty"`
	// Avoid: as circular-pull's; MaxRunNodeFails is accepted (a quote fails
	// no payment)
	Avoid           util.Keys `json:"avoid,omitempty"`
	MaxRunNodeFails util.Int  `json:"maxrunnodefails,omitempty"`
	// SoftAvoid, SoftAvoidScore: as circular-pull's; the routes quoted leave
	// them out unless no route is found without them (through_soft_avoided).
	// SoftAvoidStreak is accepted (a quote fails no payments).
	SoftAvoid       util.Keys  `json:"softavoid,omitempty"`
	SoftAvoidScore  util.Float `json:"softavoidscore,omitempty"`
	SoftAvoidStreak util.Int   `json:"softavoidstreak,omitempty"`
	// FirstAttempts is accepted, like maxfailstreak
	FirstAttempts util.Int `json:"firstattempts,omitempty"`
}

const (
	MEASURE_PROBES_LIMIT = 1000 // the most measureprobes may ask for
	MEASURE_TIME_LIMIT   = 1800 // the most measuretime may ask for, in seconds
)

// measureLimits checks measureprobes and measuretime, and says whether to
// measure: measure=true, or either of them given.
func (q *RebalanceQuote) measureLimits() (bool, int, time.Duration, error) {
	if q.MeasureProbes < 0 || q.MeasureProbes > MEASURE_PROBES_LIMIT {
		return false, 0, 0, fmt.Errorf("measureprobes must be between 1 and %d", MEASURE_PROBES_LIMIT)
	}
	if q.MeasureTime < 0 || q.MeasureTime > MEASURE_TIME_LIMIT {
		return false, 0, 0, fmt.Errorf("measuretime must be between 1 and %d seconds", MEASURE_TIME_LIMIT)
	}
	on := q.Measure || q.MeasureProbes > 0 || q.MeasureTime > 0
	return on, q.MeasureProbes, time.Duration(q.MeasureTime) * time.Second, nil
}

func (q *RebalanceQuote) Name() string {
	return "circular-quote"
}

func (q *RebalanceQuote) New() interface{} {
	return &RebalanceQuote{}
}

func (q *RebalanceQuote) Call() (res jrpc2.Result, err error) {
	defer util.Recover("RebalanceQuote", &err)
	started := time.Now()
	if _, _, _, err := q.measureLimits(); err != nil {
		return nil, err
	}
	measured := func(result *Quote, amount uint64, n *node.Node) { q.measured(result, amount, n, started) }
	switch {
	case q.InScid != "" && q.OutScid != "":
		result, err := q.quotePair(node.GetNode())
		if err == nil {
			measured(result, 0, node.GetNode())
		}
		return result, err
	case q.InScid != "":
		pull := q.pull()
		if err := pull.prepare(); err != nil {
			return nil, err
		}
		result := pull.quote("pull", true)
		measured(result, pull.amount, pull.Node)
		return result, nil
	case q.OutScid != "":
		push := q.push()
		if err := push.prepare(); err != nil {
			return nil, err
		}
		result := push.quote("push", false)
		measured(result, push.amount, push.Node)
		return result, nil
	}
	return nil, util.ErrNoRequiredParameter
}

// measured measures result's routes when asked (measure, measureprobes or
// measuretime), within what measureprobes and measuretime allow.
func (q *RebalanceQuote) measured(result *Quote, amount uint64, n *node.Node, started time.Time) {
	if on, probes, limit, err := q.measureLimits(); on && err == nil {
		result.maxProbes, result.maxTime = probes, limit
		result.measure(amount, n, started)
	}
}

// pull is the circular-pull the quote is of.
func (q *RebalanceQuote) pull() *RebalancePull {
	return &RebalancePull{InScid: q.InScid, OutList: q.OutList, MaxOutPPM: q.MaxOutPPM, Amount: q.Amount,
		MaxPPM: q.MaxPPM, Splits: q.Splits, SplitAmount: q.SplitAmount, MinSplit: q.MinSplit,
		DepleteUpToPercent: q.DepleteUpToPercent, DepleteUpToAmount: q.DepleteUpToAmount,
		Attempts: q.Attempts, MaxHops: q.MaxHops, MaxNodeFails: q.MaxNodeFails, RiskPPM: q.RiskPPM, FeeRatio: q.FeeRatio,
		Avoid: q.Avoid, MaxRunNodeFails: q.MaxRunNodeFails,
		SoftAvoid: q.SoftAvoid, SoftAvoidScore: q.SoftAvoidScore, SoftAvoidStreak: q.SoftAvoidStreak,
		FirstAttempts: q.FirstAttempts}
}

// push is the circular-push the quote is of.
func (q *RebalanceQuote) push() *RebalancePush {
	return &RebalancePush{OutScid: q.OutScid, InList: q.InList, MinOutPPM: q.MinOutPPM, Amount: q.Amount,
		MaxPPM: q.MaxPPM, Splits: q.Splits, SplitAmount: q.SplitAmount, MinSplit: q.MinSplit,
		FillUpToPercent: q.FillUpToPercent, FillUpToAmount: q.FillUpToAmount,
		Attempts: q.Attempts, MaxHops: q.MaxHops, MaxNodeFails: q.MaxNodeFails, RiskPPM: q.RiskPPM, FeeRatio: q.FeeRatio,
		Avoid: q.Avoid, MaxRunNodeFails: q.MaxRunNodeFails,
		SoftAvoid: q.SoftAvoid, SoftAvoidScore: q.SoftAvoidScore, SoftAvoidStreak: q.SoftAvoidStreak,
		FirstAttempts: q.FirstAttempts}
}

// quotePair quotes one rebalance from OutScid to InScid, as circular would
// send it: amount is the payment.
func (q *RebalanceQuote) quotePair(n *node.Node) (*Quote, error) {
	if q.OutScid == q.InScid {
		return nil, util.ErrSameScid
	}
	amount := util.Msat(q.Amount)
	if amount == 0 {
		amount = rebalance2.DEFAULT_AMOUNT
	}
	if err := util.CheckAmount("amount", amount); err != nil {
		return nil, err
	}
	if err := rebalance2.CheckMaxHops(q.MaxHops); err != nil { // like pull, push and circular
		return nil, err
	}
	out, err := n.GetOutgoingChannelFromScid(q.OutScid)
	if err != nil {
		return nil, err
	}
	in, err := n.GetIncomingChannelFromScid(q.InScid)
	if err != nil {
		return nil, err
	}
	maxPPM, maxHops := q.MaxPPM, q.MaxHops
	if maxPPM == 0 {
		maxPPM = rebalance2.DEFAULT_MAXPPM
	}
	if maxHops <= 0 {
		maxHops = rebalance2.OrDefault(n.GetDefaults().MaxHops, rebalance2.DEFAULT_MAXHOPS)
	}
	result := &Quote{Mode: "pair", Target: q.InScid, TargetPeer: n.Graph.GetAlias(in.Source),
		Amount: amount / 1000, MaxPPM: maxPPM}
	if err := n.AvoidListError(); err != nil {
		return nil, err
	}
	var avoid []string
	for _, k := range q.Avoid.V {
		key, err := node.AvoidKey(k)
		if err != nil {
			return nil, fmt.Errorf("avoid: %w", err)
		}
		avoid = append(avoid, key)
	}
	if err := avoidsEnd(avoid, n.Id, out, in); err != nil {
		return nil, err
	}
	soft, softScores, err := softAvoidOf(n, q.SoftAvoid.V, q.SoftAvoidScore.V, int(q.SoftAvoidStreak))
	if err != nil {
		return nil, err
	}
	rebalance := rebalance2.NewRebalance(out, in, amount, maxPPM, q.Attempts, maxHops)
	rebalance.Node = n
	rebalance.RiskPPM = int(q.RiskPPM)
	rebalance.Exclude = node.ExcludeKeys(avoid)
	rebalance.Soft = soft
	result.add(quoteCandidate(n.Graph, n.Graph.NodeScoresNow(), out, out.Destination, rebalance), rebalance)
	result.summarize()
	result.SoftAvoid = softReport(n, soft, softScores)
	return result, nil
}

// Quote is what circular-quote returns: for each candidate, in the order a
// run would try them, the route its first payment would take, or why it would
// not be sent.
type Quote struct {
	Mode       string            `json:"mode"`        // pull, push or pair
	Target     string            `json:"target"`      // the target channel
	TargetPeer string            `json:"target_peer"` // its peer's alias
	Amount     uint64            `json:"amount"`      // sats per payment
	MaxPPM     uint64            `json:"maxppm"`
	Summary    string            `json:"summary"`
	Candidates []*QuoteCandidate `json:"candidates"`
	// Whole is the run's whole amount against the candidates' routes and room
	// (pull and push only)
	Whole *WholeQuote `json:"whole,omitempty"`
	// NotMeasured says why measure=true measured nothing (a run is going)
	NotMeasured string `json:"not_measured,omitempty"`
	// SoftAvoid is what the routes quoted left out at first (softavoid,
	// softavoidscore), and how many needed it
	SoftAvoid *rebalance2.SoftAvoidReport `json:"soft_avoid,omitempty"`
	// what a measure may spend (measureprobes, measuretime); 0: the defaults
	maxProbes int
	maxTime   time.Duration

	// rebalances are the candidates' first payments, as quoted (nil for one
	// skipped), for measure
	rebalances []*rebalance2.Rebalance
}

// WholeQuote is what the routed candidates could move of a run's whole
// amount: cheapest route first, each up to the room its channel has (what a
// run may drain or fill), until the amount. A route's liquidity beyond the
// first split is not known: an upper bound at those prices, not a promise.
type WholeQuote struct {
	Amount     uint64 `json:"amount"`     // sats the run asks for
	Covered    uint64 `json:"covered"`    // sats the routed candidates have room for, up to amount
	Candidates int    `json:"candidates"` // how many of them it takes
	MinPPM     uint64 `json:"min_ppm"`    // the cheapest route used
	TopPPM     uint64 `json:"top_ppm"`    // the dearest route needed
	AvgPPM     uint64 `json:"avg_ppm"`    // weighted by what each would move
	FeeSat     uint64 `json:"fee_sat"`    // what that would cost
	Verdict    string `json:"verdict"`
	// Measured: the routes were probed (measure=true), and the figures are
	// what they carried, not their room; Probes counts the probes
	Measured bool `json:"measured,omitempty"`
	Probes   int  `json:"probes,omitempty"`
}

// wholeQuote fills the amount (msat) from the routed candidates, cheapest
// first, each up to its room.
func wholeQuote(amount uint64, candidates []*QuoteCandidate) *WholeQuote {
	routed := []*QuoteCandidate{}
	for _, c := range candidates {
		if c.Skipped == "" && c.Error == "" && c.PPM != nil && c.RoomSat > 0 {
			routed = append(routed, c)
		}
	}
	sort.SliceStable(routed, func(i, j int) bool { return *routed[i].PPM < *routed[j].PPM })
	w := &WholeQuote{Amount: amount / 1000}
	left, feePPMMsat := amount, uint64(0) // msat x ppm: the fee is this / 1e6 msat
	for _, c := range routed {
		if left == 0 {
			break
		}
		take := util.Min(left, c.RoomSat*1000)
		left -= take
		feePPMMsat += take * *c.PPM
		if w.Candidates == 0 {
			w.MinPPM = *c.PPM
		}
		w.Candidates++
		w.TopPPM = *c.PPM
	}
	moved := amount - left
	w.Covered, w.FeeSat = moved/1000, (feePPMMsat+500_000_000)/1_000_000_000
	if moved > 0 {
		w.AvgPPM = (feePPMMsat + moved/2) / moved // rounded: never below the cheapest route
	}
	switch {
	case moved == 0:
		w.Verdict = "no candidate has a route within maxppm and room to give"
	case left == 0:
		w.Verdict = fmt.Sprintf("the whole %d sat: %d candidates, routes %d-%d ppm (avg %d), about %d sat in fees, "+
			"if their routes carry more than the first split", w.Amount, w.Candidates, w.MinPPM, w.TopPPM, w.AvgPPM, w.FeeSat)
	default:
		w.Verdict = fmt.Sprintf("only %d of %d sat: the candidates with a route within maxppm have no more room "+
			"(%d candidates, routes %d-%d ppm)", w.Covered, w.Amount, w.Candidates, w.MinPPM, w.TopPPM)
	}
	return w
}

// QuoteCandidate is one candidate channel's quote. Estimate is a rough
// chance that the route can carry the payment (see graph.Graph.Estimate),
// counting GuessedHops hops whose liquidity no payment has told us about.
type QuoteCandidate struct {
	Scid        string   `json:"scid"`
	Alias       string   `json:"alias"`
	NodeId      string   `json:"node_id"`
	PPM         *uint64  `json:"ppm,omitempty"`
	FeeMsat     *uint64  `json:"fee_msat,omitempty"`
	Hops        int      `json:"hops,omitempty"`
	Path        []string `json:"path,omitempty"` // from our out-peer to our in-peer
	Estimate    *float64 `json:"estimate,omitempty"`
	GuessedHops *int     `json:"guessed_hops,omitempty"`
	CheapestPPM uint64   `json:"cheapest_ppm,omitempty"` // when every route costs more than maxppm
	// RoomSat is how much a run may drain (pull) or fill (push) through its
	// channel, by its balance and the run's deplete / fill limits
	RoomSat uint64 `json:"room_sat,omitempty"`
	// with feeratio: the most its splits may pay (ppm), and why
	MaxPPM    *uint64 `json:"maxppm,omitempty"`
	Economics string  `json:"economics,omitempty"`
	Error     string  `json:"error,omitempty"`   // why its first payment would not be sent
	Skipped   string  `json:"skipped,omitempty"` // why a run would not use it
	// Remembered lists the nodes on its route remembered for failing
	// payments (circular-node-memory), with what each adds to it
	Remembered []RememberedHop `json:"remembered,omitempty"`
	// Measured is what probes found its routes carry now (measure=true)
	Measured *MeasuredRoute `json:"measured,omitempty"`
	// ThroughSoftAvoided: no route was found without the soft-avoided nodes,
	// so its route goes through them
	ThroughSoftAvoided bool `json:"through_soft_avoided,omitempty"`
}

// MeasuredRoute is what probes found a candidate's routes carry now.
type MeasuredRoute struct {
	CarriedSat uint64   `json:"carried_sat"`    // the most one route carried, in whole splits
	PPM        *uint64  `json:"ppm,omitempty"`  // that route's fee for a split
	Hops       int      `json:"hops,omitempty"` // and its length
	Path       []string `json:"path,omitempty"` // from our out-peer to our in-peer
	Probes     int      `json:"probes"`
	Error      string   `json:"error,omitempty"` // why no route carried a split, or measuring stopped
}

// RememberedHop is a node on a quoted route remembered for failing
// payments: its score, and what it adds to the route in the search, in ppm
// of the amount (0 with routes chosen by fees alone).
type RememberedHop struct {
	NodeId     string  `json:"node_id"`
	Alias      string  `json:"alias"`
	Score      float64 `json:"score"`
	PenaltyPPM uint64  `json:"penalty_ppm"`
}

// rememberedOn lists the nodes of route that the search charges for their
// remembered failures: those forwarding over its channels between our out
// channel and our in channel.
func rememberedOn(g *graph.Graph, scores map[string]graph.NodeScore, route *graph.Route, riskPPM uint64) []RememberedHop {
	if len(scores) == 0 {
		return nil
	}
	var out []RememberedHop
	for i := 1; i < len(route.Hops)-1; i++ {
		id := route.Hops[i].Source
		if s, ok := scores[id]; ok {
			out = append(out, RememberedHop{NodeId: id, Alias: g.GetAlias(id), Score: math.Round(s.Score*10) / 10,
				PenaltyPPM: graph.NodePenaltyPPM(s.Score, riskPPM)})
		}
	}
	return out
}

// quote quotes the candidates found by prepare, in the order a run tries
// them; pull says whether they are out channels (circular-pull) or in
// channels (circular-push).
func (r *AbstractRebalance) quote(mode string, pull bool) *Quote {
	targetPeer := r.TargetChannel.Destination
	if pull {
		targetPeer = r.TargetChannel.Source
	}
	result := &Quote{Mode: mode, Target: r.TargetChannel.ShortChannelId, TargetPeer: r.Node.Graph.GetAlias(targetPeer),
		Amount: r.splitAmount / 1000, MaxPPM: r.maxPPM}
	scores := r.Node.Graph.NodeScoresNow() // once, read only: a quote changes nothing
	r.QueueLock.Lock()
	candidates := make([]*graph.Channel, r.Candidates.Len())
	for i := range candidates {
		candidates[i] = r.Candidates.At(i)
	}
	r.QueueLock.Unlock()

	for _, candidate := range candidates {
		peer := candidate.Source
		out, in := r.TargetChannel, candidate
		if pull {
			peer = candidate.Destination
			out, in = candidate, r.TargetChannel
		}
		peerChannel, err := r.Node.GetPeerChannelFromGraphChannel(candidate)
		if why := r.avoided(candidate); err == nil && why != "" {
			err = errors.New(why)
		}
		if err == nil {
			err = r.CanUseChannel(peerChannel)
		}
		if err != nil {
			result.add(&QuoteCandidate{Scid: candidate.ShortChannelId, Alias: r.Node.Graph.GetAlias(peer),
				NodeId: peer, Skipped: err.Error()})
			continue
		}
		// our channels, as last read from lightningd, as a run would take them
		if fresh, err := r.Node.Graph.GetChannel(candidateId(out)); err == nil {
			out = fresh
		}
		if fresh, err := r.Node.Graph.GetChannel(candidateId(in)); err == nil {
			in = fresh
		}
		e, why := r.notWorth(candidate)
		if why != "" {
			result.add(&QuoteCandidate{Scid: candidate.ShortChannelId, Alias: r.Node.Graph.GetAlias(peer),
				NodeId: peer, Skipped: fmt.Sprintf("%s %g: %s", notWorthIt, r.feeRatio, why)})
			continue
		}
		rebalance := rebalance2.NewRebalance(out, in, r.splitAmount, e.limit, r.attempts, r.maxHops)
		rebalance.Node = r.Node
		rebalance.RiskPPM = r.riskPPM
		rebalance.Exclude = r.splitExclude()
		rebalance.Soft = r.softAvoid
		c := quoteCandidate(r.Node.Graph, scores, candidate, peer, rebalance)
		result.rebalances = append(result.rebalances, rebalance)
		if m, ok := r.RebalanceMethods.(interface {
			room(*glightning.PeerChannel) uint64
		}); ok {
			c.RoomSat = m.room(peerChannel) / 1000
		}
		if r.feeRatio > 0 {
			limit := e.limit
			c.MaxPPM, c.Economics = &limit, e.String()
		}
		result.Candidates = append(result.Candidates, c)
	}
	result.summarize()
	result.SoftAvoid = softReport(r.Node, r.softAvoid, r.softScores)
	result.Whole = wholeQuote(r.amount, result.Candidates)
	return result
}

// quoteCandidate quotes rebalance's first payment, for candidate, whose
// peer is peer.
func quoteCandidate(g *graph.Graph, scores map[string]graph.NodeScore, candidate *graph.Channel, peer string,
	rebalance *rebalance2.Rebalance) *QuoteCandidate {
	c := &QuoteCandidate{Scid: candidate.ShortChannelId, Alias: g.GetAlias(peer), NodeId: peer}
	route, err := rebalance.Quote()
	c.ThroughSoftAvoided = route != nil && rebalance.SoftFellBack
	if route != nil {
		ppm, fee := route.FeePPM(), route.Fee()
		c.PPM, c.FeeMsat, c.Hops = &ppm, &fee, len(route.Hops)
		for _, hop := range route.Hops[1:] {
			c.Path = append(c.Path, g.GetAlias(hop.Source))
		}
		chance, guessed := g.Estimate(route)
		chance = math.Round(chance*100) / 100
		c.Estimate, c.GuessedHops = &chance, &guessed
		c.Remembered = rememberedOn(g, scores, route, rebalance.RiskRate())
	}
	if err != nil {
		c.Error = err.Error()
		var tooExpensive util.ErrRouteTooExpensive
		if errors.As(err, &tooExpensive) {
			c.CheapestPPM = tooExpensive.FeePPM
		}
	}
	return c
}

// add adds a candidate, with its first payment as quoted (rebalance), if any.
func (q *Quote) add(c *QuoteCandidate, rebalance ...*rebalance2.Rebalance) {
	q.Candidates = append(q.Candidates, c)
	if len(rebalance) > 0 {
		q.rebalances = append(q.rebalances, rebalance[0])
	} else {
		q.rebalances = append(q.rebalances, nil)
	}
}

// summarize says in one line how many candidates would send a payment, at
// what cost, and why the others would not.
func (q *Quote) summarize() {
	var routed, failed, skipped, remembered int
	var cheapest, cheapestAbove uint64
	for _, c := range q.Candidates {
		switch {
		case c.Skipped != "":
			skipped++
		case c.Error == "" && c.PPM != nil:
			routed++
			if len(c.Remembered) > 0 {
				remembered++
			}
			if routed == 1 || *c.PPM < cheapest {
				cheapest = *c.PPM
			}
		default:
			failed++
			if c.CheapestPPM != 0 && (cheapestAbove == 0 || c.CheapestPPM < cheapestAbove) {
				cheapestAbove = c.CheapestPPM
			}
		}
	}
	parts := []string{fmt.Sprintf("%d of %d candidates have a route within %d ppm", routed, len(q.Candidates), q.MaxPPM)}
	if routed > 0 {
		parts[0] += fmt.Sprintf(" (cheapest %d ppm)", cheapest)
	}
	if remembered > 0 {
		parts[0] += fmt.Sprintf(", %d of them through nodes remembered for failing payments", remembered)
	}
	if failed > 0 {
		part := fmt.Sprintf("%d would fail", failed)
		if cheapestAbove > 0 {
			part += fmt.Sprintf(" (the cheapest route above maxppm is %d ppm)", cheapestAbove)
		}
		parts = append(parts, part)
	}
	if skipped > 0 {
		parts = append(parts, fmt.Sprintf("%d skipped", skipped))
	}
	q.Summary = strings.Join(parts, "; ")
}
