package parallel

import (
	"circular/graph"
	"circular/node"
	"circular/rebalance"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/elementsproject/glightning/glightning"
	"github.com/elementsproject/glightning/jrpc2"
	"github.com/gammazero/deque"
	"github.com/stretchr/testify/assert"
)

// visitOutcome is how a split over a candidate ends: success delivers the
// split, otherwise it fails where side says (SideRoute if unset; none: on
// neither side, as a timeout), having run out of attempts or not, with
// hopsLeft; halted: the run's stop ended it. Its result comes after delay.
type visitOutcome struct {
	success       bool
	outOfAttempts bool
	hopsLeft      int
	side          rebalance.Side
	none, halted  bool
	delay         time.Duration
}

// passSplits fires splits whose outcome, for the n-th split (from 1) over
// the candidate numbered c (from 1), is outcome(c, n); a failed one made all
// the attempts it was given. fired lists each split as "c:attempts".
type passSplits struct {
	*fakeSplits
	outcome func(c, n int) visitOutcome
	lock    sync.Mutex
	fired   []string
	splitN  map[int]int
}

func (p *passSplits) EnqueueCandidate(result *rebalance.Result) {
	p.QueueLock.Lock()
	p.Candidates.PushFront(p.launched[result.Candidate])
	p.QueueLock.Unlock()
}

func (p *passSplits) Fire(candidate *graph.Channel, amount uint64) {
	var c int
	fmt.Sscanf(candidate.ShortChannelId, "%dx", &c)
	attempts := p.splitAttempts(candidate)
	p.lock.Lock()
	p.splitN[c]++
	o := p.outcome(c, p.splitN[c])
	p.fired = append(p.fired, fmt.Sprintf("%d:%d", c, attempts))
	if len(p.fired) >= 1000 {
		p.streakStopped = true // a run that comes back for ever: end it, for the test to say so
	}
	p.lock.Unlock()
	p.launched[candidateId(candidate)] = candidate
	result := rebalance.NewResult("failure", amount/1000, candidate.Destination, "02target")
	if o.success {
		result = rebalance.NewResult("success", amount/1000, candidate.Destination, "02target")
		result.AmountMsat, result.PPM, result.Fee, result.Attempts = amount, 10, amount/100000, 1
		result.Route = &graph.PrettyRoute{Hops: []graph.PrettyRouteHop{{ShortChannelId: candidate.ShortChannelId}}}
	} else {
		result.FailedAt, result.OutOfAttempts, result.HopsLeft = rebalance.SideRoute, o.outOfAttempts, o.hopsLeft
		if o.side != rebalance.SideNone {
			result.FailedAt = o.side
		}
		if o.none || o.halted {
			result.FailedAt, result.Halted = rebalance.SideNone, o.halted
		}
		result.Attempts = uint64(attempts)
	}
	result.Requested, result.Candidate = amount, candidateId(candidate)
	go func() {
		time.Sleep(o.delay)
		p.RebalanceResultChan <- result
	}()
}

// twoPass is a run over candidates numbered 1 to n, one split at a time,
// with attempts and firstattempts.
func twoPass(t *testing.T, n, attempts, first int, outcome func(c, n int) visitOutcome) *passSplits {
	f := splitsOn(t, n, nil)
	f.splits, f.attempts = 1, attempts
	f.setFirstAttempts(first)
	f.maxFailStreak = -1
	p := &passSplits{fakeSplits: f, outcome: outcome, splitN: map[int]int{}}
	f.RebalanceMethods = p
	return p
}

func (p *passSplits) run(t *testing.T) *Result {
	p.FireCandidates()
	result, err := p.WaitForResult()
	assert.NoError(t, err)
	return result.(*Result)
}

// cand is candidate number c
func (p *passSplits) cand(c int) *graph.Channel {
	return p.Node.Graph.Channels[fmt.Sprintf("%dx1x1/0", c)]
}

func (p *passSplits) record(c int) node.CandidateRecord {
	return p.Node.CandidateRecord(candidateId(p.cand(c)))
}

// out of attempts on the first visit, with hopsLeft (0: unknown)
func short(hopsLeft int) visitOutcome { return visitOutcome{outOfAttempts: true, hopsLeft: hopsLeft} }

// Each candidate gets a short first visit, in rank order; then those whose
// attempts ran out come back for the rest, closest first.
func TestEveryCandidateGetsAShortVisitFirst(t *testing.T) {
	p := twoPass(t, 5, 100, 10, func(c, n int) visitOutcome {
		switch {
		case n == 1 && c == 4:
			return visitOutcome{hopsLeft: 2} // no route left: more attempts would not help
		case n == 1:
			return short(map[int]int{1: 3, 2: 2, 3: 0, 5: 1}[c])
		case c == 2 && n == 2:
			return visitOutcome{success: true}
		}
		return visitOutcome{outOfAttempts: true, hopsLeft: 1}
	})
	res := p.run(t)
	assert.Equal(t, []string{"1:10", "2:10", "3:10", "4:10", "5:10", // the first pass, in rank order
		"5:90", "2:90", "2:90", "1:90", "3:90"}, // the closest first, unknown last; 4 had no route left
		p.fired, "a success goes back to the front, with its pass's attempts")
	assert.Equal(t, 5, res.CandidatesTried)
	assert.Equal(t, 4, res.SecondVisits, "2 counts once")
	assert.Equal(t, uint64(100000), res.RebalancedAmount)
	assert.Equal(t, uint64(5*10+4*90+1), res.Attempts, "a success made 1 payment")
	assert.Contains(t, res.Stopped, "no candidates left: 5 failed")

	// as in one pass, where each candidate made all its attempts in one
	// split: a failed split each, and 2's success and failure
	for c, want := range map[int][2]uint64{1: {0, 1}, 2: {1, 1}, 3: {0, 1}, 4: {0, 1}, 5: {0, 1}} {
		got := p.record(c)
		assert.Equal(t, want, [2]uint64{got.Successes, got.Failures}, "candidate %d", c)
	}
}

// A second visit that succeeds settles the first: one split, that succeeded.
func TestASecondVisitThatSucceeds(t *testing.T) {
	p := twoPass(t, 2, 30, 10, func(c, n int) visitOutcome {
		if c == 1 && n == 2 {
			return visitOutcome{success: true}
		}
		return short(2)
	})
	p.amount = 100000000 // one split: the run ends with it
	res := p.run(t)
	assert.Equal(t, []string{"1:10", "2:10", "1:20"}, p.fired)
	assert.Equal(t, uint64(100000), res.RebalancedAmount)
	rec := p.record(1)
	assert.Equal(t, [2]uint64{1, 0}, [2]uint64{rec.Successes, rec.Failures}, "no failure left over for its first visit")
	assert.Equal(t, uint64(1), p.record(2).Failures, "its first visit failed, and no second came")
}

// The pool's ties go to the order of the first visits: a candidate fired
// again keeps its first number.
func TestVisitsAreNumberedByTheFirst(t *testing.T) {
	r := &AbstractRebalance{}
	a := &graph.Channel{Channel: &glightning.Channel{ShortChannelId: "1x1x1", Source: "02a", Destination: "02b"}}
	b := &graph.Channel{Channel: &glightning.Channel{ShortChannelId: "2x1x1", Source: "02a", Destination: "02c"}}
	r.visit(a)
	r.visit(b)
	r.visit(a)
	assert.Equal(t, map[string]int{candidateId(a): 0, candidateId(b): 1}, r.order)
	assert.Len(t, r.tried, 2)
}

// What a candidate's routes carried puts it first in the second pass.
func TestCandidatesThatCarriedComeBackFirst(t *testing.T) {
	p := twoPass(t, 3, 50, 5, func(c, n int) visitOutcome {
		switch {
		case c == 1 && n == 1:
			return visitOutcome{success: true}
		case n == 3 && c == 2:
			return visitOutcome{success: true}
		case c == 1 && n == 2:
			return short(3)
		case n == 1:
			return short(1)
		}
		return visitOutcome{side: rebalance.SideOut} // its own channel: dropped
	})
	p.amount = 1000000000
	res := p.run(t)
	assert.Equal(t, []string{"1:5", "1:5", "2:5", "3:5", "1:45", "2:45", "3:45"}, p.fired,
		"1 carried a split: before 2 and 3, which came closer")
	assert.Equal(t, 3, res.SecondVisits)
	rec := p.record(1)
	assert.Equal(t, [2]uint64{1, 1}, [2]uint64{rec.Successes, rec.Failures})
}

// A candidate whose second visit never came (the run stopped first) counts
// its first visit as a failed split, once, at the end of the round.
func TestAFirstVisitWithNoSecondIsRecordedOnce(t *testing.T) {
	p := twoPass(t, 5, 100, 10, func(c, n int) visitOutcome { return short(2) })
	p.maxFailStreak = 30
	res := p.run(t)
	assert.Equal(t, []string{"1:10", "2:10", "3:10"}, p.fired)
	assert.Contains(t, res.Stopped, "maxfailstreak 30")
	for c := 1; c <= 3; c++ {
		assert.Equal(t, uint64(1), p.record(c).Failures, "candidate %d", c)
	}
	for c := 4; c <= 5; c++ {
		assert.Zero(t, p.record(c).Failures+p.record(c).Successes, "candidate %d was not tried", c)
	}
	assert.Empty(t, p.pendingFail, "the round's two passes start over")
	assert.Empty(t, p.pool)
	assert.Empty(t, p.secondPass)
}

// The case that asked for two passes: 60 candidates, attempts=100, and the
// default fail streak of 300. One pass reached 3 of them.
func TestTheFailStreakReachesMoreCandidates(t *testing.T) {
	tried := func(first int) *Result {
		p := twoPass(t, 60, 100, first, func(c, n int) visitOutcome { return short(2) })
		p.maxFailStreak = 0 // DEFAULT_MAX_FAIL_STREAK
		return p.run(t)
	}
	res := tried(-1)
	assert.Equal(t, 3, res.CandidatesTried, "one pass, as before")
	assert.Zero(t, res.SecondVisits)
	res = tried(0)
	assert.Equal(t, 30, res.CandidatesTried, "firstattempts 10 by default")
	assert.Equal(t, uint64(300), res.Attempts)
}

// firstattempts=-1, or one of at least attempts, makes one pass: each
// split with all the attempts, and a candidate whose split failed is
// dropped.
func TestOnePass(t *testing.T) {
	for _, first := range []int{-1, 10, 11} {
		p := twoPass(t, 2, 10, first, func(c, n int) visitOutcome { return short(1) })
		res := p.run(t)
		assert.Equal(t, []string{"1:10", "2:10"}, p.fired, "firstattempts %d", first)
		assert.Zero(t, res.SecondVisits)
		assert.Equal(t, uint64(1), p.record(1).Failures)
	}
}

// Failures that more attempts would not help are not given a second visit:
// no route left, the candidate's own channel, or neither's fault.
func TestOnlyARunOutOfAttemptsComesBack(t *testing.T) {
	for _, o := range []visitOutcome{{hopsLeft: 1}, {outOfAttempts: true, hopsLeft: 1, side: rebalance.SideOut}} {
		p := twoPass(t, 2, 100, 10, func(c, n int) visitOutcome { return o })
		res := p.run(t)
		assert.Equal(t, []string{"1:10", "2:10"}, p.fired, "%+v", o)
		assert.Zero(t, res.SecondVisits)
		assert.Equal(t, uint64(1), p.record(1).Failures, "recorded at once")
	}
	// the target refused it: not the candidate's failure (and the run stops)
	p := twoPass(t, 2, 100, 10, func(c, n int) visitOutcome {
		return visitOutcome{outOfAttempts: true, side: rebalance.SideIn}
	})
	p.run(t)
	assert.Equal(t, []string{"1:10"}, p.fired)
	assert.Zero(t, p.record(1).Failures)
}

// Splits at once: second visits wait for the queue to empty, but not for
// the splits in flight, and each candidate gets both its visits.
func TestTwoPassesWithSplitsAtOnce(t *testing.T) {
	p := twoPass(t, 6, 40, 10, func(c, n int) visitOutcome { return short(c%3 + 1) })
	p.splits = 3
	res := p.run(t)
	assert.Len(t, p.fired, 12)
	counts := map[string]int{}
	for _, f := range p.fired {
		counts[f]++
	}
	for c := 1; c <= 6; c++ {
		assert.Equal(t, 1, counts[fmt.Sprintf("%d:10", c)], "candidate %d", c)
		assert.Equal(t, 1, counts[fmt.Sprintf("%d:30", c)], "candidate %d", c)
		assert.Equal(t, uint64(1), p.record(c).Failures, "candidate %d", c)
	}
	assert.Equal(t, 6, res.SecondVisits)
}

// Slow mode: each round makes its own two passes.
func TestEachRoundMakesTwoPasses(t *testing.T) {
	p := twoPass(t, 2, 20, 5, func(c, n int) visitOutcome { return short(1) })
	p.retryEvery, p.maxTime = 20*time.Millisecond, 300*time.Millisecond
	refinds := 0
	p.refind = func() error {
		refinds++
		p.QueueLock.Lock()
		defer p.QueueLock.Unlock()
		p.Candidates = deque.New[*graph.Channel]()
		if refinds == 1 { // round 2; from round 3 on, nothing to fire
			for c := 1; c <= 2; c++ {
				p.Candidates.PushBack(p.cand(c))
			}
		}
		return nil
	}
	res := p.run(t)
	assert.GreaterOrEqual(t, res.Rounds, 3)
	assert.Equal(t, []string{"1:5", "2:5", "1:15", "2:15", "1:5", "2:5", "1:15", "2:15"}, p.fired)
	assert.Equal(t, 2, res.CandidatesTried, "each once, over the rounds")
	assert.Equal(t, 4, res.SecondVisits, "two in each round")
	assert.Equal(t, uint64(2), p.record(1).Failures, "a failed split per round")
}

func TestSetFirstAttempts(t *testing.T) {
	r := &AbstractRebalance{}
	for in, want := range map[int]int{0: DEFAULT_FIRST_ATTEMPTS, -1: 0, -5: 0, 1: 1, 25: 25} {
		r.setFirstAttempts(in)
		assert.Equal(t, want, r.firstAttempts, "firstattempts %d", in)
	}
}

// A probe round's splits make fewer payments: the two visits share those.
func TestTwoPassesInAProbeRound(t *testing.T) {
	r := &AbstractRebalance{attempts: 100, firstAttempts: 10, probeFailStreak: 40, stepProbe: true}
	c := &graph.Channel{Channel: &glightning.Channel{ShortChannelId: "1x1x1", Source: "02a", Destination: "02b"}}
	assert.Equal(t, 10, r.splitAttempts(c))
	r.secondPass = map[string]bool{candidateId(c): true}
	assert.Equal(t, 30, r.splitAttempts(c))
	r.stepProbe = false
	assert.Equal(t, 90, r.splitAttempts(c))
}

// lightning-cli -k sends firstattempts=-1 as a string; the quote hands it on.
func TestFirstAttemptsParam(t *testing.T) {
	for _, call := range []jrpc2.Method{&RebalancePull{}, &RebalancePush{}, &RebalanceQuote{}} {
		params := map[string]interface{}{"inscid": "1x1x1", "firstattempts": "-1"}
		if _, push := call.(*RebalancePush); push {
			params = map[string]interface{}{"outscid": "1x1x1", "firstattempts": "-1"}
		}
		assert.NoError(t, jrpc2.ParseNamedParams(call, params), "%T", call)
	}
	q := &RebalanceQuote{}
	assert.NoError(t, jrpc2.ParseNamedParams(q, map[string]interface{}{"inscid": "1x1x1", "firstattempts": 25.0}))
	assert.Equal(t, 25, int(q.pull().FirstAttempts))
	assert.Equal(t, 25, int(q.push().FirstAttempts))

	// the run takes it (a probe-only slow run is refused after that, before
	// anything is read)
	pull := &RebalancePull{InScid: "1x1x1", Amount: 100000, ProbeOnly: true, RetryEvery: 60, FirstAttempts: 7}
	assert.Equal(t, errProbeOnlyRounds, pull.prepare())
	assert.Equal(t, 7, pull.firstAttempts)
	push := &RebalancePush{OutScid: "1x1x1", Amount: 100000, ProbeOnly: true, RetryEvery: 60}
	assert.Equal(t, errProbeOnlyRounds, push.prepare())
	assert.Equal(t, DEFAULT_FIRST_ATTEMPTS, push.firstAttempts, "none given: the default")
}

// breadthPull is a circular-pull of one 100k sats split into the target from
// 02in, over our channels to 02oa, 02ob and 02oc, in that order. From 02oa
// and 02ob, 25 ways each lead to the in-peer, and every one fails at its
// last node before it (2 hops left); from 02oc, one way, which works if
// works says so.
func breadthPull(t *testing.T, attempts, first, streak int, works bool) *realSplits {
	const self, inP = "02self", "02in"
	g := graph.NewGraph()
	in := netChannel(g, "9x1x1", inP, self, 0)
	var lock sync.Mutex
	empty := map[string]bool{}
	peers := map[string]*glightning.Peer{}
	peer := func(id, scid string) *glightning.Peer {
		return &glightning.Peer{Id: id, Connected: true, Channels: []*glightning.PeerChannel{{
			PeerId: id, ShortChannelId: scid, State: rebalance.NORMAL, PeerConnected: true,
			TotalMsat: glightning.AmountFromMSat(10000000000), ToUsMsat: glightning.AmountFromMSat(5000000000),
			SpendableMsat: glightning.AmountFromMSat(5000000000), ReceivableMsat: glightning.AmountFromMSat(5000000000),
		}}}
	}
	peers[inP] = peer(inP, "9x1x1")
	q := deque.New[*graph.Channel]()
	for i, o := range []string{"02oa", "02ob", "02oc"} {
		scid := fmt.Sprintf("%dx1x1", i+1)
		q.PushBack(netChannel(g, scid, self, o, 0))
		peers[o] = peer(o, scid)
		ways := 25
		if o == "02oc" {
			ways = 1
		}
		for w := 0; w < ways; w++ {
			via := fmt.Sprintf("%s-v%d", o, w)
			netChannel(g, fmt.Sprintf("%dx%dx2", i+1, w+1), o, via, uint64(w))
			last := netChannel(g, fmt.Sprintf("%dx%dx3", i+1, w+1), via, inP, 0)
			empty[candidateId(last)] = o != "02oc" || !works
		}
	}
	pay := func(route *graph.Route) (*graph.PrettyRoute, error) {
		lock.Lock()
		defer lock.Unlock()
		for i, id := range route.ChannelIds() {
			if empty[id] {
				hop := route.Hops[i]
				return nil, &glightning.PaymentError{Data: &glightning.PaymentErrorData{
					ErringNode: hop.Source, ErringChannel: hop.ShortChannelId,
					ErringDirection: int(id[len(id)-1] - '0'), ErringIndex: uint64(i),
					FailCode: 0x1007, FailCodeName: "WIRE_TEMPORARY_CHANNEL_FAILURE"}}
			}
		}
		return graph.NewPrettyRoute(route, ""), nil
	}
	n := &node.Node{Id: self, Graph: g, PeersLock: &sync.RWMutex{}, Peers: peers}
	a := &AbstractRebalance{Node: n, Candidates: q, AmountLock: &sync.Mutex{},
		QueueLock: &sync.Mutex{}, RebalanceResultChan: make(chan *rebalance.Result, 1),
		amount: 100000000, splitAmount: 100000000, splits: 1, attempts: attempts, maxHops: 6, maxNodeFails: 5,
		maxPPM: 1000, routes: map[string][]string{}, candidateSide: rebalance.SideOut, maxFailStreak: streak,
		launched: map[string]*graph.Channel{}, retried: map[string]bool{}, TargetChannel: in, pay: pay}
	a.setFirstAttempts(first)
	r := &realSplits{&fakeSplits{AbstractRebalance: a}}
	a.RebalanceMethods = r
	return r
}

// With real splits: the fail streak used to run out on the first two
// candidates, never reaching the third, whose way works.
func TestABreadthFirstRunFindsTheWayThatWorks(t *testing.T) {
	res := stepRun(t, breadthPull(t, 20, -1, 30, true))
	assert.Zero(t, res.RebalancedAmount, "one pass")
	assert.Equal(t, 2, res.CandidatesTried)
	assert.Equal(t, uint64(40), res.Attempts)
	assert.Contains(t, res.Stopped, "maxfailstreak 30")

	res = stepRun(t, breadthPull(t, 20, 5, 30, true))
	assert.Equal(t, uint64(100000), res.RebalancedAmount, res.Stopped)
	assert.Equal(t, 3, res.CandidatesTried)
	assert.Equal(t, uint64(5+5+1), res.Attempts)
	assert.Zero(t, res.SecondVisits, "the amount was moved before any")

	// no way works: the first two, out of attempts with ways left, come back
	// for the rest of theirs; the third, out of ways after one payment, does
	// not
	r := breadthPull(t, 20, 5, 1000, false)
	res = stepRun(t, r)
	assert.Zero(t, res.RebalancedAmount)
	assert.Equal(t, 3, res.CandidatesTried)
	assert.Equal(t, 2, res.SecondVisits)
	assert.Equal(t, uint64(5+5+1+15+15), res.Attempts)
	assert.Contains(t, res.Stopped, "no candidates left: 3 failed")
	assert.Len(t, r.launched, 3)
	for id := range r.launched {
		assert.Equal(t, uint64(1), r.Node.CandidateRecord(id).Failures, "one failed split each: %s", id)
	}
}

// A first visit still out when the pool started coming back joins those
// waiting on equal terms: one that carried something comes back next, not
// after all those that were waiting (review of 3b345cc).
func TestALateFirstVisitCompetes(t *testing.T) {
	const ms = time.Millisecond
	p := twoPass(t, 4, 100, 10, func(c, n int) visitOutcome {
		switch {
		case c == 1 && n == 1:
			return visitOutcome{success: true, delay: 300 * ms} // back while 3 is on its second visit
		case c == 1 && n == 2:
			return short(1)
		case n == 1:
			return short(3)
		}
		return visitOutcome{outOfAttempts: true, hopsLeft: 3, delay: 200 * ms}
	})
	p.splits, p.amount = 2, 1000000000
	res := p.run(t)
	assert.Equal(t, []string{"1:10", "2:10", "3:10", "4:10", "2:90", "3:90", "1:10", "1:90", "4:90"}, p.fired,
		"1 carried a split and came closest: before 4, which was waiting")
	assert.Equal(t, 4, res.SecondVisits)
}

// A second visit that ends for a reason that is neither the candidate's nor
// the route's (a timeout, the run's stop, the target) records nothing, as
// one pass's split would not: the pair is judged by how the second ended.
func TestASecondVisitEndedOtherwiseRecordsNothing(t *testing.T) {
	for _, second := range []visitOutcome{{none: true}, {halted: true}, {side: rebalance.SideIn}} {
		p := twoPass(t, 1, 30, 10, func(c, n int) visitOutcome {
			if n == 1 {
				return short(2)
			}
			return second
		})
		p.run(t)
		assert.Equal(t, []string{"1:10", "1:20"}, p.fired, "%+v", second)
		assert.Zero(t, p.record(1).Failures, "%+v", second)
		assert.Empty(t, p.pendingFail)

		one := twoPass(t, 1, 30, -1, func(c, n int) visitOutcome { return second })
		one.run(t)
		assert.Zero(t, one.record(1).Failures, "as in one pass: %+v", second)
	}
	// a timeout on the first visit: neither dropped as failing nor kept
	p := twoPass(t, 2, 30, 10, func(c, n int) visitOutcome {
		if c == 1 {
			return visitOutcome{none: true, outOfAttempts: true}
		}
		return short(2)
	})
	res := p.run(t)
	assert.Equal(t, []string{"1:10", "2:10", "2:20"}, p.fired, "no second visit for 1")
	assert.Zero(t, p.record(1).Failures)
	assert.Equal(t, uint64(1), p.record(2).Failures)
	assert.Equal(t, 1, res.SecondVisits)
}

// A probe-only run's candidate whose routes carried is never recorded as
// failing, also when its first visit waited for a second that did not come.
func TestAProbeOnlyCandidateThatCarriedWaitsUnrecorded(t *testing.T) {
	p := twoPass(t, 2, 100, 10, func(c, n int) visitOutcome { return short(2) })
	p.maxFailStreak = 20 // the run ends before any second visit
	p.probeOnly = true
	p.probeCarried = map[string]uint64{candidateId(p.cand(1)): 50000000}
	p.run(t)
	assert.Equal(t, []string{"1:10", "2:10"}, p.fired)
	assert.Zero(t, p.record(1).Failures, "it carried")
	assert.Equal(t, uint64(1), p.record(2).Failures)
}

// circular-push: the candidate is the in channel. A failure there is its
// own, and drops it; the route's comes back.
func TestTwoPassesInAPush(t *testing.T) {
	p := twoPass(t, 2, 40, 10, func(c, n int) visitOutcome {
		if c == 1 {
			return visitOutcome{outOfAttempts: true, side: rebalance.SideIn}
		}
		return short(2)
	})
	p.candidateSide = rebalance.SideIn
	res := p.run(t)
	assert.Equal(t, []string{"1:10", "2:10", "2:30"}, p.fired)
	assert.Equal(t, uint64(1), p.record(1).Failures, "its own channel: at once")
	assert.Equal(t, uint64(1), p.record(2).Failures)
	assert.Equal(t, 1, res.SecondVisits)
}

// A candidate sent to the back of the queue (often refused by the target,
// see targetBusy) lets the others go first in the second pass too, where
// they wait in the pool (review of 7fc0204).
func TestTheBackOfTheQueueInTheSecondPass(t *testing.T) {
	p := twoPass(t, 3, 100, 10, nil)
	for c := 1; c <= 3; c++ {
		p.launched[candidateId(p.cand(c))] = p.cand(c)
	}
	p.QueueLock.Lock()
	p.Candidates = deque.New[*graph.Channel]()
	p.QueueLock.Unlock()
	p.pool = []*pooled{{id: candidateId(p.cand(2)), hopsLeft: 2}, {id: candidateId(p.cand(3)), hopsLeft: 3}}
	p.requeue(candidateId(p.cand(1)), false)
	var order []string
	for p.Candidates.Len() > 0 {
		order = append(order, p.Candidates.PopFront().ShortChannelId)
	}
	assert.Equal(t, []string{"2x1x1", "1x1x1"}, order, "the pool's best first, the rest still waiting")
	assert.Len(t, p.pool, 1)

	// at the front, or with others queued: as before
	p.pool = []*pooled{{id: candidateId(p.cand(2)), hopsLeft: 2}}
	p.requeue(candidateId(p.cand(1)), true)
	assert.Equal(t, 1, p.Candidates.Len())
	p.requeue(candidateId(p.cand(3)), false)
	assert.Equal(t, 2, p.Candidates.Len())
	assert.Len(t, p.pool, 1)
}
