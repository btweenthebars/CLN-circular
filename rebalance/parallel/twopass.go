package parallel

import (
	"circular/graph"
	rebalance2 "circular/rebalance"
	"sort"

	"github.com/elementsproject/glightning/glightning"
)

// Two passes over the candidates (firstattempts). A run used to give each
// candidate's split all its attempts, in rank order, and to drop it once
// they ran out: with attempts=100, the fail streak that ends a run (300)
// was spent on the first three or four candidates, and the rest of them
// were never tried. On a drained target, the one that would have worked was
// often further down.
//
// Now each round goes over the candidates twice:
//
//   - First pass: each candidate's splits make at most firstattempts
//     payments (default 10), in rank order. A candidate whose split ran out
//     of them, with another payment still able to find a way (its last one
//     failed along the route: Result.OutOfAttempts), waits in the pool
//     instead of being dropped. One that failed in any other way (no route
//     left, its own channel or peer, the target) goes as before.
//   - Second pass: once the queue is empty, the pool's candidates come back:
//     first those whose routes carried something this round, then those
//     whose payments got closest to arriving (Result.HopsLeft, fewest
//     first), each group in the order the first pass tried them. Their
//     splits make the attempts the first pass left them (attempts -
//     firstattempts); one that fails then is dropped.
//
// A candidate whose split succeeds goes back to the front of the queue, as
// before, and keeps its pass. The run's limits (maxfailstreak, maxtime,
// maxfee) still end it in either pass. A candidate's failed first visit and
// its second one count as one split in its record (Node.RecordCandidate),
// as when it made all its attempts at once: the failure is recorded when the
// second visit fails, or at the end of the round if there was none.
// firstattempts=-1, or one of at least attempts, makes one pass, as before.

// DEFAULT_FIRST_ATTEMPTS is firstattempts when the call gives none.
const DEFAULT_FIRST_ATTEMPTS = 10

// pooled is a candidate waiting for its second visit.
type pooled struct {
	id       string
	carried  bool // its routes carried something this round
	hopsLeft int  // Result.HopsLeft of its first visit; 0: unknown
	order    int  // when the first pass first fired it
}

// setFirstAttempts sets how many payments a candidate's first visit makes:
// n, DEFAULT_FIRST_ATTEMPTS when n is 0, and none of its own (one pass)
// when n is below 0.
func (r *AbstractRebalance) setFirstAttempts(n int) {
	switch {
	case n < 0:
		r.firstAttempts = 0
	case n == 0:
		r.firstAttempts = DEFAULT_FIRST_ATTEMPTS
	default:
		r.firstAttempts = n
	}
}

// firstVisit is how many of a split's attempts a candidate's first visit
// makes: all of them with one pass.
func (r *AbstractRebalance) firstVisit(attempts int) int {
	if r.firstAttempts <= 0 || r.firstAttempts >= attempts {
		return attempts
	}
	return r.firstAttempts
}

// attemptsOf is how many payments a split of this round may make: the
// run's attempts, or a probe round's fewer.
func (r *AbstractRebalance) attemptsOf() int {
	if p := r.probeFailStreak; r.stepProbe && p > 0 && p < r.attempts {
		return p // a probe split makes no more payments than its round may fail in a row
	}
	return r.attempts
}

// splitAttempts is how many payments a split over candidate may make: of a
// split's attempts (attemptsOf), its first visit makes firstVisit, and its
// second visit the rest.
func (r *AbstractRebalance) splitAttempts(candidate *graph.Channel) int {
	attempts := r.attemptsOf()
	first := r.firstVisit(attempts)
	if r.secondPass[candidateId(candidate)] {
		return attempts - first
	}
	return first
}

// visit notes a split fired over candidate: the order of the round's first
// visits, and the run's counts of the candidates tried and second visits.
func (r *AbstractRebalance) visit(candidate *graph.Channel) {
	id := candidateId(candidate)
	if r.order == nil {
		r.order = map[string]int{}
	}
	if _, ok := r.order[id]; !ok {
		r.order[id] = len(r.order)
	}
	if r.tried == nil {
		r.tried = map[string]bool{}
	}
	r.tried[id] = true
	if r.secondPass[id] && !r.secondFired[id] {
		if r.secondFired == nil {
			r.secondFired = map[string]bool{}
		}
		r.secondFired[id] = true
		r.secondVisits++
	}
}

// toPool takes a failed split whose failure counts against its candidate,
// and says whether the candidate waits for a second visit: the split was a
// first visit, it ran out of attempts while another payment could still
// help, and the second visit has attempts left to make. Its failure is then
// recorded later (settlePool).
func (r *AbstractRebalance) toPool(result *rebalance2.Result) bool {
	id := result.Candidate
	candidate, ok := r.launched[id]
	if !ok || r.secondPass[id] || !result.OutOfAttempts || result.FailedAt != rebalance2.SideRoute {
		return false
	}
	first := r.splitAttempts(candidate)
	if first >= r.attemptsOf() {
		return false // one pass: the first visit made them all
	}
	r.pool = append(r.pool, &pooled{id: id, carried: r.carried[id], hopsLeft: result.HopsLeft, order: r.order[id]})
	if r.pendingFail == nil {
		r.pendingFail = map[string]bool{}
	}
	r.pendingFail[id] = true
	r.Node.Logf(glightning.Debug, "candidate %s made its %d first attempts: back for the rest once the others had theirs",
		id, first)
	return true
}

// promotePool puts the pool's candidates in the queue for their second
// visit, the most promising first, and says whether there were any.
func (r *AbstractRebalance) promotePool() bool {
	if len(r.pool) == 0 {
		return false
	}
	pool := r.pool
	r.pool = nil
	sort.SliceStable(pool, func(i, j int) bool {
		a, b := pool[i], pool[j]
		if a.carried != b.carried {
			return a.carried
		}
		if a.hopsLeft != b.hopsLeft {
			// unknown (0) last
			return b.hopsLeft == 0 || (a.hopsLeft != 0 && a.hopsLeft < b.hopsLeft)
		}
		return a.order < b.order
	})
	if r.secondPass == nil {
		r.secondPass = map[string]bool{}
	}
	r.QueueLock.Lock()
	for _, p := range pool {
		r.secondPass[p.id] = true
		r.Candidates.PushBack(r.launched[p.id])
	}
	r.QueueLock.Unlock()
	r.Node.Logf(glightning.Debug, "second pass: %d candidates get the rest of their attempts", len(pool))
	return true
}

// settlePool ends a round's two passes: the candidates whose first visit
// failed and that had no second one that settled it count it as a failed
// split now. The round's pool, passes and order start over.
func (r *AbstractRebalance) settlePool() {
	ids := make([]string, 0, len(r.pendingFail))
	for id := range r.pendingFail {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		r.recordFailure(id)
	}
	r.pool, r.pendingFail, r.secondPass, r.secondFired, r.order, r.carried = nil, nil, nil, nil, nil, nil
}

// recordFailure records a failed split of candidate id, unless it is a
// probe-only run's candidate whose routes carried their part: finding no
// further one is not the candidate failing (the record would rank it last
// for the run that pays).
func (r *AbstractRebalance) recordFailure(id string) {
	if r.probeOnly && r.probeCarried[id] > 0 {
		return
	}
	r.Node.RecordCandidate(id, false, 0, 0)
}
