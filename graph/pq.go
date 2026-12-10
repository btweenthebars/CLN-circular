package graph

// labelQueue is a min-heap of search labels, by cost, then hop count, then
// the delay the channels into the label's node start from, implementing
// heap.Interface. The last makes the search's ties no matter of map order:
// of two labels at a node equal on cost and hops, the shorter delay is
// expanded first, so a node's expansion check (addExpansion, which doesn't
// compare delays unless tied) never blocks it behind a longer one whose
// children a negative inbound fee could bring to the same price, and later
// run past MAX_ROUTE_DELAY (review of 3458780). What it blocks in turn
// could at best tie, and a tie goes to the shorter delay.
type labelQueue struct {
	items []*label
}

func (q *labelQueue) Len() int { return len(q.items) }

func (q *labelQueue) Less(i, j int) bool {
	a, b := q.items[i], q.items[j]
	if a.cost != b.cost {
		return a.cost < b.cost
	}
	if a.hops != b.hops {
		return a.hops < b.hops
	}
	return a.delay+a.channel.Delay < b.delay+b.channel.Delay
}

func (q *labelQueue) Swap(i, j int) { q.items[i], q.items[j] = q.items[j], q.items[i] }

func (q *labelQueue) Push(x any) { q.items = append(q.items, x.(*label)) }

func (q *labelQueue) Pop() any {
	n := len(q.items)
	item := q.items[n-1]
	q.items[n-1] = nil // avoid memory leak
	q.items = q.items[:n-1]
	return item
}
