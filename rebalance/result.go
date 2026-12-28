package rebalance

import "circular/graph"

type Result struct {
	Status     string             `json:"status"`
	Message    string             `json:"message"`
	Amount     uint64             `json:"amount"`
	Out        string             `json:"out"`
	In         string             `json:"in"`
	Attempts   uint64             `json:"attempts"`
	Fee        uint64             `json:"fee,omitempty"`
	PPM        uint64             `json:"ppm,omitempty"`
	Route      *graph.PrettyRoute `json:"route,omitempty"`
	FormatHint string             `json:"format-hint,omitempty"`

	AmountMsat uint64   `json:"-"` // what a success delivered, in msat
	Channels   []string `json:"-"` // a success's route, as channel ids, to send over again
	Requested  uint64   `json:"-"` // what the caller asked for, in msat (set by the parallel commands)
	Candidate  string   `json:"-"` // the candidate channel's id (set by the parallel commands)
	FailedAt   Side     `json:"-"` // where a failure happened
	Retry      Retry    `json:"-"` // whether a failure on one of our channels may pass
	// Precheck: the failure is our copy of a channel's balance being too
	// low, found before paying; reading the channel again may change it
	Precheck bool `json:"-"`
	// Halted: the split ended because its run stopped (Rebalance.Halt), not
	// for a failure of its own
	Halted bool `json:"-"`
	// CheapestPPM: the rate of the cheapest route found, when every route
	// cost more than maxppm
	CheapestPPM uint64 `json:"-"`
	// HeldByOwnLimit: the split failed on its own (feeratio) limit, where
	// its run's maxppm would have let it go on: every route cost more than
	// the limit but one cost no more than maxppm, or the in-peer alone did
	HeldByOwnLimit bool `json:"-"`
	// InOverMax: the in-peer alone charges more than the run's maxppm (the
	// split's, without a run): no route could do at that price
	InOverMax bool `json:"-"`
	// OwnLimit: the split had a limit of its own, below its run's maxppm
	// (feeratio)
	OwnLimit bool `json:"-"`
	// FailedNodes counts, per node, the payments it failed, leaving out
	// failures on our own channels
	FailedNodes map[string]int `json:"-"`
	// MiddleFailures counts the payments that failed at a node in the
	// middle of their route, neither our out-peer nor our in-peer
	MiddleFailures int `json:"-"`
	// HopsLeft: of the payments that failed at a node along their route, the
	// fewest hops one still had to go to arrive, the failing node's own hop
	// included (1: it failed at the in-peer); 0 when none did
	HopsLeft int `json:"-"`
	// OutOfAttempts: the rebalance failed because its attempts ran out,
	// while another payment could still have found a way: its last one
	// failed along the route, which the next search would have avoided
	OutOfAttempts bool `json:"-"`
}

func NewResult(status string, amount uint64, src, dst string) *Result {
	return &Result{
		Status: status,
		Amount: amount,
		Out:    src,
		In:     dst,
	}
}
