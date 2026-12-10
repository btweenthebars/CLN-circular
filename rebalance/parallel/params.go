package parallel

import (
	"circular/rebalance"
	"circular/util"
	"fmt"
	"github.com/elementsproject/glightning/glightning"
	"math"
)

const (
	DEFAULT_AMOUNT       = 400000
	DEFAULT_SPLITS       = 4
	DEFAULT_SPLIT_AMOUNT = 100000

	MAX_SPLITS       = 100                 // splits in flight at once
	MAX_AMOUNT_SAT   = util.MAX_AMOUNT_SAT // all the bitcoin there is
	MAX_MAXTIME_S    = 30 * 24 * 3600      // a month: time.Duration overflows far above it
	MAX_RETRYEVERY_S = 24 * 3600
)

// checkTimes refuses a maxtime or retryevery no run needs (a huge one wraps
// time.Duration around).
func checkTimes(maxTime, retryEvery int) error {
	if maxTime > MAX_MAXTIME_S {
		return fmt.Errorf("maxtime %d s: at most %d (30 days)", maxTime, MAX_MAXTIME_S)
	}
	if retryEvery > MAX_RETRYEVERY_S {
		return fmt.Errorf("retryevery %d s: at most %d (a day)", retryEvery, MAX_RETRYEVERY_S)
	}
	return nil
}

func (r *AbstractRebalance) setGenericDefaults() {
	if r.amount == 0 {
		r.amount = DEFAULT_AMOUNT
	}
	if r.splits == 0 {
		r.splits = DEFAULT_SPLITS
	}
	if r.splitAmount == 0 {
		r.splitAmount = DEFAULT_SPLIT_AMOUNT
	}
	if r.minSplit == 0 || r.minSplit > r.splitAmount {
		// off unless asked for: smaller payments over a route that was short
		// put more HTLCs on the network for less moved
		r.minSplit = r.splitAmount // never sends less
	}
	if r.maxPPM == 0 {
		r.maxPPM = rebalance.DEFAULT_MAXPPM
	}
	if r.attempts <= 0 {
		r.attempts = rebalance.OrDefault(r.Node.GetDefaults().Attempts, rebalance.DEFAULT_ATTEMPTS)
	}
	if r.maxHops <= 0 {
		r.maxHops = rebalance.OrDefault(r.Node.GetDefaults().MaxHops, rebalance.DEFAULT_MAXHOPS)
	}

	r.AmountRebalanced = 0
	r.InFlightAmount = 0

	// convert to msat; one that would wrap around becomes the largest,
	// which validateGenericParameters refuses
	r.amount = util.Msat(r.amount)
	r.splitAmount = util.Msat(r.splitAmount)
	r.minSplit = util.Msat(r.minSplit)
}

func (r *AbstractRebalance) validateGenericParameters() error {
	if r.splits < 0 || r.splits > MAX_SPLITS {
		return fmt.Errorf("splits %d: 1 to %d (0: the default, %d)", r.splits, MAX_SPLITS, DEFAULT_SPLITS)
	}
	if err := rebalance.CheckMaxHops(r.maxHops); err != nil {
		return err
	}
	for _, a := range []struct {
		name string
		msat uint64
	}{{"amount", r.amount}, {"splitamount", r.splitAmount}} { // minsplit: at most splitamount
		if err := util.CheckAmount(a.name, a.msat); err != nil {
			return err
		}
	}
	if r.amount < r.splitAmount {
		return util.ErrAmountLessThanSplitAmount
	}
	if r.amount%r.splitAmount != 0 {
		return util.ErrAmountNotMultipleOfSplitAmount
	}
	return nil
}

// localBalance is our balance in channel, less the HTLCs we are offering.
func localBalance(channel *glightning.PeerChannel) uint64 {
	return subSaturating(channel.ToUsMsat.MSat(), htlcsInFlight(channel, "out"))
}

// remoteBalance is the peer's balance in channel, less the HTLCs it is
// offering us.
func remoteBalance(channel *glightning.PeerChannel) uint64 {
	remote := subSaturating(channel.TotalMsat.MSat(), channel.ToUsMsat.MSat())
	return subSaturating(remote, htlcsInFlight(channel, "in"))
}

// htlcsInFlight sums the HTLCs in channel going in direction ("in" or "out"):
// lightningd counts them in the balances until they settle.
func htlcsInFlight(channel *glightning.PeerChannel, direction string) uint64 {
	var total uint64
	for _, htlc := range channel.Htlcs {
		if htlc != nil && htlc.Direction == direction {
			total = addSaturating(total, htlc.AmountMsat.MSat())
		}
	}
	return total
}

func addSaturating(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

func subSaturating(a, b uint64) uint64 {
	if b > a {
		return 0
	}
	return a - b
}
