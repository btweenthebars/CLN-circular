package util

import (
	"errors"
	"fmt"
)

type ErrRouteTooExpensive struct {
	FeePPM uint64
	MaxPPM uint64
	// OwnLimit, when set, says that MaxPPM is a split's own limit, below
	// its run's maxppm, and how it came to it (feeratio): "1170 ppm
	// (feeratio 0.9 × ...; maxppm 1600)"
	OwnLimit string
}

func NewRouteTooExpensiveError(feePPM uint64, maxPPM uint64) ErrRouteTooExpensive {
	return ErrRouteTooExpensive{
		FeePPM: feePPM,
		MaxPPM: maxPPM,
	}
}

func (e ErrRouteTooExpensive) Error() string {
	if e.OwnLimit != "" {
		return fmt.Sprintf("route too expensive. Cheapest route found was %d ppm, but this split's own limit is %s",
			e.FeePPM, e.OwnLimit)
	}
	return fmt.Sprintf("route too expensive. Cheapest route found was %d ppm, but maxppm is %d", e.FeePPM, e.MaxPPM)
}

var (
	ErrSendPayTimeout      = errors.New("200:Timed out while waiting")
	ErrTemporaryFailure    = errors.New("204:failed: WIRE_TEMPORARY_CHANNEL_FAILURE (reply from remote)")
	ErrWireFeeInsufficient = errors.New("204:failed: WIRE_FEE_INSUFFICIENT (reply from remote)")

	ErrNoRequiredParameter         = errors.New("missing required parameter")
	ErrSelfNode                    = errors.New("one of the nodes is self")
	ErrNoPeers                     = errors.New("no peers yet")
	ErrSameIncomingAndOutgoingNode = errors.New("incoming and outgoing nodes are the same")
	ErrSameScid                    = errors.New("outscid and inscid are the same channel: a payment from it back into it moves nothing")
	ErrNoPeerChannel               = errors.New("not a peer or peer channel")
	ErrNoSuchNode                  = errors.New("no such node")
	ErrNoPeer                      = errors.New("no peer")
	ErrNoPaymentSecret             = errors.New("lightningd returned no payment_secret for the rebalance invoice")
	ErrCircularStopped             = errors.New("circular has been stopped. Use 'circular-resume' to resume activity")

	ErrNoGraphToLoad = errors.New("no graph to load")
	ErrNoRoute       = errors.New("no route")

	ErrAmountLessThanSplitAmount      = errors.New("amount is less than split amount")
	ErrAmountNotMultipleOfSplitAmount = errors.New("amount is not a multiple of split amount")
	ErrDepleteUpToPercentInvalid      = errors.New("deplete up to percent invalid, it must be between 0 and 1")

	ErrNoChannel               = errors.New("no channel")
	ErrNoCandidates            = errors.New("no candidates")
	ErrChannelDepleted         = errors.New("channel is depleted")
	ErrChannelFilled           = errors.New("channel is filled")
	ErrIncomingChannelDepleted = errors.New("incoming channel does not have enough remote balance")
	ErrOutgoingChannelDepleted = errors.New("outgoing channel does not have enough local balance")

	ErrNoOutgoingChannel               = errors.New("no outgoing channel")
	ErrNoIncomingChannel               = errors.New("no incoming channel")
	ErrChannelNotInNormalState         = errors.New("channel is not in normal state")
	ErrOutgoingChannelNotInNormalState = errors.New("outgoing channel is not in normal state")
	ErrIncomingChannelNotInNormalState = errors.New("incoming channel is not in normal state")

	ErrChannelNotFound         = errors.New("channel not found")
	ErrOppositeChannelNotFound = errors.New("opposite channel not found")

	ErrIncomingPeerDisconnected = errors.New("incoming peer is disconnected")
	ErrOutgoingPeerDisconnected = errors.New("outgoing peer is disconnected")
)
