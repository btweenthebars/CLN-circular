package util

import (
	"fmt"
	"math"
)

// MAX_AMOUNT_SAT is all the bitcoin there is: no amount can be more.
const MAX_AMOUNT_SAT = 2_100_000_000_000_000

// Msat is sat × 1000, or math.MaxUint64 where that would wrap around (above
// about 1.8e16 sat): CheckAmount then refuses it, where a wrapped product
// would pass as a small amount.
func Msat(sat uint64) uint64 {
	if sat > math.MaxUint64/1000 {
		return math.MaxUint64
	}
	return sat * 1000
}

// CheckAmount refuses an amount (msat, made with Msat) of more than all the
// bitcoin there is.
func CheckAmount(name string, msat uint64) error {
	if msat/1000 > MAX_AMOUNT_SAT {
		return fmt.Errorf("%s over %d sat: more than all the bitcoin there is", name, uint64(MAX_AMOUNT_SAT))
	}
	return nil
}
