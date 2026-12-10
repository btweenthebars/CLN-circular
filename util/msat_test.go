package util

import (
	"github.com/stretchr/testify/assert"
	"math"
	"testing"
)

func TestMsat(t *testing.T) {
	assert.Equal(t, uint64(5000), Msat(5))
	top := uint64(math.MaxUint64 / 1000)
	assert.Equal(t, top*1000, Msat(top), "the largest that fits")
	assert.Equal(t, uint64(math.MaxUint64), Msat(top+1), "× 1000 would wrap around: the largest")
	assert.NoError(t, CheckAmount("amount", Msat(MAX_AMOUNT_SAT)))
	assert.EqualError(t, CheckAmount("amount", Msat(MAX_AMOUNT_SAT+1)),
		"amount over 2100000000000000 sat: more than all the bitcoin there is")
	assert.Error(t, CheckAmount("amount", Msat(top+1)))
}
