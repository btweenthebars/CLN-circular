package util

import (
	"errors"
	"github.com/stretchr/testify/assert"
	"testing"
)

func panics() (res interface{}, err error) {
	defer Recover("Panics", &err)
	var m map[string]int
	m["x"] = 1 // a nil map: panics
	return "never", nil
}

func fine() (res interface{}, err error) {
	defer Recover("Fine", &err)
	return "ok", errors.New("its own")
}

func TestRecover(t *testing.T) {
	res, err := panics()
	assert.Nil(t, res)
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "Panics: internal error")
	}
	res, err = fine()
	assert.Equal(t, "ok", res)
	assert.EqualError(t, err, "its own", "no panic: as it was")
}
