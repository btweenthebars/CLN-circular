package node

import (
	"github.com/elementsproject/glightning/glightning"
	"github.com/stretchr/testify/assert"
	"testing"
)

func TestDebugLinesOnlyWhenAskedFor(t *testing.T) {
	n := &Node{}
	assert.False(t, n.quiet(glightning.Debug), "not a plugin (tests): printed as before")
	n.plugin = &glightning.Plugin{}
	assert.True(t, n.quiet(glightning.Debug), "a plugin without circular-debug: not made")
	assert.False(t, n.quiet(glightning.Info))
	assert.False(t, n.quiet(glightning.Unusual))
	n.debug = true
	assert.False(t, n.quiet(glightning.Debug), "circular-debug=true: sent")
}
