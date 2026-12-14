package render

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSafeKeepsValidText(t *testing.T) {
	assert.Equal(t, `bad \xff byte, kept ünïcode`, safe("bad \xff byte, kept ünïcode"))
}
