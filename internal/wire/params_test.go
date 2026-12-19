package wire

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAppendParamType(t *testing.T) {
	b, err := AppendParamType(nil, 0, 0x20)
	require.NoError(t, err)
	b, err = AppendParamType(b, 0x20, 0x21)
	require.NoError(t, err)
	b, err = AppendParamType(b, 0x21, 0x21) // repeat: delta 0
	require.NoError(t, err)
	assert.Equal(t, []byte{0x20, 0x01, 0x00}, b)

	prefix := []byte{0xaa}
	out, err := AppendParamType(prefix, 0x21, 0x20)
	assert.Error(t, err, "descending types")
	assert.Equal(t, prefix, out, "buffer unchanged on error")
}
