package metadata

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewEmptyMetadata(t *testing.T) {
	t.Setenv("REGION_ID", "cn-test")

	// The local environment is not part of an empty chain.
	_, err := NewEmptyMetadata().WithSession(t.Context()).Get(RegionID)
	assert.ErrorIs(t, err, ErrUnknownMetadataKey)

	region, err := NewMetadata().WithSession(t.Context()).Get(RegionID)
	require.NoError(t, err)
	assert.Equal(t, "cn-test", region)

	// What the caller seeds is.
	m := NewEmptyMetadata()
	m.AddInstance("i-test")
	id, err := m.WithSession(t.Context()).Get(InstanceID)
	require.NoError(t, err)
	assert.Equal(t, "i-test", id)
}
