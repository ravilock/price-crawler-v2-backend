package services

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPublicationAlertRouting(t *testing.T) {
	require.Contains(t, jobRoutingKeys(), "publication.alert")
	require.True(t, validJobRoutingKey("publication.alert"))
	require.False(t, validJobRoutingKey("unknown"))
}
