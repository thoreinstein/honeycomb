package coordinator_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/coordinator"
	"github.com/theappiary/honeycomb/internal/protocol"
)

func TestNoopCoordinator_ReturnsError(t *testing.T) {
	c := &coordinator.NoopCoordinator{}
	decision, err := c.Route(context.Background(), coordinator.RoutingRequest{
		TaskID:      "run-abc",
		TicketID:    "ticket-42",
		FailedStage: protocol.StageRefine,
		ExitCode:    1,
		Stages:      []protocol.Stage{protocol.StageRefine, protocol.StageAnalyze},
	})
	require.Error(t, err)
	assert.ErrorIs(t, err, coordinator.ErrNoCoordinator)
	assert.Equal(t, coordinator.RoutingDecision{}, decision)
}
