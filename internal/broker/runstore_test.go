package broker

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

func TestNoopRunStore_Upsert(t *testing.T) {
	store := &NoopRunStore{}
	err := store.Upsert(context.Background(), RunRecord{
		RunID:    "run-abc",
		TicketID: "ticket-42",
		State:    task.StateRunning,
		Stage:    protocol.StageRefine,
	})
	assert.NoError(t, err)
}

func TestNoopRunStore_Active(t *testing.T) {
	store := &NoopRunStore{}
	records, err := store.Active(context.Background())
	assert.NoError(t, err)
	assert.Empty(t, records)
}
