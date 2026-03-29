//go:build integration

package broker_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/testutil"
)

func TestDoltStore_UpsertAndActive(t *testing.T) {
	testutil.RequireDolt(t)
	db := testutil.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	err := store.Upsert(ctx, broker.RunRecord{
		RunID: "run-abc", TicketID: "ticket-42",
		State: task.StateRunning, Stage: protocol.StageRefine,
		CreatedAt: now, UpdatedAt: now,
	})
	require.NoError(t, err)

	active, err := store.Active(ctx)
	require.NoError(t, err)
	require.Len(t, active, 1)
	assert.Equal(t, "run-abc", active[0].RunID)
	assert.Equal(t, task.StateRunning, active[0].State)

	err = store.Upsert(ctx, broker.RunRecord{
		RunID: "run-abc", TicketID: "ticket-42",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		CreatedAt: now, UpdatedAt: time.Now().Truncate(time.Second),
	})
	require.NoError(t, err)

	active, err = store.Active(ctx)
	require.NoError(t, err)
	assert.Empty(t, active)
}
