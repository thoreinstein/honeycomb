package broker

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

func TestPRState_IsZero(t *testing.T) {
	t.Run("zero value is zero", func(t *testing.T) {
		var p PRState
		assert.True(t, p.IsZero())
	})

	t.Run("populated PRNumber is non-zero", func(t *testing.T) {
		p := PRState{PRNumber: 1}
		assert.False(t, p.IsZero())
	})

	t.Run("populated comment ids are non-zero", func(t *testing.T) {
		p := PRState{SeenCommentIDs: []int64{42}}
		assert.False(t, p.IsZero())
	})

	t.Run("populated comment iterations is non-zero", func(t *testing.T) {
		// A PRState carrying only loop-guard iteration counts still
		// needs to serialize through Upsert — otherwise an agent that
		// processed a comment (bumping the counter) but never saw the
		// PR from the poller (e.g. tests, cold start) would round-trip
		// as SQL NULL and lose the guard.
		p := PRState{CommentIterations: map[string]int{"12345": 1}}
		assert.False(t, p.IsZero())
	})
}

func TestPRState_LoopGuard(t *testing.T) {
	// Confirms CommentIterations survives marshal → unmarshal through
	// the pr_state JSON column. This is the persistence anchor for the
	// PR Comments Agent's 2-round limit; without a round-trip test a
	// schema/typo regression could silently reset counters on every
	// broker restart.
	orig := PRState{
		PRNumber: 10,
		CommentIterations: map[string]int{
			"99":  1,
			"100": 2,
		},
	}
	encoded, err := marshalPRState(orig)
	require.NoError(t, err)
	raw := sql.NullString{Valid: true, String: encoded.(string)}

	got, err := unmarshalPRState(raw)
	require.NoError(t, err)
	assert.Equal(t, 1, got.CommentIterations["99"])
	assert.Equal(t, 2, got.CommentIterations["100"])
}

func TestMarshalPRState(t *testing.T) {
	t.Run("zero value marshals to nil for NULL", func(t *testing.T) {
		got, err := marshalPRState(PRState{})
		require.NoError(t, err)
		assert.Nil(t, got, "zero PRState should produce SQL NULL (nil)")
	})

	t.Run("populated value marshals to JSON string", func(t *testing.T) {
		p := PRState{
			PRNumber:          42,
			LastState:         "open",
			LastObservedUpdAt: time.Date(2026, 4, 22, 10, 0, 0, 0, time.UTC),
			SeenCommentIDs:    []int64{1, 2, 3},
			SeenReviewIDs:     []int64{10},
		}
		got, err := marshalPRState(p)
		require.NoError(t, err)
		s, ok := got.(string)
		require.True(t, ok, "expected string, got %T", got)
		assert.Contains(t, s, `"pr_number":42`)
		assert.Contains(t, s, `"last_state":"open"`)
		assert.Contains(t, s, `"seen_comment_ids":[1,2,3]`)
	})
}

func TestUnmarshalPRState(t *testing.T) {
	t.Run("NULL produces zero PRState", func(t *testing.T) {
		got, err := unmarshalPRState(sql.NullString{})
		require.NoError(t, err)
		assert.True(t, got.IsZero())
	})

	t.Run("empty string produces zero PRState", func(t *testing.T) {
		got, err := unmarshalPRState(sql.NullString{Valid: true, String: ""})
		require.NoError(t, err)
		assert.True(t, got.IsZero())
	})

	t.Run("round-trip preserves fields", func(t *testing.T) {
		orig := PRState{
			PRNumber:          42,
			LastState:         "merged",
			LastObservedUpdAt: time.Date(2026, 4, 22, 10, 0, 0, 0, time.UTC),
			SeenCommentIDs:    []int64{1, 2},
			SeenReviewIDs:     []int64{100},
		}
		encoded, err := marshalPRState(orig)
		require.NoError(t, err)
		raw := sql.NullString{Valid: true, String: encoded.(string)}

		got, err := unmarshalPRState(raw)
		require.NoError(t, err)
		assert.Equal(t, orig.PRNumber, got.PRNumber)
		assert.Equal(t, orig.LastState, got.LastState)
		assert.True(t, orig.LastObservedUpdAt.Equal(got.LastObservedUpdAt))
		assert.Equal(t, orig.SeenCommentIDs, got.SeenCommentIDs)
		assert.Equal(t, orig.SeenReviewIDs, got.SeenReviewIDs)
	})

	t.Run("malformed JSON returns wrapped error", func(t *testing.T) {
		_, err := unmarshalPRState(sql.NullString{Valid: true, String: "{broken"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "decode pr_state")
	})
}
