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
		p := PRState{SeenCommentIDs: []string{"IC_kwDO_42"}}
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

	t.Run("populated check fix iterations is non-zero", func(t *testing.T) {
		// Mirrors the CommentIterations branch: an agent that bumped
		// CheckFixIterations on a CI failure but never saw a PR from
		// the poller (e.g. a fresh run whose first signal is the CI
		// failure event itself) must still round-trip through Upsert
		// rather than collapsing to SQL NULL — otherwise the per-check
		// retry budget would silently reset across restarts.
		p := PRState{CheckFixIterations: map[string]int{"build": 1}}
		assert.False(t, p.IsZero())
	})
}

// TestPRState_CheckFixIterationsRoundTrip pins the persistence
// anchor for the PRCheckFixAgent's per-check retry budget. A
// schema/typo regression that drops the field on marshal /
// unmarshal would silently let a perpetually-broken CI step burn
// through unbounded fix attempts on every broker restart.
func TestPRState_CheckFixIterationsRoundTrip(t *testing.T) {
	orig := PRState{
		PRNumber: 10,
		CheckFixIterations: map[string]int{
			"build":         1,
			"unit-tests":    3,
			"lint / golint": 2,
		},
	}
	encoded, err := marshalPRState(orig)
	require.NoError(t, err)
	raw := sql.NullString{Valid: true, String: encoded.(string)}

	got, err := unmarshalPRState(raw)
	require.NoError(t, err)
	assert.Equal(t, 1, got.CheckFixIterations["build"])
	assert.Equal(t, 3, got.CheckFixIterations["unit-tests"])
	assert.Equal(t, 2, got.CheckFixIterations["lint / golint"])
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
			SeenCommentIDs:    []string{"IC_1", "IC_2", "IC_3"},
			SeenReviewIDs:     []string{"PRR_10"},
		}
		got, err := marshalPRState(p)
		require.NoError(t, err)
		s, ok := got.(string)
		require.True(t, ok, "expected string, got %T", got)
		assert.Contains(t, s, `"pr_number":42`)
		assert.Contains(t, s, `"last_state":"open"`)
		assert.Contains(t, s, `"seen_comment_ids":["IC_1","IC_2","IC_3"]`)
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
			SeenCommentIDs:    []string{"IC_1", "IC_2"},
			SeenReviewIDs:     []string{"PRR_100"},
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

	// TestUnmarshalPRState_LegacyNumericIDs (subtest) pins the
	// hc-4ni.17 backward-compatibility shim: existing Dolt rows
	// persisted SeenCommentIDs / SeenReviewIDs as JSON arrays of
	// integers (the int64-keyed translator's encoding). After the
	// flip to GraphQL node-ID strings, the new decoder must accept
	// `[1234, 5678]` and produce `["1234", "5678"]` so the run's
	// dedup row survives the upgrade. It must ALSO raise
	// LegacyIDFormat — without that signal, the stringified numeric
	// IDs would never match the snapshot's node-IDs (which are
	// alphanumeric like "IC_kwDO_...") and every historical
	// comment/review would replay on the next poll. The Translator
	// reads LegacyIDFormat as a baseline-reset trigger; see
	// TestTranslator_LegacyIDFormat_TriggersBaselineReset.
	t.Run("legacy numeric ids decode as stringified and flag legacy format", func(t *testing.T) {
		legacy := `{
			"pr_number": 42,
			"last_state": "open",
			"seen_comment_ids": [101, 102],
			"seen_review_ids": [200]
		}`
		got, err := unmarshalPRState(sql.NullString{Valid: true, String: legacy})
		require.NoError(t, err)
		assert.Equal(t, []string{"101", "102"}, got.SeenCommentIDs,
			"legacy numeric comment IDs must decode as their base-10 string form")
		assert.Equal(t, []string{"200"}, got.SeenReviewIDs,
			"legacy numeric review IDs must decode as their base-10 string form")
		assert.True(t, got.LegacyIDFormat,
			"any numeric id in the persisted row must raise LegacyIDFormat so the next translator pass resets the dedup baseline")
	})

	// Stringified-numeric ids — the residue of an intermediate shim
	// version that converted legacy `[101, 102]` to `["101", "102"]`
	// without raising LegacyIDFormat. On the wire these look modern,
	// but the values are stale REST ids that will never match the
	// snapshot's GraphQL node ids (`IC_kwDO_...`). The decoder MUST
	// surface them as legacy so the translator resets the baseline;
	// otherwise dedup stays poisoned and every historical comment /
	// review re-fires on every subsequent poll forever.
	t.Run("stringified numeric ids flag legacy format", func(t *testing.T) {
		stringifiedLegacy := `{
			"pr_number": 42,
			"last_state": "open",
			"seen_comment_ids": ["101", "102"],
			"seen_review_ids": ["200"]
		}`
		got, err := unmarshalPRState(sql.NullString{Valid: true, String: stringifiedLegacy})
		require.NoError(t, err)
		assert.Equal(t, []string{"101", "102"}, got.SeenCommentIDs,
			"already-stringified legacy IDs decode unchanged")
		assert.Equal(t, []string{"200"}, got.SeenReviewIDs)
		assert.True(t, got.LegacyIDFormat,
			"a purely-decimal string id is unambiguously a stringified-legacy REST id and must trigger a baseline reset")
	})

	// String-array form (the post-flip wire shape) must continue to
	// decode unchanged so an upgrade-then-downgrade-then-upgrade
	// roundtrip stays idempotent. Crucially it must NOT raise
	// LegacyIDFormat — otherwise the translator would baseline-reset
	// every poll forever and the broker would never emit comment /
	// review events again.
	t.Run("current string ids decode unchanged without legacy flag", func(t *testing.T) {
		current := `{
			"pr_number": 42,
			"last_state": "open",
			"seen_comment_ids": ["IC_kwDO_101", "IC_kwDO_102"],
			"seen_review_ids": ["PRR_kwDO_200"]
		}`
		got, err := unmarshalPRState(sql.NullString{Valid: true, String: current})
		require.NoError(t, err)
		assert.Equal(t, []string{"IC_kwDO_101", "IC_kwDO_102"}, got.SeenCommentIDs)
		assert.Equal(t, []string{"PRR_kwDO_200"}, got.SeenReviewIDs)
		assert.False(t, got.LegacyIDFormat,
			"pure string-array rows must NOT raise LegacyIDFormat or every poll would baseline-reset forever")
	})

	// Heterogeneous mixed-shape arrays: a row written across the
	// upgrade boundary could legitimately carry one shape today and
	// the other tomorrow. The decoder must normalise both into the
	// string form so dedup keeps working without manual repair, and
	// MUST raise LegacyIDFormat — even one numeric item means the
	// dedup namespace is partially wrong and a baseline reset is
	// the only safe response.
	t.Run("mixed numeric and string ids normalise to strings and flag legacy", func(t *testing.T) {
		mixed := `{
			"pr_number": 42,
			"seen_comment_ids": [101, "IC_kwDO_102"]
		}`
		got, err := unmarshalPRState(sql.NullString{Valid: true, String: mixed})
		require.NoError(t, err)
		assert.Equal(t, []string{"101", "IC_kwDO_102"}, got.SeenCommentIDs)
		assert.True(t, got.LegacyIDFormat,
			"any numeric item — even alongside string items — must raise LegacyIDFormat")
	})

	// Garbage in the array (object, bool, null) should surface as a
	// decode error rather than silently dropping. PRState is a dedup
	// baseline; quietly losing entries would re-fire historical
	// activity on the next poll.
	t.Run("non-scalar id rejects with field context", func(t *testing.T) {
		bad := `{"seen_comment_ids": [101, {"not": "scalar"}]}`
		_, err := unmarshalPRState(sql.NullString{Valid: true, String: bad})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "seen_comment_ids[1]",
			"error must point at the offending index so an operator can locate the bad row")
	})
}
