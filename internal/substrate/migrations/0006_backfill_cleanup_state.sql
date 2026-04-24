-- 0006_backfill_cleanup_state.sql
-- Backfills `merge_cleanup_state` for pre-hc-4ni.5 runs that reached a
-- terminal pipeline state before the MergeCleanupAgent existed.
--
-- Background: 0005 added the `merge_cleanup_state` column as nullable
-- and left existing rows at NULL. NULL reads back as
-- CleanupStatePending via sql.NullString, which is the intended
-- semantics for runs that haven't yet observed a merge event. But
-- runs that already reached a terminal pipeline state
-- (completed/failed/cancelled) before the cleanup machinery shipped
-- will never receive an EventPRMerged, so their cleanup_state stays
-- at pending forever. RunsNeedingCleanup filters with
-- `merge_cleanup_state IS NULL OR merge_cleanup_state <> 'complete'`
-- — so every pre-0005 terminal run would be returned on every poll,
-- bloating the retry loop's working set indefinitely.
--
-- This migration marks those historical terminal runs as
-- CleanupStateComplete so they are excluded from the cleanup
-- retry loop. The cleanup phases are no-ops for them anyway: there
-- is no PR to inspect, no knowledge article to copy, and no
-- worktree to reap that the broker is tracking.
--
-- Scope is intentionally narrow:
--
--   - `state IN ('completed','failed','cancelled')` restricts to
--     terminal lifecycle states per internal/broker/task/state.go.
--     Active states (queued/running/gated/routing/pending_merge)
--     are left at NULL so the agent can still drive any PR they
--     eventually produce through the normal cleanup pipeline.
--   - `merge_cleanup_state IS NULL` avoids overwriting any
--     non-pending state the agent may have persisted mid-run
--     (ticket_closed/knowledge_persisted) for a run that happens
--     to be transitioning right as the migration runs.
--   - `JSON_UNQUOTE(JSON_EXTRACT(pr_state, '$.last_state')) <>
--     'merged'` protects the MergeCleanupAgent retry loop. A
--     merged PR whose cleanup phases have not yet run encodes
--     `merge_cleanup_state` as NULL (CleanupStatePending via
--     sql.NullString). RunsNeedingCleanup re-drives those on every
--     tick; marking them 'complete' here would silently skip
--     ticket/knowledge/worktree cleanup for every pre-existing
--     merged run. Runs with `pr_state` NULL, no last_state key,
--     or last_state in ('open','closed') never fired EventPRMerged
--     and so don't need the cleanup pipeline — the COALESCE to ''
--     means those rows pass this predicate. Only 'merged' is
--     excluded.
--
-- Idempotency: the UPDATE is idempotent. A replay hits zero rows
-- because every matching row has already been bumped to 'complete',
-- so the WHERE clause (which requires NULL) excludes them. Safe for
-- the interrupted-upgrade replay path — but note that
-- detectBootstrapVersion still caps at 5 for this migration because
-- it leaves no schema artifact to introspect. The normal apply loop
-- re-runs the UPDATE only if schema_migrations lacks version 6,
-- which is the correct behavior when the row insert never landed.

UPDATE pipeline_runs
SET merge_cleanup_state = 'complete'
WHERE state IN ('completed', 'failed', 'cancelled')
  AND merge_cleanup_state IS NULL
  AND COALESCE(JSON_UNQUOTE(JSON_EXTRACT(pr_state, '$.last_state')), '') <> 'merged';
