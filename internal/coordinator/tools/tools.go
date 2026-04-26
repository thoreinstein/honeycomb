package tools

import (
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/firebase/genkit/go/ai"
	"github.com/firebase/genkit/go/genkit"
	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/coordinator"
	"github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/worktree"
)

// Register creates and registers the observability and action tools with
// Genkit and returns them as a ToolSet for the coordinator.
//
// Two families of tools are registered:
//
//   - Read tools (list_runs, get_run, get_stage_output, get_gate_verdict,
//     tail_logs) — side-effect-free queries the model invokes directly.
//   - Action tools (retry_stage, reroute, approve_gate, reject_gate,
//     cancel_pipeline, start_pipeline) — proposal wrappers. Invoking one
//     does not perform the action. It returns a structured payload that
//     the chatter recognizes as a ToolProposal and surfaces to the TUI
//     for human confirmation. Side effects happen only after the user
//     confirms in the TUI.
//
// wtMgr and worktreeStages are used by get_run to compute the
// resurrectable flag — the model uses that flag to decide whether to
// propose a retry/reroute on a terminal-failed run, or to direct the
// operator to /run instead. Both may be nil; with no worktree manager
// or stage map wired, the helper conservatively reports every failed
// run as resurrectable, mirroring the broker's own short-circuit when
// its manager is unconfigured.
func Register(g *genkit.Genkit, store broker.RunStore, fetcher broker.NNTPFetcher, ring *log.RingHandler, wtMgr *worktree.Manager, worktreeStages map[protocol.Stage]bool) *coordinator.ToolSet {
	return &coordinator.ToolSet{
		Tools: []ai.Tool{
			defineListRuns(g, store),
			defineGetRun(g, store, wtMgr, worktreeStages),
			defineGetStageOutput(g, store, fetcher),
			defineGetGateVerdict(g, store),
			defineTailLogs(g, ring),
			defineRetryStage(g),
			defineReroute(g),
			defineApproveGate(g),
			defineRejectGate(g),
			defineCancelPipeline(g),
			defineStartPipeline(g),
		},
	}
}

// Response contract:
//
// Tools in this package return one of two top-level shapes, chosen by the
// tool's purpose — read tools use the envelope; action tools use a
// proposal payload. Handlers never return a non-nil Go error from their
// closure; failures are encoded into the response so the model can reason
// about them on the next turn instead of the whole chat aborting.
//
// Read-tool envelope (list_runs, get_run, tail_logs, get_metrics, …):
//
//	{"result": <payload>}        // on success
//	{"error":  <human message>}  // on failure
//
// Action-tool proposal (retry_stage, approve_gate, cancel_pipeline, …):
// a side-effect-free structure that the coordinator captures as a
// ToolProposal and surfaces to the TUI for operator confirmation. The
// shape is defined by the proposal() helper below and mirrored by
// coordinator.extractToolProposal — keep the two in sync:
//
//	{"action": "<name>", "params": {...}, "description": "<text>"}
//
// An action tool that needs to report a validation failure uses the
// read-tool envelope's "error" key; proposals never carry error fields,
// so the chatter's extractor won't mistake an error envelope for an
// action the operator should confirm.

// okResult wraps a success value in the standard envelope.
func okResult(v any) any {
	return map[string]any{"result": v}
}

// errResult wraps an error in the standard envelope, prefixing it with the
// operation name so callers (and logs) see the context of the failure rather
// than a bare underlying error.
func errResult(op string, err error) any {
	return map[string]any{"error": fmt.Errorf("%s: %w", op, err).Error()}
}

// errMsg wraps a formatted message (no underlying error) in the standard
// envelope.
func errMsg(format string, args ...any) any {
	return map[string]any{"error": fmt.Sprintf(format, args...)}
}

// --- list_runs ---

type listRunsInput struct {
	TicketID string `json:"ticket_id,omitempty"`
	State    string `json:"state,omitempty"`
	Limit    int    `json:"limit,omitempty"`
}

func defineListRuns(g *genkit.Genkit, store broker.RunStore) ai.Tool {
	return genkit.DefineTool(g, "list_runs", "List pipeline runs, optionally filtered by ticket or state.",
		func(ctx *ai.ToolContext, in *listRunsInput) (any, error) {
			filter := broker.RunFilter{
				TicketID: in.TicketID,
				Limit:    in.Limit,
			}
			if in.Limit <= 0 {
				filter.Limit = 10
			}
			if in.State != "" {
				filter.States = []task.State{task.State(in.State)}
			}

			records, err := store.List(ctx.Context, filter)
			if err != nil {
				return errResult("list runs", err), nil
			}
			return okResult(records), nil
		},
	)
}

// --- get_run ---

type getRunInput struct {
	RunID string `json:"run_id"`
}

// runDetails is the payload shape for get_run, per the hc-2uj.3 contract:
// {state, stage, elapsed, started, stage_history, resurrectable}.
// Elapsed is rendered as a Go duration string (e.g. "5m30s") so the
// model gets a human-readable span without having to subtract timestamps
// itself. "started" uses the run's CreatedAt; when a run is still in
// flight, "elapsed" is computed against time.Now(), otherwise against
// UpdatedAt.
//
// Resurrectable is the coordinator's gate for proposing retry / reroute
// against a terminal-failed run. It is true only when the persisted
// state is StateFailed AND — for stages that operate inside a worktree
// — the conventional branch directory still exists on disk. The model
// must NOT propose a state-changing action against a run whose
// resurrectable is false; instead it should direct the operator to
// `/run <ticket_id>` to start a fresh run. See chat.prompt for the full
// proposal-gating rule.
type runDetails struct {
	State         string               `json:"state"`
	Stage         string               `json:"stage"`
	Started       time.Time            `json:"started"`
	Elapsed       string               `json:"elapsed"`
	StageHistory  []broker.StageRecord `json:"stage_history"`
	Resurrectable bool                 `json:"resurrectable"`
}

// isTerminal reports whether a task state is a terminal one. Mirrors the
// broker's own notion of terminality (see task.State) so "elapsed" stops
// ticking once the run can no longer change.
func isTerminal(s task.State) bool {
	switch s {
	case task.StateCompleted, task.StateFailed, task.StateCancelled:
		return true
	}
	return false
}

// computeResurrectable predicts whether broker.AdoptRunByID would accept
// this run, mirroring its strict-resurrection contract:
//
//   - The persisted state must be StateFailed. Only failed runs are
//     candidates; completed / cancelled runs are intentionally
//     non-resurrectable so the operator starts a fresh run instead.
//   - For stages registered as worktree stages, the conventional branch
//     directory (honeycomb/<run_id>) must exist on disk. A reaped or
//     manually-removed worktree means resurrection cannot reuse the
//     prior work-in-progress and the broker would refuse adoption.
//
// When wtMgr or worktreeStages is nil, the check skips the worktree
// step and returns true for any failed run — this matches the broker's
// own short-circuit when its worktree manager / stage map is
// unconfigured (e.g. in tests), so the coordinator's hint and the
// broker's actual behaviour stay consistent.
func computeResurrectable(rec broker.RunRecord, wtMgr *worktree.Manager, worktreeStages map[protocol.Stage]bool) bool {
	if rec.State != task.StateFailed {
		return false
	}
	if wtMgr == nil || worktreeStages == nil {
		return true
	}
	if !worktreeStages[rec.Stage] {
		return true
	}
	branch := fmt.Sprintf("honeycomb/%s", rec.RunID)
	if _, err := os.Stat(wtMgr.Path(branch)); err != nil {
		return false
	}
	return true
}

func defineGetRun(g *genkit.Genkit, store broker.RunStore, wtMgr *worktree.Manager, worktreeStages map[protocol.Stage]bool) ai.Tool {
	return genkit.DefineTool(g, "get_run", "Get the current state, stage, elapsed time, execution history, and resurrectable flag for a specific run. Resurrectable indicates whether the broker can re-attach a terminal-failed run for retry — when false, the coordinator must direct the user to /run <ticket_id> rather than propose retry / reroute.",
		func(ctx *ai.ToolContext, in *getRunInput) (any, error) {
			rec, err := store.Get(ctx.Context, in.RunID)
			if err != nil {
				return errResult(fmt.Sprintf("get run %q", in.RunID), err), nil
			}

			history, err := store.StageHistory(ctx.Context, in.RunID)
			if err != nil {
				return errResult(fmt.Sprintf("stage history for run %q", in.RunID), err), nil
			}

			end := rec.UpdatedAt
			if !isTerminal(rec.State) {
				end = time.Now()
			}
			elapsed := end.Sub(rec.CreatedAt)
			if elapsed < 0 {
				elapsed = 0
			}

			return okResult(&runDetails{
				State:         string(rec.State),
				Stage:         string(rec.Stage),
				Started:       rec.CreatedAt,
				Elapsed:       elapsed.Round(time.Second).String(),
				StageHistory:  history,
				Resurrectable: computeResurrectable(rec, wtMgr, worktreeStages),
			}), nil
		},
	)
}

// --- get_stage_output ---

type getStageOutputInput struct {
	RunID string `json:"run_id"`
	Stage string `json:"stage"`
}

func defineGetStageOutput(g *genkit.Genkit, store broker.RunStore, fetcher broker.NNTPFetcher) ai.Tool {
	return genkit.DefineTool(g, "get_stage_output", "Retrieve the full output (NNTP article body) of a completed stage.",
		func(ctx *ai.ToolContext, in *getStageOutputInput) (any, error) {
			if fetcher == nil {
				return errMsg("NNTP fetcher not configured"), nil
			}

			history, err := store.StageHistory(ctx.Context, in.RunID)
			if err != nil {
				return errResult(fmt.Sprintf("stage history for run %q", in.RunID), err), nil
			}

			var msgID string
			for _, h := range history {
				if string(h.Stage) == in.Stage && h.ResultMessageID != "" {
					msgID = h.ResultMessageID
					break
				}
			}

			if msgID == "" {
				return errMsg("no output found for stage %q in run %q", in.Stage, in.RunID), nil
			}

			art, err := fetcher.Fetch(ctx.Context, msgID)
			if err != nil {
				return errResult(fmt.Sprintf("fetch article %s", msgID), err), nil
			}

			// Truncate at 10,000 characters to protect context window.
			const maxLen = 10000
			body := art.Body
			if len(body) > maxLen {
				body = body[:maxLen] + "\n\n[... TRUNCATED ...]"
			}

			return okResult(body), nil
		},
	)
}

// --- get_gate_verdict ---

type getGateVerdictInput struct {
	RunID string `json:"run_id"`
	Stage string `json:"stage"`
}

// gateVerdictResult is the payload shape for get_gate_verdict, per the
// hc-2uj.3 contract: {verdict, categories, findings, raw}.
//
//   - verdict    — "PASS", "FAIL", or "" when no verdict was recorded.
//   - categories — parsed from the "CATEGORIES:" footer line in the
//     reviewer's rationale; empty on PASS or when absent.
//   - findings   — per-dimension finding lines (bullets beginning with "- ")
//     extracted from the rationale so the coordinator can quote them
//     without fetching the full article body.
//   - raw        — the underlying broker.Verdict, preserved so callers that
//     need Message-ID, gate index, or the untouched rationale can still
//     reach them without a second round-trip.
type gateVerdictResult struct {
	Verdict    string         `json:"verdict"`
	Categories []string       `json:"categories"`
	Findings   []string       `json:"findings"`
	Raw        broker.Verdict `json:"raw"`
}

// parseVerdictCategories pulls the "CATEGORIES:" footer out of a reviewer's
// rationale and returns the category tokens as a whitespace-trimmed list.
// Matching is case-insensitive on the leading "CATEGORIES:" marker; tokens
// themselves are returned in the case the reviewer wrote them (reviewers
// conventionally use lower_snake_case like `spec_issues`, but no
// normalization is applied — callers that need case-insensitive matching
// must handle it). Empty input, an absent line, or an empty list after the
// colon all yield a nil slice so the payload renders as `"categories":
// null`/`[]` instead of a noisy `[""]`.
func parseVerdictCategories(rationale string) []string {
	for _, line := range strings.Split(rationale, "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(strings.ToUpper(trimmed), "CATEGORIES:") {
			continue
		}
		rest := strings.TrimSpace(trimmed[len("CATEGORIES:"):])
		if rest == "" {
			return nil
		}
		var out []string
		for _, part := range strings.Split(rest, ",") {
			if p := strings.TrimSpace(part); p != "" {
				out = append(out, p)
			}
		}
		return out
	}
	return nil
}

// parseVerdictFindings extracts bullet-style findings from a reviewer's
// rationale. The review prompt structure is dimension-level headings
// followed by "- finding" bullets (see .honeycomb/prompts/review.md);
// we collect every such bullet across all dimensions. Leading markers
// ("- " or "* ") are stripped, blank bullets are skipped, and whitespace
// is trimmed. Returns nil when no findings are present so the payload
// stays quiet rather than emitting `[""]`.
func parseVerdictFindings(rationale string) []string {
	var out []string
	for _, line := range strings.Split(rationale, "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "- ") && !strings.HasPrefix(trimmed, "* ") {
			continue
		}
		finding := strings.TrimSpace(trimmed[2:])
		if finding == "" {
			continue
		}
		out = append(out, finding)
	}
	return out
}

func defineGetGateVerdict(g *genkit.Genkit, store broker.RunStore) ai.Tool {
	return genkit.DefineTool(g, "get_gate_verdict", "Retrieve the most recent gate verdict for a stage, returning verdict (PASS/FAIL), parsed categories and findings, plus the raw record.",
		func(ctx *ai.ToolContext, in *getGateVerdictInput) (any, error) {
			// Find the current or most recent gate index for this stage.
			rec, err := store.Get(ctx.Context, in.RunID)
			if err != nil {
				return errResult(fmt.Sprintf("get run %q", in.RunID), err), nil
			}

			gateIndex := rec.GateIndex
			// If we're not currently on the requested stage, we might need to find
			// the index from history, but GateVerdict usually wants the index.
			// For simplicity, we'll try with the current index first, or if the
			// stage matches, we use that.
			if string(rec.Stage) != in.Stage {
				// Search history for the most recent execution of this stage
				// and use its gate index. StageHistory's contract is
				// DESC-by-StartedAt, but comparing StartedAt explicitly keeps
				// this correct if that ordering ever changes.
				history, err := store.StageHistory(ctx.Context, in.RunID)
				if err != nil {
					return errResult(fmt.Sprintf("stage history for run %q", in.RunID), err), nil
				}
				found := false
				var latestStartedAt time.Time
				for _, h := range history {
					if string(h.Stage) != in.Stage {
						continue
					}
					if !found || h.StartedAt.After(latestStartedAt) {
						gateIndex = h.GateIndex
						latestStartedAt = h.StartedAt
						found = true
					}
				}
				if !found {
					return errMsg("stage %q not found in run %q", in.Stage, in.RunID), nil
				}
			}

			verdict, err := store.GateVerdict(ctx.Context, in.RunID, protocol.Stage(in.Stage), gateIndex)
			if err != nil {
				return errResult(fmt.Sprintf("gate verdict for run %q stage %q index %d", in.RunID, in.Stage, gateIndex), err), nil
			}

			return okResult(&gateVerdictResult{
				Verdict:    verdict.Result,
				Categories: parseVerdictCategories(verdict.Rationale),
				Findings:   parseVerdictFindings(verdict.Rationale),
				Raw:        verdict,
			}), nil
		},
	)
}

// --- tail_logs ---

// tailLogsDefaultLimit is the default cap on records returned when the
// caller doesn't specify `limit`. Matches the hc-2uj.3 contract.
const tailLogsDefaultLimit = 50

// tailLogsInput matches the hc-2uj.3 contract:
//
//	tail_logs(run_id?, since?, level?=info, limit?=50) → [log record]
//
// `Since` is an RFC3339 timestamp string; records with a timestamp strictly
// before it are filtered out. Parsing happens inside the handler so a
// malformed value yields a predictable error envelope rather than a
// validation failure on Genkit's side.
type tailLogsInput struct {
	RunID string `json:"run_id,omitempty"`
	Since string `json:"since,omitempty"`
	Level string `json:"level,omitempty"`
	Limit int    `json:"limit,omitempty"`
}

func defineTailLogs(g *genkit.Genkit, ring *log.RingHandler) ai.Tool {
	return genkit.DefineTool(g, "tail_logs", "Retrieve the most recent log entries, optionally filtered by run ID, minimum level, or since timestamp (RFC3339).",
		func(ctx *ai.ToolContext, in *tailLogsInput) (any, error) {
			if ring == nil {
				return errMsg("log ring handler not configured"), nil
			}

			minLevel := slog.LevelInfo
			if in.Level != "" {
				switch strings.ToUpper(in.Level) {
				case "DEBUG":
					minLevel = slog.LevelDebug
				case "INFO":
					minLevel = slog.LevelInfo
				case "WARN", "WARNING":
					minLevel = slog.LevelWarn
				case "ERROR":
					minLevel = slog.LevelError
				}
			}

			var since time.Time
			if in.Since != "" {
				parsed, err := time.Parse(time.RFC3339, in.Since)
				if err != nil {
					return errResult("parse since", err), nil
				}
				since = parsed
			}

			records := ring.Records(minLevel)

			// Filter by RunID if provided. The ring pre-renders with slog's
			// TextHandler, so attributes appear as `run_id=<id>` (unquoted
			// when the id has no special chars — always the case for our
			// run-<hash> format) or `run_id="<id>"` when they do. A plain
			// substring search would let `R1` match `R10`/`R100`, so anchor
			// each pattern on whitespace/start/end so the id ends on a real
			// attribute boundary.
			if in.RunID != "" {
				quotedID := regexp.QuoteMeta(in.RunID)
				unquoted := regexp.MustCompile(`(^|\s)run_id=` + quotedID + `(\s|$)`)
				quoted := regexp.MustCompile(`(^|\s)run_id="` + quotedID + `"`)
				var filtered []log.RenderedRecord
				for _, r := range records {
					if unquoted.MatchString(r.Message) || quoted.MatchString(r.Message) {
						filtered = append(filtered, r)
					}
				}
				records = filtered
			}

			// Filter by since if provided. Records before `since` are dropped;
			// records at or after it are kept. Applied after RunID so the limit
			// only counts records the caller actually asked for.
			if !since.IsZero() {
				var filtered []log.RenderedRecord
				for _, r := range records {
					if !r.Time.Before(since) {
						filtered = append(filtered, r)
					}
				}
				records = filtered
			}

			// Apply limit — default 50 per the ticket contract.
			limit := in.Limit
			if limit <= 0 {
				limit = tailLogsDefaultLimit
			}
			if len(records) > limit {
				records = records[len(records)-limit:]
			}

			return okResult(records), nil
		},
	)
}

// --- Action tools ---
//
// Action tools are proposal wrappers. Invoking one does not mutate
// pipeline state. Each handler returns a payload shaped like the
// coordinator.ToolProposal contract:
//
//	{
//	  "action":      "<action name>",
//	  "params":      { ... action-specific params ... },
//	  "description": "<human-readable one-liner>"
//	}
//
// The chatter recognizes this shape in genkit_chatter.go and captures it
// onto the ChatResponse as a ToolProposal. The TUI then renders a
// confirmation prompt and performs the action only on user approval.
//
// The same payload is returned as the tool response to the model so the
// model can compose a final user-facing reply that mentions the pending
// proposal — matching the semantics of a read tool from the model's point
// of view.
//
// Action tool handlers perform no I/O, but they can still reject invalid
// inputs (for example, empty or whitespace-only required arguments). On
// success they return the proposal payload shown above; on validation
// failure they return the standard error envelope (`{"error": ...}`),
// which the chatter surfaces to the model so it can apologise and retry
// or ask the user for the missing value.

// proposal builds the standard proposal payload for an action tool. The
// action/params/description triple mirrors the coordinator.ToolProposal
// contract exactly so the chatter's extractor and the TUI's executor can
// stay in lockstep.
func proposal(action, description string, params map[string]string) map[string]any {
	p := map[string]any{}
	for k, v := range params {
		p[k] = v
	}
	return map[string]any{
		"action":      action,
		"params":      p,
		"description": description,
	}
}

// --- retry_stage ---

type retryStageInput struct {
	Stage string `json:"stage"`
}

func defineRetryStage(g *genkit.Genkit) ai.Tool {
	return genkit.DefineTool(g, "retry_stage",
		"Propose retrying a specific pipeline stage. Requires user confirmation before the retry executes.",
		func(_ *ai.ToolContext, in *retryStageInput) (any, error) {
			stage := strings.TrimSpace(in.Stage)
			if stage == "" {
				return errMsg("retry_stage: stage is required"), nil
			}
			return proposal(
				"retry_stage",
				fmt.Sprintf("Retry the %s stage", stage),
				map[string]string{"stage": stage},
			), nil
		},
	)
}

// --- reroute ---

type rerouteInput struct {
	Stage string `json:"stage"`
}

func defineReroute(g *genkit.Genkit) ai.Tool {
	return genkit.DefineTool(g, "reroute",
		"Propose rerouting the pipeline to a different stage. Requires user confirmation before the reroute executes.",
		func(_ *ai.ToolContext, in *rerouteInput) (any, error) {
			stage := strings.TrimSpace(in.Stage)
			if stage == "" {
				return errMsg("reroute: stage is required"), nil
			}
			return proposal(
				"reroute",
				fmt.Sprintf("Reroute to the %s stage", stage),
				map[string]string{"stage": stage},
			), nil
		},
	)
}

// --- approve_gate ---

// actionNoParams is the empty input for action tools that take no params.
// Genkit requires a concrete input type so we define a named empty struct
// rather than reusing `struct{}` ad hoc; the JSON schema surfaces as an
// empty object to the model.
type actionNoParams struct{}

func defineApproveGate(g *genkit.Genkit) ai.Tool {
	return genkit.DefineTool(g, "approve_gate",
		"Propose approving the current gate review. Requires user confirmation before the approval is recorded.",
		func(_ *ai.ToolContext, _ *actionNoParams) (any, error) {
			return proposal(
				"approve_gate",
				"Approve the current gate review",
				nil,
			), nil
		},
	)
}

// --- reject_gate ---

func defineRejectGate(g *genkit.Genkit) ai.Tool {
	return genkit.DefineTool(g, "reject_gate",
		"Propose rejecting the current gate review. Requires user confirmation before the rejection is recorded.",
		func(_ *ai.ToolContext, _ *actionNoParams) (any, error) {
			return proposal(
				"reject_gate",
				"Reject the current gate review",
				nil,
			), nil
		},
	)
}

// --- cancel_pipeline ---

func defineCancelPipeline(g *genkit.Genkit) ai.Tool {
	return genkit.DefineTool(g, "cancel_pipeline",
		"Propose cancelling the currently running pipeline. Requires user confirmation before the cancellation executes.",
		func(_ *ai.ToolContext, _ *actionNoParams) (any, error) {
			return proposal(
				"cancel_pipeline",
				"Cancel the running pipeline",
				nil,
			), nil
		},
	)
}

// --- start_pipeline ---

type startPipelineInput struct {
	TicketID string `json:"ticket_id"`
}

func defineStartPipeline(g *genkit.Genkit) ai.Tool {
	return genkit.DefineTool(g, "start_pipeline",
		"Propose starting a new pipeline run for a ticket. Requires user confirmation before the pipeline starts.",
		func(_ *ai.ToolContext, in *startPipelineInput) (any, error) {
			ticket := strings.TrimSpace(in.TicketID)
			if ticket == "" {
				return errMsg("start_pipeline: ticket_id is required"), nil
			}
			return proposal(
				"start_pipeline",
				fmt.Sprintf("Start a pipeline for ticket %s", ticket),
				map[string]string{"ticket_id": ticket},
			), nil
		},
	)
}
