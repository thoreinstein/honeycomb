package tools

import (
	"fmt"
	"log/slog"
	"strings"

	"github.com/firebase/genkit/go/ai"
	"github.com/firebase/genkit/go/genkit"
	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/coordinator"
	"github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// Register creates and registers all five observability tools with Genkit
// and returns them as a ToolSet for the coordinator.
func Register(g *genkit.Genkit, store broker.RunStore, fetcher broker.NNTPFetcher, ring *log.RingHandler) *coordinator.ToolSet {
	return &coordinator.ToolSet{
		Tools: []ai.Tool{
			defineListRuns(g, store),
			defineGetRun(g, store),
			defineGetStageOutput(g, store, fetcher),
			defineGetGateVerdict(g, store),
			defineTailLogs(g, ring),
		},
	}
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
				return nil, err
			}
			return map[string]any{"result": records}, nil
		},
	)
}

// --- get_run ---

type getRunInput struct {
	RunID string `json:"run_id"`
}

type runDetails struct {
	Record  broker.RunRecord     `json:"record"`
	History []broker.StageRecord `json:"history"`
}

func defineGetRun(g *genkit.Genkit, store broker.RunStore) ai.Tool {
	return genkit.DefineTool(g, "get_run", "Get the current state and execution history of a specific run.",
		func(ctx *ai.ToolContext, in *getRunInput) (any, error) {
			rec, err := store.Get(ctx.Context, in.RunID)
			if err != nil {
				return nil, err
			}

			history, err := store.StageHistory(ctx.Context, in.RunID)
			if err != nil {
				return nil, err
			}

			return map[string]any{
				"result": &runDetails{
					Record:  rec,
					History: history,
				},
			}, nil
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
				return nil, fmt.Errorf("NNTP fetcher not configured")
			}

			history, err := store.StageHistory(ctx.Context, in.RunID)
			if err != nil {
				return nil, err
			}

			var msgID string
			for _, h := range history {
				if string(h.Stage) == in.Stage && h.ResultMessageID != "" {
					msgID = h.ResultMessageID
					break
				}
			}

			if msgID == "" {
				return nil, fmt.Errorf("no output found for stage %q in run %q", in.Stage, in.RunID)
			}

			art, err := fetcher.Fetch(ctx.Context, msgID)
			if err != nil {
				return nil, err
			}

			// Truncate at 10,000 characters to protect context window.
			const maxLen = 10000
			body := art.Body
			if len(body) > maxLen {
				body = body[:maxLen] + "\n\n[... TRUNCATED ...]"
			}

			return map[string]any{"result": body}, nil
		},
	)
}

// --- get_gate_verdict ---

type getGateVerdictInput struct {
	RunID string `json:"run_id"`
	Stage string `json:"stage"`
}

func defineGetGateVerdict(g *genkit.Genkit, store broker.RunStore) ai.Tool {
	return genkit.DefineTool(g, "get_gate_verdict", "Retrieve the most recent gate verdict (pass/fail and rationale) for a stage.",
		func(ctx *ai.ToolContext, in *getGateVerdictInput) (any, error) {
			// Find the current or most recent gate index for this stage.
			rec, err := store.Get(ctx.Context, in.RunID)
			if err != nil {
				return nil, err
			}

			gateIndex := rec.GateIndex
			// If we're not currently on the requested stage, we might need to find
			// the index from history, but GateVerdict usually wants the index.
			// For simplicity, we'll try with the current index first, or if the
			// stage matches, we use that.
			if string(rec.Stage) != in.Stage {
				// Search history for the highest gate index for this stage.
				history, err := store.StageHistory(ctx.Context, in.RunID)
				if err != nil {
					return nil, err
				}
				found := false
				for _, h := range history {
					if string(h.Stage) == in.Stage {
						gateIndex = h.GateIndex
						found = true
						break
					}
				}
				if !found {
					return nil, fmt.Errorf("stage %q not found in run %q", in.Stage, in.RunID)
				}
			}

			verdict, err := store.GateVerdict(ctx.Context, in.RunID, protocol.Stage(in.Stage), gateIndex)
			if err != nil {
				return nil, err
			}

			return map[string]any{"result": &verdict}, nil
		},
	)
}

// --- tail_logs ---

type tailLogsInput struct {
	RunID string `json:"run_id,omitempty"`
	Level string `json:"level,omitempty"`
	Limit int    `json:"limit,omitempty"`
}

func defineTailLogs(g *genkit.Genkit, ring *log.RingHandler) ai.Tool {
	return genkit.DefineTool(g, "tail_logs", "Retrieve the most recent log entries, optionally filtered by run ID or level.",
		func(ctx *ai.ToolContext, in *tailLogsInput) (any, error) {
			if ring == nil {
				return nil, fmt.Errorf("log ring handler not configured")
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

			records := ring.Records(minLevel)

			// Filter by RunID if provided.
			if in.RunID != "" {
				var filtered []log.RenderedRecord
				for _, r := range records {
					// RingHandler pre-renders logs using TextHandler, which includes
					// attributes like run_id=...
					if strings.Contains(r.Message, fmt.Sprintf("run_id=%s", in.RunID)) ||
						strings.Contains(r.Message, fmt.Sprintf("run_id:\"%s\"", in.RunID)) {
						filtered = append(filtered, r)
					}
				}
				records = filtered
			}

			// Apply limit.
			limit := in.Limit
			if limit <= 0 {
				limit = 20
			}
			if len(records) > limit {
				records = records[len(records)-limit:]
			}

			return map[string]any{"result": records}, nil
		},
	)
}
