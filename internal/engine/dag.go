package engine

import (
	"fmt"
	"regexp"
	"sort"
	"time"

	"github.com/theappiary/honeycomb/internal/protocol"
)

// PipelineConfig holds the fully resolved pipeline configuration.
type PipelineConfig struct {
	Name               string
	Description        string
	Entry              protocol.Stage
	Stages             map[protocol.Stage]StageConfig
	Order              []protocol.Stage // topological sort of on_success edges
	DefaultRunner      string           // default runner for prompt stages
	DefaultModel       string           // default model for prompt stages
	DefaultEndpoint    string           // default API endpoint for openai runner
	DefaultMaxRetries  int              // pipeline-level default
	DefaultWorktreeTTL time.Duration    // age after which idle worktrees are reaped (0 disables automated reaping)
	DefaultVerbose     bool             // pipeline-level default for artifact capture
}

// StageConfig defines a single pipeline stage.
type StageConfig struct {
	Description string
	Prompt      string
	Runner      string
	Model       string
	Endpoint    string
	Command     string
	Args        []string
	OnSuccess   []protocol.Stage
	OnFailure   []protocol.Stage
	Routing     []RoutingRule
	ExitCodes   map[int]string
	// Gates is the ordered list of review gates attached to this stage. Empty
	// means the stage has no gate (auto-approve on completion). One gate
	// preserves the original single-gate behaviour; two or more are
	// dispatched serially in order — each must approve before the next runs.
	Gates      []GateConfig
	Worktree   bool
	Verbose    bool
	Timeout    time.Duration
	MaxRetries int
	// Knowledge controls whether the broker prepends compound-knowledge
	// "prior art" to this stage's assignment body before posting. Zero value
	// (Enabled=false) opts out; pipeline defaults populate sensible values
	// for the built-in stages when the TOML omits the block.
	Knowledge KnowledgeConfig
	// Kind classifies the stage by how the broker drives it.
	// StageKindAgent is the historical behaviour: the broker dispatches
	// an agent process. StageKindObservation marks a stage that the
	// broker advances on a BrokerEvent (e.g. EventPROpened) without
	// launching any process. See protocol.StageKind for full semantics.
	//
	// The Go zero value is the empty string, not StageKindAgent —
	// ParseStageKind / convertPipeline resolve an omitted, empty, or
	// whitespace-only field to StageKindAgent at the TOML→engine
	// boundary so pipelines that predate the kind field keep working
	// unchanged. Direct callers that read this field on an unresolved
	// StageConfig must run the same parse step before branching on the
	// value.
	Kind protocol.StageKind
	// Event names the substrate lifecycle event whose arrival completes
	// this stage. Populated only when Kind == StageKindObservation —
	// agent stages never have an Event. The string values are identical
	// to broker.BrokerEventType values so the broker can convert with a
	// single cast at the engine→broker boundary.
	Event protocol.ObservationEvent
}

// KnowledgeConfig controls prior-art injection for a stage. When Enabled is
// true, the broker fetches up to Limit recent articles from the repo's
// knowledge newsgroup (filtered by Types when non-empty) and prepends a
// "# Prior art" Markdown section to the stage's assignment body.
//
// Types holds canonical knowledge-type tokens (protocol.KnowledgeTypePattern
// / Trap / ArchitecturalTruth). An empty Types slice means "all types".
//
// Limit caps the number of articles returned across all requested types.
// Zero (or negative) means "injection disabled" regardless of Enabled — the
// broker must defend against a misconfigured stage silently posting with no
// prior art when the author expected some.
type KnowledgeConfig struct {
	Enabled bool
	Types   []string
	Limit   int
	// Method is the retrieval strategy: "recency" (default, the legacy
	// path) walks the knowledge newsgroup newest-first; "semantic"
	// embeds the ticket body and queries the configured vector store
	// for the top-k similar articles. Empty preserves recency
	// behaviour exactly. The broker's KnowledgeMethod* constants
	// pin the wire vocabulary; toml.decodeKnowledge rejects unknown
	// values at parse time.
	Method string
}

// GateConfig defines an optional review gate for a stage.
// In the default (automated) mode, a gate reviewer process is dispatched
// after stage completion; exit 0 = approved, non-zero = rejected.
// When Mode is "manual", no process is launched — the broker waits for
// an operator to call ApproveGate/RejectGate.
type GateConfig struct {
	Mode        string
	Prompt      string
	Description string
	Runner      string
	Model       string
	Endpoint    string
}

// RoutingRule defines a conditional routing edge from a stage.
type RoutingRule struct {
	Condition string
	Target    protocol.Stage
	Reason    string
}

var stageNameRe = regexp.MustCompile(`^[a-z][a-z0-9-]{0,49}$`)

// validateStageName checks that a stage name matches the required pattern.
func validateStageName(name string) error {
	if !stageNameRe.MatchString(name) {
		return fmt.Errorf("invalid stage name %q: must match ^[a-z][a-z0-9-]{0,49}$", name)
	}
	return nil
}

// validateDAG validates the pipeline DAG structure.
func validateDAG(entry protocol.Stage, stages map[protocol.Stage]StageConfig) error {
	// Entry stage must exist.
	if _, ok := stages[entry]; !ok {
		return fmt.Errorf("entry stage %q not found in stages", entry)
	}

	// Validate all stage names.
	for name := range stages {
		if err := validateStageName(string(name)); err != nil {
			return err
		}
	}

	// Validate all edge targets reference defined stages.
	for name, cfg := range stages {
		for _, target := range cfg.OnSuccess {
			if _, ok := stages[target]; !ok {
				return fmt.Errorf("stage %q on_success references undefined stage %q", name, target)
			}
		}
		for _, target := range cfg.OnFailure {
			if _, ok := stages[target]; !ok {
				return fmt.Errorf("stage %q on_failure references undefined stage %q", name, target)
			}
		}
		for _, rule := range cfg.Routing {
			if _, ok := stages[rule.Target]; !ok {
				return fmt.Errorf("stage %q routing references undefined stage %q", name, rule.Target)
			}
		}
	}

	// Check reachability from entry via all edge types (BFS).
	reachable := make(map[protocol.Stage]bool)
	queue := []protocol.Stage{entry}
	reachable[entry] = true
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		cfg := stages[current]
		for _, target := range cfg.OnSuccess {
			if !reachable[target] {
				reachable[target] = true
				queue = append(queue, target)
			}
		}
		for _, target := range cfg.OnFailure {
			if !reachable[target] {
				reachable[target] = true
				queue = append(queue, target)
			}
		}
		for _, rule := range cfg.Routing {
			if !reachable[rule.Target] {
				reachable[rule.Target] = true
				queue = append(queue, rule.Target)
			}
		}
	}
	for name := range stages {
		if !reachable[name] {
			return fmt.Errorf("stage %q is unreachable from entry %q", name, entry)
		}
	}

	// No cycles in on_success edges.
	if err := detectCycles(entry, stages); err != nil {
		return err
	}

	// Reject fan-out: the broker's linear task model cannot handle multiple
	// on_success targets. This will be lifted when the broker supports
	// parallel stage dispatch.
	for name, cfg := range stages {
		if len(cfg.OnSuccess) > 1 {
			return fmt.Errorf("stage %q has %d on_success targets: fan-out is not yet supported", name, len(cfg.OnSuccess))
		}
	}

	// At least one terminal stage (no on_success edges).
	hasTerminal := false
	for _, cfg := range stages {
		if len(cfg.OnSuccess) == 0 {
			hasTerminal = true
			break
		}
	}
	if !hasTerminal {
		return fmt.Errorf("no terminal stage found: at least one stage must have no on_success edges")
	}

	return nil
}

// detectCycles performs DFS cycle detection on on_success edges only.
// Uses white (unvisited), gray (in-progress), black (finished) coloring.
func detectCycles(entry protocol.Stage, stages map[protocol.Stage]StageConfig) error {
	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make(map[protocol.Stage]int)
	for name := range stages {
		color[name] = white
	}

	var dfs func(node protocol.Stage) error
	dfs = func(node protocol.Stage) error {
		color[node] = gray
		for _, target := range stages[node].OnSuccess {
			switch color[target] {
			case gray:
				return fmt.Errorf("cycle detected: on_success edge from %q to %q", node, target)
			case white:
				if err := dfs(target); err != nil {
					return err
				}
			}
		}
		color[node] = black
		return nil
	}

	return dfs(entry)
}

// topoSort performs a topological sort using Kahn's algorithm on on_success edges.
// Only includes stages reachable via on_success from entry.
// Deterministic: tied nodes are sorted alphabetically.
func topoSort(entry protocol.Stage, stages map[protocol.Stage]StageConfig) ([]protocol.Stage, error) {
	// First, find all stages reachable via on_success from entry.
	reachable := make(map[protocol.Stage]bool)
	queue := []protocol.Stage{entry}
	reachable[entry] = true
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		for _, target := range stages[current].OnSuccess {
			if !reachable[target] {
				reachable[target] = true
				queue = append(queue, target)
			}
		}
	}

	// Compute in-degrees for reachable stages.
	inDegree := make(map[protocol.Stage]int)
	for name := range reachable {
		inDegree[name] = 0
	}
	for name := range reachable {
		for _, target := range stages[name].OnSuccess {
			if reachable[target] {
				inDegree[target]++
			}
		}
	}

	// Seed the queue with zero in-degree nodes, sorted alphabetically.
	var ready []protocol.Stage
	for name, deg := range inDegree {
		if deg == 0 {
			ready = append(ready, name)
		}
	}
	sort.Slice(ready, func(i, j int) bool {
		return string(ready[i]) < string(ready[j])
	})

	var order []protocol.Stage
	for len(ready) > 0 {
		node := ready[0]
		ready = ready[1:]
		order = append(order, node)

		// Collect and sort successors for determinism.
		var successors []protocol.Stage
		for _, target := range stages[node].OnSuccess {
			if reachable[target] {
				inDegree[target]--
				if inDegree[target] == 0 {
					successors = append(successors, target)
				}
			}
		}
		sort.Slice(successors, func(i, j int) bool {
			return string(successors[i]) < string(successors[j])
		})
		ready = append(ready, successors...)
	}

	if len(order) != len(reachable) {
		return nil, fmt.Errorf("cycle detected in on_success edges: topological sort incomplete")
	}

	// Append stages reachable only via on_failure/routing edges.
	// These aren't in the happy-path order but must be in the broker's
	// Stages slice so WithTargetStage validation accepts them.
	var extra []protocol.Stage
	for name := range stages {
		if !reachable[name] {
			extra = append(extra, name)
		}
	}
	sort.Slice(extra, func(i, j int) bool {
		return string(extra[i]) < string(extra[j])
	})
	order = append(order, extra...)

	return order, nil
}
