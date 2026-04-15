package engine

import (
	"embed"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/protocol"
)

//go:embed defaults/pipeline.toml
var defaultPipelineFS embed.FS

// Engine ties together TOML parsing and DAG validation to produce a
// fully resolved PipelineConfig.
type Engine struct {
	cfg *config.Config
}

// New creates an Engine with the given config.
func New(cfg *config.Config) *Engine {
	return &Engine{cfg: cfg}
}

// Resolve loads, parses, validates, and sorts a pipeline configuration.
// It looks for .honeycomb/pipeline.toml by walking parents from workDir,
// falling back to the embedded default pipeline.
func (e *Engine) Resolve(workDir string) (*PipelineConfig, error) {
	data, rootDir, err := loadPipelineData(workDir)
	if err != nil {
		return nil, fmt.Errorf("load pipeline: %w", err)
	}

	pt, err := parsePipelineFile(data)
	if err != nil {
		return nil, fmt.Errorf("parse pipeline: %w", err)
	}

	pc, err := convertPipeline(pt, rootDir)
	if err != nil {
		return nil, fmt.Errorf("convert pipeline: %w", err)
	}

	if err := validateDAG(pc.Entry, pc.Stages); err != nil {
		return nil, fmt.Errorf("validate pipeline: %w", err)
	}

	order, err := topoSort(pc.Entry, pc.Stages)
	if err != nil {
		return nil, fmt.Errorf("sort pipeline: %w", err)
	}
	pc.Order = order

	return pc, nil
}

// loadPipelineData finds a pipeline file on disk or falls back to the
// embedded default. Returns the data and the root directory (parent of
// .honeycomb/) for resolving relative paths. For embedded defaults,
// rootDir is workDir.
func loadPipelineData(workDir string) ([]byte, string, error) {
	path := findPipelineFile(workDir)
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, "", fmt.Errorf("read %s: %w", path, err)
		}
		// Root is the parent of .honeycomb/ which is the grandparent of the file.
		rootDir := filepath.Dir(filepath.Dir(path))
		return data, rootDir, nil
	}

	data, err := defaultPipelineFS.ReadFile("defaults/pipeline.toml")
	if err != nil {
		return nil, "", fmt.Errorf("read embedded default pipeline: %w", err)
	}
	return data, workDir, nil
}

// findPipelineFile walks from startDir upward, looking for
// .honeycomb/pipeline.toml. Returns the path of the first match,
// or empty string if none found.
func findPipelineFile(startDir string) string {
	dir := startDir
	for {
		candidate := filepath.Join(dir, ".honeycomb", "pipeline.toml")
		_, err := os.Stat(candidate)
		if err == nil {
			return candidate
		}
		if !os.IsNotExist(err) {
			return candidate // stop walking; let caller surface the real error
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			return "" // reached filesystem root
		}
		dir = parent
	}
}

// convertPipeline transforms a pipelineTOML into a PipelineConfig,
// applying defaults where stage-level values are not set.
func convertPipeline(pt *pipelineTOML, rootDir string) (*PipelineConfig, error) {
	if pt.Pipeline.Entry == "" {
		return nil, fmt.Errorf("pipeline.entry is required")
	}

	defaultTimeout := time.Duration(pt.Defaults.Timeout)
	defaultMaxRetries := pt.Defaults.MaxRetries

	stages := make(map[protocol.Stage]StageConfig, len(pt.Stages))
	for name, st := range pt.Stages {
		// Convert on_success strings to protocol.Stage slice.
		onSuccess := make([]protocol.Stage, len(st.OnSuccess))
		for i, s := range st.OnSuccess {
			onSuccess[i] = protocol.Stage(s)
		}

		// Convert on_failure strings to protocol.Stage slice.
		onFailure := make([]protocol.Stage, len(st.OnFailure))
		for i, s := range st.OnFailure {
			onFailure[i] = protocol.Stage(s)
		}

		// Convert routing rules.
		routing := make([]RoutingRule, len(st.Routing))
		for i, r := range st.Routing {
			routing[i] = RoutingRule{
				Condition: r.Condition,
				Target:    protocol.Stage(r.Target),
				Reason:    r.Reason,
			}
		}

		// Convert exit_codes string keys to int keys.
		var exitCodes map[int]string
		if len(st.ExitCodes) > 0 {
			exitCodes = make(map[int]string, len(st.ExitCodes))
			for k, v := range st.ExitCodes {
				code, err := strconv.Atoi(k)
				if err != nil {
					return nil, fmt.Errorf("stages.%s.exit_codes: key %q is not an integer: %w", name, k, err)
				}
				exitCodes[code] = v
			}
		}

		// Timeout: stage-level overrides default.
		timeout := defaultTimeout
		if time.Duration(st.Timeout) != 0 {
			timeout = time.Duration(st.Timeout)
		}

		// MaxRetries: stage-level overrides default.
		maxRetries := defaultMaxRetries
		if st.MaxRetries != nil {
			maxRetries = *st.MaxRetries
		}

		// Runner: stage-level overrides default.
		runner := pt.Defaults.Runner
		if st.Runner != "" {
			runner = st.Runner
		}

		// Model: stage-level overrides default.
		model := pt.Defaults.Model
		if st.Model != "" {
			model = st.Model
		}

		// Endpoint: stage-level overrides default.
		endpoint := pt.Defaults.Endpoint
		if st.Endpoint != "" {
			endpoint = st.Endpoint
		}

		// Resolve relative prompt paths against the pipeline root directory.
		prompt := st.Prompt
		if prompt != "" && !filepath.IsAbs(prompt) {
			prompt = filepath.Join(rootDir, prompt)
		}

		// Convert gate config.
		var gate *GateConfig
		if st.Gate != nil {
			if st.Gate.Mode != "" && st.Gate.Mode != "manual" {
				return nil, fmt.Errorf("stage %q: invalid gate.mode %q (must be \"manual\" or omitted)", name, st.Gate.Mode)
			}
			gatePrompt := st.Gate.Prompt
			if gatePrompt != "" && !filepath.IsAbs(gatePrompt) {
				gatePrompt = filepath.Join(rootDir, gatePrompt)
			}
			gate = &GateConfig{
				Mode:        st.Gate.Mode,
				Prompt:      gatePrompt,
				Description: st.Gate.Description,
				Runner:      st.Gate.Runner,
				Model:       st.Gate.Model,
				Endpoint:    st.Gate.Endpoint,
			}
		}

		stages[protocol.Stage(name)] = StageConfig{
			Description: st.Description,
			Prompt:      prompt,
			Runner:      runner,
			Model:       model,
			Endpoint:    endpoint,
			Command:     st.Command,
			Args:        st.Args,
			OnSuccess:   onSuccess,
			OnFailure:   onFailure,
			Routing:     routing,
			ExitCodes:   exitCodes,
			Gate:        gate,
			Worktree:    st.Worktree,
			Timeout:     timeout,
			MaxRetries:  maxRetries,
		}
	}

	// Validate: non-command stages must have a prompt and a resolved runner.
	for name, sc := range stages {
		if sc.Command != "" {
			continue
		}
		if sc.Prompt == "" {
			return nil, fmt.Errorf("stage %q has no command and no prompt", name)
		}
		if sc.Runner == "" {
			return nil, fmt.Errorf("stage %q has a prompt but no runner (set defaults.runner or stage-level runner)", name)
		}
	}

	return &PipelineConfig{
		Name:              pt.Pipeline.Name,
		Description:       pt.Pipeline.Description,
		Entry:             protocol.Stage(pt.Pipeline.Entry),
		Stages:            stages,
		DefaultRunner:     pt.Defaults.Runner,
		DefaultModel:      pt.Defaults.Model,
		DefaultEndpoint:   pt.Defaults.Endpoint,
		DefaultMaxRetries: pt.Defaults.MaxRetries,
	}, nil
}

// StageCommand returns a broker.StageCommand function.
// Always returns ("@hc-agent", nil) -- the agent gets everything from its
// assignment article. Stages with an explicit command override bypass
// @hc-agent entirely.
func (e *Engine) StageCommand(pc *PipelineConfig) broker.StageCommand {
	return func(stage protocol.Stage, taskID string) (string, []string) {
		sc, ok := pc.Stages[stage]
		if !ok {
			return "@hc-agent", nil
		}

		// Priority 1: explicit command override (non-agent stages).
		if sc.Command != "" {
			return sc.Command, sc.Args
		}

		// Default: @hc-agent reads assignment from NNTP.
		return "@hc-agent", nil
	}
}

// GateCommand returns a broker.GateCommand function that maps pipeline
// stages to gate review commands. Returns ("", nil) for ungated stages.
func (e *Engine) GateCommand(pc *PipelineConfig) broker.GateCommand {
	return func(stage protocol.Stage, taskID string) (string, []string) {
		sc, ok := pc.Stages[stage]
		if !ok || sc.Gate == nil {
			return "", nil
		}

		// Gate is configured but prompt is missing -- fail closed.
		if sc.Gate.Prompt == "" {
			return "/dev/null", nil
		}

		// Gate uses @hc-agent with --gate flag so VERDICT: FAIL
		// produces a non-zero exit code for the broker.
		return "@hc-agent", []string{"--gate"}
	}
}

// Successors builds the DAG edge map from a PipelineConfig.
// Maps each stage to its single on_success target. Stages with no
// on_success edge (terminal stages) are not in the map.
func (e *Engine) Successors(pc *PipelineConfig) map[protocol.Stage]protocol.Stage {
	succs := make(map[protocol.Stage]protocol.Stage)
	for name, sc := range pc.Stages {
		if len(sc.OnSuccess) == 1 {
			succs[name] = sc.OnSuccess[0]
		}
	}
	return succs
}

// WorktreeStages returns a map of stages that have worktree = true.
func (e *Engine) WorktreeStages(pc *PipelineConfig) map[protocol.Stage]bool {
	stages := make(map[protocol.Stage]bool)
	for name, sc := range pc.Stages {
		if sc.Worktree {
			stages[name] = true
		}
	}
	return stages
}

// MaxRetries returns a function that maps a stage to its max retry count.
// Falls back to the pipeline default for unknown stages.
func (e *Engine) MaxRetries(pc *PipelineConfig) func(protocol.Stage) int {
	return func(stage protocol.Stage) int {
		sc, ok := pc.Stages[stage]
		if !ok {
			return pc.DefaultMaxRetries
		}
		return sc.MaxRetries
	}
}

// StageRunner returns a function that maps a stage to its resolved runner name.
// Falls back to the pipeline default for unknown stages.
func (e *Engine) StageRunner(pc *PipelineConfig) func(protocol.Stage) string {
	return func(stage protocol.Stage) string {
		sc, ok := pc.Stages[stage]
		if !ok || sc.Runner == "" {
			return pc.DefaultRunner
		}
		return sc.Runner
	}
}

// StageModel returns a function that maps a stage to its resolved model name.
// Falls back to the pipeline default for unknown stages.
func (e *Engine) StageModel(pc *PipelineConfig) func(protocol.Stage) string {
	return func(stage protocol.Stage) string {
		sc, ok := pc.Stages[stage]
		if !ok || sc.Model == "" {
			return pc.DefaultModel
		}
		return sc.Model
	}
}

// StageEndpoint returns a function that maps a stage to its resolved API endpoint.
// Falls back to the pipeline default for unknown stages.
func (e *Engine) StageEndpoint(pc *PipelineConfig) func(protocol.Stage) string {
	return func(stage protocol.Stage) string {
		sc, ok := pc.Stages[stage]
		if !ok || sc.Endpoint == "" {
			return pc.DefaultEndpoint
		}
		return sc.Endpoint
	}
}

// StagePrompt returns a function that maps a stage to its prompt path.
// Returns empty string for unknown stages or stages with no prompt.
func (e *Engine) StagePrompt(pc *PipelineConfig) func(protocol.Stage) string {
	return func(stage protocol.Stage) string {
		sc, ok := pc.Stages[stage]
		if !ok {
			return ""
		}
		return sc.Prompt
	}
}

// GatePrompt returns a function that maps a stage to its gate prompt path.
// Returns empty string for ungated stages.
func (e *Engine) GatePrompt(pc *PipelineConfig) func(protocol.Stage) string {
	return func(stage protocol.Stage) string {
		sc, ok := pc.Stages[stage]
		if !ok || sc.Gate == nil {
			return ""
		}
		return sc.Gate.Prompt
	}
}

// GateRunner returns a function that maps a stage to its resolved gate runner.
// Falls back to the stage runner if no gate runner is explicitly configured.
func (e *Engine) GateRunner(pc *PipelineConfig) func(protocol.Stage) string {
	stageRunner := e.StageRunner(pc)
	return func(stage protocol.Stage) string {
		sc, ok := pc.Stages[stage]
		if !ok || sc.Gate == nil {
			return stageRunner(stage)
		}
		if sc.Gate.Runner != "" {
			return sc.Gate.Runner
		}
		return stageRunner(stage)
	}
}

// GateModel returns a function that maps a stage to its resolved gate model.
// If the gate has an explicit model, use it. If the gate has its own runner
// (different from the stage), fall back to the pipeline default model rather
// than the stage model (which belongs to a different runner). Otherwise fall
// back to the stage model.
func (e *Engine) GateModel(pc *PipelineConfig) func(protocol.Stage) string {
	stageModel := e.StageModel(pc)
	stageRunner := e.StageRunner(pc)
	return func(stage protocol.Stage) string {
		sc, ok := pc.Stages[stage]
		if !ok || sc.Gate == nil {
			return stageModel(stage)
		}
		if sc.Gate.Model != "" {
			return sc.Gate.Model
		}
		if sc.Gate.Runner != "" && sc.Gate.Runner != stageRunner(stage) {
			return pc.DefaultModel
		}
		return stageModel(stage)
	}
}

// GateEndpoint returns a function that maps a stage to its resolved gate API endpoint.
// If the gate has an explicit endpoint, use it. If the gate has its own runner
// (different from the stage), fall back to the pipeline default endpoint rather
// than the stage endpoint. Otherwise fall back to the stage endpoint.
func (e *Engine) GateEndpoint(pc *PipelineConfig) func(protocol.Stage) string {
	stageEndpoint := e.StageEndpoint(pc)
	stageRunner := e.StageRunner(pc)
	return func(stage protocol.Stage) string {
		sc, ok := pc.Stages[stage]
		if !ok || sc.Gate == nil {
			return stageEndpoint(stage)
		}
		if sc.Gate.Endpoint != "" {
			return sc.Gate.Endpoint
		}
		if sc.Gate.Runner != "" && sc.Gate.Runner != stageRunner(stage) {
			return pc.DefaultEndpoint
		}
		return stageEndpoint(stage)
	}
}

// GateMode returns a function that maps a stage to its gate mode.
// Returns empty string for ungated stages.
func (e *Engine) GateMode(pc *PipelineConfig) func(protocol.Stage) string {
	return func(stage protocol.Stage) string {
		sc, ok := pc.Stages[stage]
		if !ok || sc.Gate == nil {
			return ""
		}
		return sc.Gate.Mode
	}
}

// Mermaid produces a Mermaid flowchart string from a PipelineConfig.
func (e *Engine) Mermaid(pc *PipelineConfig) string {
	var b strings.Builder
	b.WriteString("graph TD\n")
	for _, stage := range pc.Order {
		sc := pc.Stages[stage]
		label := string(stage)
		if sc.Description != "" {
			label = sc.Description
		}
		// Backtick-quoted IDs handle hyphens; escape quotes in labels.
		safeLabel := strings.ReplaceAll(label, `"`, `#quot;`)
		safeLabel = strings.ReplaceAll(safeLabel, "\n", " ")
		fmt.Fprintf(&b, "    `%s`[\"%s\"]\n", stage, safeLabel)
	}
	b.WriteString("\n")
	for _, stage := range pc.Order {
		sc := pc.Stages[stage]
		for _, target := range sc.OnSuccess {
			fmt.Fprintf(&b, "    `%s` -->|success| `%s`\n", stage, target)
		}
		for _, target := range sc.OnFailure {
			fmt.Fprintf(&b, "    `%s` -.->|failure| `%s`\n", stage, target)
		}
	}
	return b.String()
}
