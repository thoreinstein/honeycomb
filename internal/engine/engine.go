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

		// Resolve relative prompt paths against the pipeline root directory.
		prompt := st.Prompt
		if prompt != "" && !filepath.IsAbs(prompt) {
			prompt = filepath.Join(rootDir, prompt)
		}

		// Convert gate config.
		var gate *GateConfig
		if st.Gate != nil {
			gatePrompt := st.Gate.Prompt
			if gatePrompt != "" && !filepath.IsAbs(gatePrompt) {
				gatePrompt = filepath.Join(rootDir, gatePrompt)
			}
			gate = &GateConfig{
				Prompt:      gatePrompt,
				Description: st.Gate.Description,
			}
		}

		stages[protocol.Stage(name)] = StageConfig{
			Description: st.Description,
			Prompt:      prompt,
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

	return &PipelineConfig{
		Name:              pt.Pipeline.Name,
		Description:       pt.Pipeline.Description,
		Entry:             protocol.Stage(pt.Pipeline.Entry),
		Stages:            stages,
		Runner:            pt.Defaults.Runner,
		RunnerArgs:        append([]string(nil), pt.Defaults.RunnerArgs...),
		DefaultMaxRetries: pt.Defaults.MaxRetries,
	}, nil
}

// StageCommand returns a broker.StageCommand function that maps
// pipeline stages to executable commands. Dispatch priority:
//  1. Explicit command override (sc.Command != "").
//  2. Runner + prompt path (pc.Runner != "" && sc.Prompt != "").
//  3. Echo placeholder.
func (e *Engine) StageCommand(pc *PipelineConfig) broker.StageCommand {
	return func(stage protocol.Stage, taskID string) (string, []string) {
		echoArgs := []string{fmt.Sprintf("[%-10s] COMPLETED %s", stage, taskID)}

		sc, ok := pc.Stages[stage]
		if !ok {
			return "echo", echoArgs
		}

		// Priority 1: explicit command override.
		if sc.Command != "" {
			return sc.Command, sc.Args
		}

		// Priority 2: runner + prompt path.
		if pc.Runner != "" && sc.Prompt != "" {
			args := append(append([]string(nil), pc.RunnerArgs...), sc.Prompt)
			return pc.Runner, args
		}

		// Fallback: echo placeholder.
		return "echo", echoArgs
	}
}

// GateCommand returns a broker.GateCommand function that maps pipeline
// stages to gate review commands. Returns ("", nil) for ungated stages.
// Dispatch priority:
//  1. Gate config + runner + prompt → runner command with gate prompt.
//  2. Gate config but missing runner or prompt → fail-closed (non-empty
//     invalid command that will fail to start, rejecting the gate).
//  3. No gate config → ("", nil) = auto-approve.
func (e *Engine) GateCommand(pc *PipelineConfig) broker.GateCommand {
	return func(stage protocol.Stage, taskID string) (string, []string) {
		sc, ok := pc.Stages[stage]
		if !ok || sc.Gate == nil {
			return "", nil
		}

		// Gate is configured but runner or prompt is missing.
		// Fail closed: return a non-executable absolute path so the
		// broker rejects the gate rather than silently auto-approving.
		if pc.Runner == "" || sc.Gate.Prompt == "" {
			return "/dev/null", nil
		}

		args := append(append([]string(nil), pc.RunnerArgs...), sc.Gate.Prompt)
		return pc.Runner, args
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
