package engine

import (
	"fmt"
	"io/fs"
	"os"
	slashpath "path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/defaults"
	"github.com/theappiary/honeycomb/internal/protocol"
)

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

// defaultPromptDir is the conventional directory where Honeycomb looks for
// per-repo prompt overrides. Only paths of the form
// ".honeycomb/prompts/<name>.md" fall back to embedded defaults when the file
// is missing on disk — custom locations (e.g. "team/review.md") must exist
// on disk and are never silently rewritten to an embedded default, even if
// the basename collides with a bundled prompt.
const defaultPromptDir = ".honeycomb/prompts"

// resolvePrompt handles relative path resolution with fallback to embedded
// defaults. Absolute paths and empty strings are returned unchanged. Relative
// paths are resolved against rootDir; if the resulting file does not exist on
// disk, resolvePrompt only falls back to an embedded prompt when the input
// path matches the conventional ".honeycomb/prompts/<name>.md" layout. This
// prevents a user-defined "custom/review.md" from silently resolving to the
// embedded "review.md" default.
func resolvePrompt(path string, rootDir string) string {
	if path == "" {
		return ""
	}
	if filepath.IsAbs(path) {
		return path
	}

	// Check if it exists on disk. Only a NotExist error is permitted to
	// trigger the embedded fallback below — permission-denied, transient
	// I/O errors, etc. must return the disk path so the real failure
	// surfaces to the caller instead of being masked by a silent default.
	abs := filepath.Join(rootDir, path)
	_, statErr := os.Stat(abs)
	if statErr == nil {
		return abs
	}
	if !os.IsNotExist(statErr) {
		return abs
	}

	// Not on disk. Only fall back to an embedded default when the caller
	// referenced the conventional per-repo layout.
	//
	// Normalize explicitly to forward slashes regardless of OS. filepath.ToSlash
	// only rewrites the host separator, so a Windows-authored TOML like
	// ".honeycomb\prompts\refine.md" stays unchanged on macOS/Linux and
	// would never match the defaultPromptDir comparison. Using
	// strings.ReplaceAll on both the layout and basename operations keeps
	// behavior consistent cross-OS. slashpath.Base must run on the same
	// normalized value — filepath.Base on non-Windows treats "\" as a
	// regular character and would return the whole string for a
	// backslash-separated entry.
	normalized := strings.ReplaceAll(path, `\`, "/")
	base := slashpath.Base(normalized)
	if normalized == defaultPromptDir+"/"+base {
		embeddedPath := "prompts/" + base
		// fs.Stat rather than FS.Open so we don't leak a file handle for a
		// presence check.
		if _, err := fs.Stat(defaults.FS, embeddedPath); err == nil {
			return "embedded://" + base
		}
	}

	// Fallback to the absolute path even if it doesn't exist,
	// so the error is clear to the user.
	return abs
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

	data, err := defaults.FS.ReadFile("pipeline.toml")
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

// defaultStageKnowledge returns the built-in prior-art injection defaults
// for the five canonical pipeline stages. Pipelines that use non-standard
// stage names or the pipeline defaults block, or that declare no
// [stages.<name>.knowledge] table at all, fall through to the zero-value
// KnowledgeConfig (Enabled=false) — injection is opt-in for anything
// outside the built-in refine/analyze/implement/review/compound set.
//
// Rationale for the defaults:
//   - refine/analyze draw on Patterns and ArchitecturalTruths: they shape
//     design, so past design knowledge dominates.
//   - implement emphasises Traps and Patterns: avoid known footguns,
//     follow established code shapes.
//   - review pulls all three types so the reviewer sees what patterns,
//     traps, and truths have been established previously.
//   - compound reads all three so new extraction doesn't re-derive
//     existing knowledge; the limit is a bit higher so the extractor
//     can meaningfully cross-reference.
func defaultStageKnowledge(stage string) KnowledgeConfig {
	switch stage {
	case string(protocol.StageRefine):
		return KnowledgeConfig{
			Enabled: true,
			Types:   []string{protocol.KnowledgeTypePattern, protocol.KnowledgeTypeArchitecturalTruth},
			Limit:   5,
		}
	case string(protocol.StageAnalyze):
		return KnowledgeConfig{
			Enabled: true,
			Types:   []string{protocol.KnowledgeTypePattern, protocol.KnowledgeTypeArchitecturalTruth},
			Limit:   5,
		}
	case string(protocol.StageImplement):
		return KnowledgeConfig{
			Enabled: true,
			Types:   []string{protocol.KnowledgeTypeTrap, protocol.KnowledgeTypePattern},
			Limit:   5,
		}
	case string(protocol.StageReview):
		return KnowledgeConfig{
			Enabled: true,
			Types:   []string{protocol.KnowledgeTypePattern, protocol.KnowledgeTypeTrap, protocol.KnowledgeTypeArchitecturalTruth},
			Limit:   5,
		}
	case string(protocol.StageCompound):
		return KnowledgeConfig{
			Enabled: true,
			Types:   []string{protocol.KnowledgeTypePattern, protocol.KnowledgeTypeTrap, protocol.KnowledgeTypeArchitecturalTruth},
			Limit:   10,
		}
	}
	return KnowledgeConfig{}
}

// resolveKnowledgeConfig merges the built-in default for a stage with the
// TOML override. A nil kt means "use the default verbatim"; non-nil fields
// on kt override the corresponding default field. This mirrors the override
// semantics the rest of convertPipeline uses for runner/model/endpoint.
func resolveKnowledgeConfig(stage string, kt *knowledgeTOML) KnowledgeConfig {
	cfg := defaultStageKnowledge(stage)
	if kt == nil {
		return cfg
	}
	if kt.Enabled != nil {
		cfg.Enabled = *kt.Enabled
	}
	if kt.Limit != nil {
		cfg.Limit = *kt.Limit
	}
	if kt.typesSet {
		// typesSet=true with an empty Types slice means "match all types"
		// (the fetch call receives an empty typeFilter per slot). Copy
		// defensively so the caller doesn't alias TOML state.
		cfg.Types = append([]string(nil), kt.Types...)
	}
	if kt.Method != "" {
		// kt.Method is already validated against the canonical token
		// set in decodeKnowledge — empty here means "inherit", any
		// non-empty value is one of "recency" or "semantic".
		cfg.Method = kt.Method
	}
	return cfg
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

		// Resolve stage kind first so the agent-only inheritance below can
		// be skipped for observation stages. Empty TOML field becomes
		// StageKindAgent; unknown values fail fast (a typo like
		// `kind = "observe"` must not silently fall back to agent).
		kind, err := protocol.ParseStageKind(st.Kind)
		if err != nil {
			return nil, fmt.Errorf("stages.%s.kind: %w", name, err)
		}

		// Resolve observation event. Empty becomes "" — the cross-field
		// invariant (observation requires non-empty event, agent requires
		// empty event) is enforced in the validation block below so the
		// error message can refer to both fields together. Unknown values
		// fail fast here so a typo surfaces at parse time.
		obsEvent, err := protocol.ParseObservationEvent(st.Event)
		if err != nil {
			return nil, fmt.Errorf("stages.%s.event: %w", name, err)
		}

		// Worktree: defaults to true when omitted; explicit worktree = false
		// opts out. This keeps pipeline stages isolated from the main repo by
		// default so ad-hoc edits don't corrupt the working tree. Observation
		// stages launch no process and therefore default to false to avoid
		// pointlessly minting a worktree the broker will never use.
		worktree := true
		if kind.IsObservation() {
			worktree = false
		}
		if st.Worktree != nil {
			worktree = *st.Worktree
		}

		// Verbose: stage-level `capture.verbose` overrides global
		// `[capture] verbose`. `[stages.<name>.capture]` being absent or
		// omitting the field means inherit.
		verbose := pt.Capture.Verbose
		if st.Capture != nil && st.Capture.Verbose != nil {
			verbose = *st.Capture.Verbose
		}

		// MaxRetries: stage-level overrides default.
		maxRetries := defaultMaxRetries
		if st.MaxRetries != nil {
			maxRetries = *st.MaxRetries
		}

		// Runner / Model / Endpoint / Prompt: stage-level overrides default,
		// but ONLY for agent stages. Observation stages must not inherit
		// these because they launch no process — leaving the resolved
		// runner empty lets the validation block below reject an
		// observation stage that explicitly sets `runner = "..."` (a clear
		// authoring mistake) without false-positive flagging stages that
		// merely exist alongside `defaults.runner`.
		var (
			runner   string
			model    string
			endpoint string
			prompt   string
		)
		if !kind.IsObservation() {
			runner = pt.Defaults.Runner
			if st.Runner != "" {
				runner = st.Runner
			}
			model = pt.Defaults.Model
			if st.Model != "" {
				model = st.Model
			}
			endpoint = pt.Defaults.Endpoint
			if st.Endpoint != "" {
				endpoint = st.Endpoint
			}
			// Resolve relative prompt paths against the pipeline root
			// directory. Falls back to embedded:// if the file is missing
			// from disk but exists in the binary.
			prompt = resolvePrompt(st.Prompt, rootDir)
		} else {
			// Preserve the raw author-supplied values (without the default
			// inheritance) so the validation block below can reject an
			// observation stage that explicitly sets runner/prompt — those
			// are an authoring mistake, not a silent default.
			runner = st.Runner
			model = st.Model
			endpoint = st.Endpoint
			prompt = st.Prompt
		}

		// Convert gate configs. A stage may have zero, one, or many gates;
		// they execute serially in declaration order with independent runner/
		// model/endpoint overrides.
		var gates []GateConfig
		if len(st.Gates) > 0 {
			gates = make([]GateConfig, 0, len(st.Gates))
			for i, g := range st.Gates {
				if g.Mode != "" && g.Mode != "manual" {
					return nil, fmt.Errorf("stage %q gate[%d]: invalid gate.mode %q (must be \"manual\" or omitted)", name, i, g.Mode)
				}
				gatePrompt := resolvePrompt(g.Prompt, rootDir)
				gates = append(gates, GateConfig{
					Mode:        g.Mode,
					Prompt:      gatePrompt,
					Description: g.Description,
					Runner:      g.Runner,
					Model:       g.Model,
					Endpoint:    g.Endpoint,
				})
			}
		}

		// Resolve knowledge config: start from the built-in per-stage
		// default, then apply any TOML overrides field-by-field via the
		// pointer semantics on knowledgeTOML.
		knowledge := resolveKnowledgeConfig(name, st.Knowledge)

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
			Gates:       gates,
			Worktree:    worktree,
			Verbose:     verbose,
			Timeout:     timeout,
			MaxRetries:  maxRetries,
			Knowledge:   knowledge,
			Kind:        kind,
			Event:       obsEvent,
		}
	}

	// Validate: non-command stages must have a prompt and a resolved runner.
	// Observation stages launch no process at all (they advance on a
	// BrokerEvent), so the prompt/runner requirement does not apply — they
	// are required to NOT supply a prompt, runner, command, or gate so a
	// misconfigured stage that meant to run an agent fails fast instead of
	// silently being dispatched as observation. See protocol.StageKind.
	//
	// The Event field is the inverse: required for observation, rejected
	// for agent. Without an event an observation stage would wait forever
	// (no signal can advance it); without kind=observation an event would
	// be silently ignored at runtime, hiding an authoring mistake behind
	// "the agent ran but the substrate event never had any effect".
	for name, sc := range stages {
		if sc.Kind.IsObservation() {
			if sc.Prompt != "" {
				return nil, fmt.Errorf("stage %q is kind=observation but declares a prompt; observation stages must not declare prompt/runner/command/gate/model/endpoint/worktree", name)
			}
			if sc.Runner != "" {
				return nil, fmt.Errorf("stage %q is kind=observation but declares a runner; observation stages must not declare prompt/runner/command/gate/model/endpoint/worktree", name)
			}
			if sc.Command != "" {
				return nil, fmt.Errorf("stage %q is kind=observation but declares a command; observation stages must not declare prompt/runner/command/gate/model/endpoint/worktree", name)
			}
			if len(sc.Gates) > 0 {
				return nil, fmt.Errorf("stage %q is kind=observation but declares a gate; observation stages must not declare prompt/runner/command/gate/model/endpoint/worktree", name)
			}
			// Reject the rest of the agent-only knobs explicitly so
			// operators don't get a silent contract drift where the
			// stage looks part-agent. Observation stages don't run a
			// process, so model/endpoint never get used; they don't own
			// a checkout, so worktree=true is meaningless.
			if sc.Model != "" {
				return nil, fmt.Errorf("stage %q is kind=observation but declares a model; observation stages must not declare prompt/runner/command/gate/model/endpoint/worktree", name)
			}
			if sc.Endpoint != "" {
				return nil, fmt.Errorf("stage %q is kind=observation but declares an endpoint; observation stages must not declare prompt/runner/command/gate/model/endpoint/worktree", name)
			}
			if sc.Worktree {
				return nil, fmt.Errorf("stage %q is kind=observation but declares worktree=true; observation stages must not declare prompt/runner/command/gate/model/endpoint/worktree", name)
			}
			if sc.Event == "" {
				return nil, fmt.Errorf("stage %q is kind=observation but has no event; declare event = \"<name>\" (e.g. pr_opened, pr_merged) so the broker knows which substrate signal advances the stage", name)
			}
			continue
		}
		if sc.Event != "" {
			return nil, fmt.Errorf("stage %q declares event = %q but is not kind=observation; the event field only applies to observation stages", name, sc.Event)
		}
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
		Name:               pt.Pipeline.Name,
		Description:        pt.Pipeline.Description,
		Entry:              protocol.Stage(pt.Pipeline.Entry),
		Stages:             stages,
		DefaultRunner:      pt.Defaults.Runner,
		DefaultModel:       pt.Defaults.Model,
		DefaultEndpoint:    pt.Defaults.Endpoint,
		DefaultMaxRetries:  pt.Defaults.MaxRetries,
		DefaultWorktreeTTL: time.Duration(pt.Defaults.WorktreeTTL),
		DefaultVerbose:     pt.Capture.Verbose,
	}, nil
}

// WorktreeTTL returns the configured worktree reap TTL from the pipeline defaults.
// A zero duration means automated reaping is disabled.
func (e *Engine) WorktreeTTL(pc *PipelineConfig) time.Duration {
	return pc.DefaultWorktreeTTL
}

// StageVerbose returns a function that maps a stage to its verbose setting.
// Falls back to the pipeline default for unknown stages.
func (e *Engine) StageVerbose(pc *PipelineConfig) func(protocol.Stage) bool {
	return func(stage protocol.Stage) bool {
		sc, ok := pc.Stages[stage]
		if !ok {
			return pc.DefaultVerbose
		}
		return sc.Verbose
	}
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
// stages to gate review commands. The broker passes the current gate index
// (0-based) so multi-gate stages resolve the right entry in sc.Gates.
// Returns ("", nil) for ungated stages or when gateIndex is out of range.
func (e *Engine) GateCommand(pc *PipelineConfig) broker.GateCommand {
	return func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
		sc, ok := pc.Stages[stage]
		if !ok || gateIndex < 0 || gateIndex >= len(sc.Gates) {
			return "", nil
		}

		// Gate is configured but prompt is missing -- fail closed.
		if sc.Gates[gateIndex].Prompt == "" {
			return "/dev/null", nil
		}

		// Gate uses @hc-agent with --gate flag so VERDICT: FAIL
		// produces a non-zero exit code for the broker.
		return "@hc-agent", []string{"--gate"}
	}
}

// GateCount returns a function that maps a stage to the number of gates
// configured for it. Ungated stages and unknown stages return 0. The broker
// uses this to know how many serial gate dispatches a stage requires before
// advancing to its successor.
func (e *Engine) GateCount(pc *PipelineConfig) func(protocol.Stage) int {
	return func(stage protocol.Stage) int {
		sc, ok := pc.Stages[stage]
		if !ok {
			return 0
		}
		return len(sc.Gates)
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

// StageKind returns a function that maps a stage to its resolved kind.
// Unknown stages default to StageKindAgent so callers that need to dispatch
// can default to "treat as agent" when they encounter a stage outside the
// configured set (e.g. a routing target the broker hasn't refreshed yet).
func (e *Engine) StageKind(pc *PipelineConfig) func(protocol.Stage) protocol.StageKind {
	return func(stage protocol.Stage) protocol.StageKind {
		sc, ok := pc.Stages[stage]
		if !ok {
			return protocol.StageKindAgent
		}
		return sc.Kind
	}
}

// StageObservationEvent returns a function that maps an observation stage
// to the BrokerEventType whose arrival completes the stage. Returns the
// empty BrokerEventType for any stage that is not kind=observation, or
// for unknown stages — the broker treats an empty result as "no event
// configured" and never advances the stage based on a substrate signal,
// which keeps agent stages and unknown lookups indistinguishable to the
// dispatch path.
//
// The cast from protocol.ObservationEvent to broker.BrokerEventType is
// safe by construction: protocol.validObservationEvents only accepts
// strings that match the broker's BrokerEventType values verbatim, so
// the conversion is a no-op rename rather than a value reinterpretation.
// This is the single point at which engine and broker enum spaces
// touch — keep the mapping exact when adding new ObservationEvent
// values, or the broker will silently ignore the new signal.
func (e *Engine) StageObservationEvent(pc *PipelineConfig) func(protocol.Stage) broker.BrokerEventType {
	return func(stage protocol.Stage) broker.BrokerEventType {
		sc, ok := pc.Stages[stage]
		if !ok {
			return ""
		}
		return broker.BrokerEventType(sc.Event)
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

// gateAt returns the gate config at the given index for a stage, or nil if
// the stage has no gate at that index (out of range, unknown stage, or no
// gates at all). Centralises the bounds check so every Gate* helper stays
// trivial.
func gateAt(pc *PipelineConfig, stage protocol.Stage, gateIndex int) *GateConfig {
	sc, ok := pc.Stages[stage]
	if !ok || gateIndex < 0 || gateIndex >= len(sc.Gates) {
		return nil
	}
	return &sc.Gates[gateIndex]
}

// GatePrompt returns a function that maps a (stage, gateIndex) to the prompt
// path for that specific gate. Returns empty string for ungated stages or an
// out-of-range index.
func (e *Engine) GatePrompt(pc *PipelineConfig) func(protocol.Stage, int) string {
	return func(stage protocol.Stage, gateIndex int) string {
		g := gateAt(pc, stage, gateIndex)
		if g == nil {
			return ""
		}
		return g.Prompt
	}
}

// GateRunner returns a function that maps a (stage, gateIndex) to the
// resolved gate runner. Falls back to the pipeline default runner — never
// the stage runner, because a gate must use a different runner than the
// stage it reviews.
func (e *Engine) GateRunner(pc *PipelineConfig) func(protocol.Stage, int) string {
	return func(stage protocol.Stage, gateIndex int) string {
		g := gateAt(pc, stage, gateIndex)
		if g == nil {
			return pc.DefaultRunner
		}
		if g.Runner != "" {
			return g.Runner
		}
		return pc.DefaultRunner
	}
}

// GateModel returns a function that maps a (stage, gateIndex) to the
// resolved gate model. Falls back to the pipeline default model — never the
// stage model.
func (e *Engine) GateModel(pc *PipelineConfig) func(protocol.Stage, int) string {
	return func(stage protocol.Stage, gateIndex int) string {
		g := gateAt(pc, stage, gateIndex)
		if g == nil {
			return pc.DefaultModel
		}
		if g.Model != "" {
			return g.Model
		}
		return pc.DefaultModel
	}
}

// GateEndpoint returns a function that maps a (stage, gateIndex) to the
// resolved gate API endpoint. Falls back to the pipeline default endpoint —
// never the stage endpoint.
func (e *Engine) GateEndpoint(pc *PipelineConfig) func(protocol.Stage, int) string {
	return func(stage protocol.Stage, gateIndex int) string {
		g := gateAt(pc, stage, gateIndex)
		if g == nil {
			return pc.DefaultEndpoint
		}
		if g.Endpoint != "" {
			return g.Endpoint
		}
		return pc.DefaultEndpoint
	}
}

// StageKnowledge returns a function that maps a stage to the
// broker-facing StageKnowledge shape. Unknown stages return the zero
// value (Enabled=false) so legacy stages without configuration remain
// opted out.
func (e *Engine) StageKnowledge(pc *PipelineConfig) func(protocol.Stage) broker.StageKnowledge {
	return func(stage protocol.Stage) broker.StageKnowledge {
		sc, ok := pc.Stages[stage]
		if !ok {
			return broker.StageKnowledge{}
		}
		// Defensive copy so a caller that mutates Types can't race
		// the engine's internal state.
		var types []string
		if len(sc.Knowledge.Types) > 0 {
			types = append([]string(nil), sc.Knowledge.Types...)
		}
		return broker.StageKnowledge{
			Enabled: sc.Knowledge.Enabled,
			Types:   types,
			Limit:   sc.Knowledge.Limit,
			Method:  sc.Knowledge.Method,
		}
	}
}

// GateMode returns a function that maps a (stage, gateIndex) to the gate
// mode. Returns empty string for ungated stages or an out-of-range index.
func (e *Engine) GateMode(pc *PipelineConfig) func(protocol.Stage, int) string {
	return func(stage protocol.Stage, gateIndex int) string {
		g := gateAt(pc, stage, gateIndex)
		if g == nil {
			return ""
		}
		return g.Mode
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
