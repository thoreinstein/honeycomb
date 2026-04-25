package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/protocol"
)

func testConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Resolve(
		config.WithHomeDir(t.TempDir()),
		config.WithWorkDir(t.TempDir()),
		config.WithEnvFunc(func(string) string { return "" }),
	)
	require.NoError(t, err)
	return cfg
}

func writePipeline(t *testing.T, dir, content string) {
	t.Helper()
	hcDir := filepath.Join(dir, ".honeycomb")
	require.NoError(t, os.MkdirAll(hcDir, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(hcDir, "pipeline.toml"), []byte(content), 0644))
}

func TestResolve_EmbeddedDefault(t *testing.T) {
	e := New(testConfig(t))
	// Use a temp dir with no pipeline.toml — should fall back to embedded default.
	pc, err := e.Resolve(t.TempDir())
	require.NoError(t, err)

	assert.Equal(t, "default", pc.Name)
	assert.Equal(t, protocol.Stage("refine"), pc.Entry)
	assert.Len(t, pc.Stages, 5)
	assert.Equal(t, []protocol.Stage{"refine", "analyze", "implement", "review", "compound"}, pc.Order)

	// Verify defaults were applied.
	for _, stage := range pc.Order {
		sc := pc.Stages[stage]
		assert.Equal(t, 30*time.Minute, sc.Timeout, "stage %s timeout", stage)
		assert.Equal(t, 2, sc.MaxRetries, "stage %s max_retries", stage)
	}

	// Verify worktree flag — all stages default to true.
	for _, stage := range pc.Order {
		assert.True(t, pc.Stages[stage].Worktree, "stage %s should default to worktree=true", stage)
	}

	// Verify gates.
	require.NotEmpty(t, pc.Stages[protocol.Stage("refine")].Gates, "refine should have a gate")
	require.NotEmpty(t, pc.Stages[protocol.Stage("review")].Gates, "review should have a gate")
	assert.Empty(t, pc.Stages[protocol.Stage("implement")].Gates, "implement should not have a gate")
}

func TestResolve_CustomFile(t *testing.T) {
	dir := t.TempDir()
	writePipeline(t, dir, `
[pipeline]
name = "custom"
entry = "build"

[stages.build]
description = "Build it"
command = "make"
on_success = "test"

[stages.test]
description = "Test it"
command = "go"
args = ["test", "./..."]
`)

	e := New(testConfig(t))
	pc, err := e.Resolve(dir)
	require.NoError(t, err)

	assert.Equal(t, "custom", pc.Name)
	assert.Equal(t, protocol.Stage("build"), pc.Entry)
	assert.Len(t, pc.Stages, 2)
	assert.Equal(t, []protocol.Stage{"build", "test"}, pc.Order)
}

func TestResolve_FileWalk(t *testing.T) {
	// Pipeline in parent dir, resolve from child.
	parent := t.TempDir()
	child := filepath.Join(parent, "sub", "deep")
	require.NoError(t, os.MkdirAll(child, 0755))

	writePipeline(t, parent, `
[pipeline]
name = "walked"
entry = "only"

[defaults]
runner = "claude"

[stages.only]
description = "Only stage"
prompt = "test.md"
`)

	e := New(testConfig(t))
	pc, err := e.Resolve(child)
	require.NoError(t, err)

	assert.Equal(t, "walked", pc.Name)
	assert.Equal(t, protocol.Stage("only"), pc.Entry)
}

func TestResolve_InvalidPipeline(t *testing.T) {
	dir := t.TempDir()
	// Create a cycle: a -> b -> a
	writePipeline(t, dir, `
[pipeline]
entry = "a"

[defaults]
runner = "claude"

[stages.a]
prompt = "test.md"
on_success = "b"

[stages.b]
prompt = "test.md"
on_success = "a"
`)

	e := New(testConfig(t))
	_, err := e.Resolve(dir)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cycle")
}

func TestFindPipelineFile_NotFound(t *testing.T) {
	result := findPipelineFile(t.TempDir())
	assert.Equal(t, "", result)
}

func TestFindPipelineFile_Found(t *testing.T) {
	dir := t.TempDir()
	writePipeline(t, dir, `[pipeline]`)

	result := findPipelineFile(dir)
	assert.Equal(t, filepath.Join(dir, ".honeycomb", "pipeline.toml"), result)
}

func TestFindPipelineFile_WalksParents(t *testing.T) {
	parent := t.TempDir()
	child := filepath.Join(parent, "a", "b", "c")
	require.NoError(t, os.MkdirAll(child, 0755))

	writePipeline(t, parent, `[pipeline]`)

	result := findPipelineFile(child)
	assert.Equal(t, filepath.Join(parent, ".honeycomb", "pipeline.toml"), result)
}

func TestStageCommand_HcAgent(t *testing.T) {
	e := New(testConfig(t))
	pc := &PipelineConfig{
		Stages: map[protocol.Stage]StageConfig{
			"refine": {Description: "Refine"},
		},
	}

	fn := e.StageCommand(pc)
	cmd, args := fn("refine", "task-123")
	assert.Equal(t, "@hc-agent", cmd)
	assert.Nil(t, args)
}

func TestStageCommand_CustomCommand(t *testing.T) {
	e := New(testConfig(t))
	pc := &PipelineConfig{
		Stages: map[protocol.Stage]StageConfig{
			"build": {
				Command: "make",
				Args:    []string{"all"},
			},
		},
	}

	fn := e.StageCommand(pc)
	cmd, args := fn("build", "task-456")
	assert.Equal(t, "make", cmd)
	assert.Equal(t, []string{"all"}, args)
}

func TestStageCommand_PromptStage_ReturnsHcAgent(t *testing.T) {
	e := New(testConfig(t))
	pc := &PipelineConfig{
		DefaultRunner: "claude",
		Stages: map[protocol.Stage]StageConfig{
			"refine": {Prompt: ".honeycomb/prompts/refine.md"},
		},
	}

	cmd := e.StageCommand(pc)
	name, args := cmd("refine", "run-abc")
	assert.Equal(t, "@hc-agent", name)
	assert.Nil(t, args)
}

func TestStageCommand_CommandOverridesHcAgent(t *testing.T) {
	e := New(testConfig(t))
	pc := &PipelineConfig{
		DefaultRunner: "claude",
		Stages: map[protocol.Stage]StageConfig{
			"lint": {Command: "golangci-lint", Args: []string{"run", "./..."}},
		},
	}

	cmd := e.StageCommand(pc)
	name, args := cmd("lint", "run-abc")
	assert.Equal(t, "golangci-lint", name)
	assert.Equal(t, []string{"run", "./..."}, args)
}

func TestStageCommand_UnknownStage_ReturnsHcAgent(t *testing.T) {
	e := New(testConfig(t))
	pc := &PipelineConfig{
		Stages: map[protocol.Stage]StageConfig{},
	}

	cmd := e.StageCommand(pc)
	name, args := cmd("unknown", "run-abc")
	assert.Equal(t, "@hc-agent", name)
	assert.Nil(t, args)
}

func TestEngine_GateCommand(t *testing.T) {
	cfg := &config.Config{}
	eng := New(cfg)

	pc := &PipelineConfig{
		DefaultRunner: "claude",
		Stages: map[protocol.Stage]StageConfig{
			"refine": {
				Gates: []GateConfig{{
					Prompt: "/abs/path/gate.md",
				}},
			},
			"analyze": {
				// No gate
			},
		},
	}

	gateCmd := eng.GateCommand(pc)

	// Gated stage returns @hc-agent with --gate flag.
	cmd, args := gateCmd("refine", 0, "run-123")
	assert.Equal(t, "@hc-agent", cmd)
	assert.Equal(t, []string{"--gate"}, args)

	// Ungated stage returns empty (auto-approve).
	cmd, args = gateCmd("analyze", 0, "run-123")
	assert.Empty(t, cmd)
	assert.Nil(t, args)

	// Unknown stage returns empty.
	cmd, args = gateCmd("unknown", 0, "run-123")
	assert.Empty(t, cmd)
	assert.Nil(t, args)

	// Out-of-range gate index on a gated stage returns empty, matching the
	// "end of sequence" sentinel the broker relies on.
	cmd, args = gateCmd("refine", 1, "run-123")
	assert.Empty(t, cmd)
	assert.Nil(t, args)
}

func TestEngine_GateCommand_FailsClosed_NoPrompt(t *testing.T) {
	cfg := &config.Config{}
	eng := New(cfg)

	pc := &PipelineConfig{
		DefaultRunner: "claude",
		Stages: map[protocol.Stage]StageConfig{
			"refine": {
				Gates: []GateConfig{{
					Description: "Manual gate with no prompt",
				}},
			},
		},
	}

	gateCmd := eng.GateCommand(pc)

	// Gate configured but no prompt: fail closed with non-executable path.
	cmd, args := gateCmd("refine", 0, "run-123")
	assert.Equal(t, "/dev/null", cmd)
	assert.Nil(t, args)
}

func TestMermaid_LinearPipeline(t *testing.T) {
	e := New(testConfig(t))
	pc, err := e.Resolve(t.TempDir()) // uses embedded default
	require.NoError(t, err)

	m := e.Mermaid(pc)
	assert.Contains(t, m, "graph TD")
	assert.Contains(t, m, "`refine` -->|success| `analyze`")
	assert.Contains(t, m, "`analyze` -->|success| `implement`")
	assert.Contains(t, m, "`implement` -->|success| `review`")
	assert.Contains(t, m, "`review` -->|success| `compound`")
}

func TestMermaid_WithFailureEdges(t *testing.T) {
	e := New(testConfig(t))

	pc := &PipelineConfig{
		Entry: "a",
		Stages: map[protocol.Stage]StageConfig{
			"a": {
				Description: "Stage A",
				OnSuccess:   []protocol.Stage{"b"},
				OnFailure:   []protocol.Stage{"a"},
			},
			"b": {Description: "Stage B"},
		},
		Order: []protocol.Stage{"a", "b"},
	}

	m := e.Mermaid(pc)
	assert.Contains(t, m, "`a` -->|success| `b`")
	assert.Contains(t, m, "`a` -.->|failure| `a`")
}

func TestConvertPipeline_DefaultsApplied(t *testing.T) {
	threeRetries := 3
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "a"},
		Defaults: defaultsSection{
			Timeout:    durationString(30 * time.Minute),
			MaxRetries: 2,
			Runner:     "claude",
		},
		Stages: map[string]stageTOML{
			"a": {
				Prompt:     "test.md",
				OnSuccess:  stringOrStrings{"b"},
				Timeout:    durationString(15 * time.Minute), // override
				MaxRetries: &threeRetries,                    // override
			},
			"b": {Prompt: "test.md"}, // inherits defaults
		},
	}

	pc, err := convertPipeline(pt, t.TempDir())
	require.NoError(t, err)

	// Stage a: overrides
	a := pc.Stages[protocol.Stage("a")]
	assert.Equal(t, 15*time.Minute, a.Timeout)
	assert.Equal(t, 3, a.MaxRetries)

	// Stage b: inherits defaults
	b := pc.Stages[protocol.Stage("b")]
	assert.Equal(t, 30*time.Minute, b.Timeout)
	assert.Equal(t, 2, b.MaxRetries)
}

func TestConvertPipeline_WorktreeDefault(t *testing.T) {
	trueVal := true
	falseVal := false
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "a"},
		Defaults: defaultsSection{Runner: "claude"},
		Stages: map[string]stageTOML{
			"a": {Prompt: "a.md"},                      // unset → true
			"b": {Prompt: "b.md", Worktree: &falseVal}, // explicit false
			"c": {Prompt: "c.md", Worktree: &trueVal},  // explicit true
		},
	}

	pc, err := convertPipeline(pt, t.TempDir())
	require.NoError(t, err)

	assert.True(t, pc.Stages[protocol.Stage("a")].Worktree, "omitted worktree should resolve to true")
	assert.False(t, pc.Stages[protocol.Stage("b")].Worktree, "explicit false should be preserved")
	assert.True(t, pc.Stages[protocol.Stage("c")].Worktree, "explicit true should be preserved")
}

func TestConvertPipeline_MissingEntry(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: ""},
		Stages: map[string]stageTOML{
			"a": {},
		},
	}

	_, err := convertPipeline(pt, t.TempDir())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "entry")
}

func TestConvertPipeline_RoutingRules(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "a"},
		Defaults: defaultsSection{Runner: "claude"},
		Stages: map[string]stageTOML{
			"a": {
				Prompt: "test.md",
				Routing: []routingTOML{
					{Condition: "needs-rework", Target: "a", Reason: "loop"},
				},
			},
		},
	}

	pc, err := convertPipeline(pt, t.TempDir())
	require.NoError(t, err)

	a := pc.Stages[protocol.Stage("a")]
	require.Len(t, a.Routing, 1)
	assert.Equal(t, "needs-rework", a.Routing[0].Condition)
	assert.Equal(t, protocol.Stage("a"), a.Routing[0].Target)
	assert.Equal(t, "loop", a.Routing[0].Reason)
}

func TestConvertPipeline_ResolvesPromptPaths(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Name: "t", Entry: "a"},
		Defaults: defaultsSection{Runner: "claude"},
		Stages: map[string]stageTOML{
			"a": {Prompt: ".honeycomb/prompts/nonexistent.md"},
			"b": {Prompt: "/absolute/path/prompt.md"},
			"c": {Command: "make"}, // no prompt; command stage is valid without prompt
		},
	}

	pc, err := convertPipeline(pt, "/repo/root")
	require.NoError(t, err)

	// Relative prompt resolved against root (and not in embedded FS).
	assert.Equal(t, "/repo/root/.honeycomb/prompts/nonexistent.md", pc.Stages["a"].Prompt)
	// Absolute prompt unchanged.
	assert.Equal(t, "/absolute/path/prompt.md", pc.Stages["b"].Prompt)
	// Empty prompt stays empty.
	assert.Empty(t, pc.Stages["c"].Prompt)
}

func TestConvertPipeline_EmbeddedPromptFallback(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "a"},
		Defaults: defaultsSection{Runner: "claude"},
		Stages: map[string]stageTOML{
			"a": {Prompt: ".honeycomb/prompts/refine.md"},
		},
	}

	// t.TempDir is empty — the on-disk prompt is absent, so resolvePrompt
	// must fall back to the embedded default. Using a hard-coded path like
	// /tmp/empty would make this test environment-dependent.
	pc, err := convertPipeline(pt, t.TempDir())
	require.NoError(t, err)

	assert.Equal(t, "embedded://refine.md", pc.Stages["a"].Prompt)
}

// TestConvertPipeline_WindowsSeparatorsMatchLayout guards the Windows-authored
// path case: resolvePrompt normalizes backslashes to forward slashes before
// both the layout comparison and the basename extraction. Without using
// path.Base on the normalized form, filepath.Base on non-Windows would keep
// the entire string as the basename and the embedded fallback would never
// trigger for a Windows-formatted TOML path.
func TestConvertPipeline_WindowsSeparatorsMatchLayout(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "a"},
		Defaults: defaultsSection{Runner: "claude"},
		Stages: map[string]stageTOML{
			"a": {Prompt: `.honeycomb\prompts\refine.md`},
		},
	}

	pc, err := convertPipeline(pt, t.TempDir())
	require.NoError(t, err)

	assert.Equal(t, "embedded://refine.md", pc.Stages["a"].Prompt,
		"Windows-style separators must still resolve to the canonical embedded prompt")
}

// TestConvertPipeline_CustomPathDoesNotFallBackToEmbedded guards against the
// earlier basename-only fallback bug: a user-defined prompt path outside the
// conventional .honeycomb/prompts/ layout must NOT silently resolve to an
// embedded default just because it shares a basename with a bundled prompt.
// The resolved path should remain a plain on-disk path (which will later
// surface a clear missing-file error) rather than become embedded://review.md.
func TestConvertPipeline_CustomPathDoesNotFallBackToEmbedded(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "a"},
		Defaults: defaultsSection{Runner: "claude"},
		Stages: map[string]stageTOML{
			// basename "review.md" matches an embedded default, but the
			// directory is not the conventional .honeycomb/prompts/ location.
			"a": {Prompt: "custom/review.md"},
			// Another common shape: top-level directory override.
			"b": {Prompt: "team/review-gate.md"},
			// Deeper nesting under .honeycomb/ must also not match.
			"c": {Prompt: ".honeycomb/custom/refine.md"},
		},
	}

	root := t.TempDir()
	pc, err := convertPipeline(pt, root)
	require.NoError(t, err)

	for _, stage := range []protocol.Stage{"a", "b", "c"} {
		got := pc.Stages[stage].Prompt
		assert.NotContains(t, got, "embedded://",
			"stage %q: custom path must not resolve to an embedded default (got %q)", stage, got)
	}
	assert.Equal(t, filepath.Join(root, "custom/review.md"), pc.Stages["a"].Prompt)
	assert.Equal(t, filepath.Join(root, "team/review-gate.md"), pc.Stages["b"].Prompt)
	assert.Equal(t, filepath.Join(root, ".honeycomb/custom/refine.md"), pc.Stages["c"].Prompt)
}

// TestConvertPipeline_GateCustomPathDoesNotFallBackToEmbedded mirrors the
// stage-level guard for gate prompts. Gates use the same resolvePrompt helper
// so a regression in either call site would leak through.
func TestConvertPipeline_GateCustomPathDoesNotFallBackToEmbedded(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "review"},
		Defaults: defaultsSection{Runner: "claude"},
		Stages: map[string]stageTOML{
			"review": {
				Command: "review-agent",
				Gates: []gateTOML{{
					Prompt: "team/review-gate.md",
				}},
			},
		},
	}

	root := t.TempDir()
	pc, err := convertPipeline(pt, root)
	require.NoError(t, err)

	got := pc.Stages["review"].Gates[0].Prompt
	assert.NotContains(t, got, "embedded://",
		"gate custom path must not resolve to an embedded default (got %q)", got)
	assert.Equal(t, filepath.Join(root, "team/review-gate.md"), got)
}

func TestConvertPipeline_ExitCodes(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "review"},
		Defaults: defaultsSection{Runner: "claude"},
		Stages: map[string]stageTOML{
			"review": {
				Prompt: "test.md",
				ExitCodes: map[string]string{
					"0": "approved",
					"1": "changes_requested",
					"2": "rejected",
				},
			},
		},
	}

	pc, err := convertPipeline(pt, t.TempDir())
	require.NoError(t, err)

	review := pc.Stages[protocol.Stage("review")]
	assert.Equal(t, map[int]string{
		0: "approved",
		1: "changes_requested",
		2: "rejected",
	}, review.ExitCodes)
}

func TestConvertPipeline_NoExitCodes(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "refine"},
		Defaults: defaultsSection{Runner: "claude"},
		Stages: map[string]stageTOML{
			"refine": {
				Description: "Refine stage",
				Prompt:      "test.md",
				// No exit_codes field
			},
		},
	}

	pc, err := convertPipeline(pt, t.TempDir())
	require.NoError(t, err)

	refine := pc.Stages[protocol.Stage("refine")]
	assert.Nil(t, refine.ExitCodes)
}

func TestConvertPipeline_ExitCodes_InvalidKey(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "review"},
		Stages: map[string]stageTOML{
			"review": {
				ExitCodes: map[string]string{
					"not-an-int": "approved",
				},
			},
		},
	}

	_, err := convertPipeline(pt, t.TempDir())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exit_codes")
	assert.Contains(t, err.Error(), "not-an-int")
	assert.Contains(t, err.Error(), "not an integer")
}

func TestConvertPipeline_GatePromptResolution(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "review"},
		Stages: map[string]stageTOML{
			"review": {
				Command: "review-agent",
				Gates: []gateTOML{{
					Prompt:      "prompts/gate.md",
					Description: "Gate review",
				}},
			},
		},
	}

	pc, err := convertPipeline(pt, "/project/root")
	require.NoError(t, err)

	review := pc.Stages["review"]
	require.Len(t, review.Gates, 1)
	assert.Equal(t, "/project/root/prompts/gate.md", review.Gates[0].Prompt)
	assert.Equal(t, "Gate review", review.Gates[0].Description)
}

func TestConvertPipeline_MultipleGates(t *testing.T) {
	// Multiple gates run serially in the order they are declared. Each
	// gate's prompt is resolved relative to the pipeline root directory.
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "review"},
		Stages: map[string]stageTOML{
			"review": {
				Command: "review-agent",
				Gates: []gateTOML{
					{
						Prompt:      "prompts/automated.md",
						Description: "Automated quality check",
					},
					{
						Prompt:      "prompts/manual.md",
						Description: "Human sign-off",
						Mode:        "manual",
					},
				},
			},
		},
	}

	pc, err := convertPipeline(pt, "/project/root")
	require.NoError(t, err)

	review := pc.Stages["review"]
	require.Len(t, review.Gates, 2, "both gates should round-trip")
	assert.Equal(t, "/project/root/prompts/automated.md", review.Gates[0].Prompt)
	assert.Empty(t, review.Gates[0].Mode)
	assert.Equal(t, "/project/root/prompts/manual.md", review.Gates[1].Prompt)
	assert.Equal(t, "manual", review.Gates[1].Mode)
}

func TestStageCommand_WithResolvedPrompt_ReturnsHcAgent(t *testing.T) {
	e := New(testConfig(t))
	pc := &PipelineConfig{
		DefaultRunner: "claude",
		Stages: map[protocol.Stage]StageConfig{
			"refine": {Prompt: "/repo/root/.honeycomb/prompts/refine.md"},
		},
	}

	cmd := e.StageCommand(pc)
	name, args := cmd("refine", "run-abc")
	assert.Equal(t, "@hc-agent", name)
	assert.Nil(t, args)
}

func TestMermaid_StageLabels(t *testing.T) {
	e := New(testConfig(t))

	pc := &PipelineConfig{
		Entry: "build",
		Stages: map[protocol.Stage]StageConfig{
			"build": {Description: "Build the project"},
			"test":  {}, // no description, use stage name
		},
		Order: []protocol.Stage{"build", "test"},
	}

	m := e.Mermaid(pc)
	assert.True(t, strings.Contains(m, "`build`[\"Build the project\"]"))
	assert.True(t, strings.Contains(m, "`test`[\"test\"]"))
}

func TestMaxRetries(t *testing.T) {
	threeRetries := 3
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "a"},
		Defaults: defaultsSection{MaxRetries: 2, Runner: "claude"},
		Stages: map[string]stageTOML{
			"a": {
				Description: "stage a",
				Prompt:      "a.md",
				MaxRetries:  &threeRetries,
			},
			"b": {
				Description: "stage b",
				Prompt:      "b.md",
				OnSuccess:   stringOrStrings{"a"},
			},
		},
	}

	eng := New(nil)
	pc, err := convertPipeline(pt, "/tmp")
	require.NoError(t, err)

	maxRetries := eng.MaxRetries(pc)
	assert.Equal(t, 3, maxRetries(protocol.Stage("a")))
	assert.Equal(t, 2, maxRetries(protocol.Stage("b")))
	assert.Equal(t, 2, maxRetries(protocol.Stage("nonexistent")))
}

func TestStageRunner(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "a"},
		Defaults: defaultsSection{
			MaxRetries: 2,
			Runner:     "claude",
		},
		Stages: map[string]stageTOML{
			"a": {
				Description: "stage a with default runner",
				Prompt:      "a.md",
			},
			"b": {
				Description: "stage b with override",
				Prompt:      "b.md",
				Runner:      "codex",
				OnSuccess:   stringOrStrings{"a"},
			},
		},
	}

	eng := New(nil)
	pc, err := convertPipeline(pt, "/tmp")
	require.NoError(t, err)

	stageRunner := eng.StageRunner(pc)
	assert.Equal(t, "claude", stageRunner(protocol.Stage("a")), "should inherit default")
	assert.Equal(t, "codex", stageRunner(protocol.Stage("b")), "should use override")
	assert.Equal(t, "claude", stageRunner(protocol.Stage("nonexistent")), "unknown falls back to default")
}

func TestEngine_WorktreeStages(t *testing.T) {
	cfg := &config.Config{}
	eng := New(cfg)

	pc := &PipelineConfig{
		Stages: map[protocol.Stage]StageConfig{
			"implement": {Worktree: true},
			"review":    {Worktree: true},
			"refine":    {},
		},
	}

	stages := eng.WorktreeStages(pc)
	assert.True(t, stages["implement"])
	assert.True(t, stages["review"])
	assert.False(t, stages["refine"])
}

func TestConvertPipeline_Model(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "a"},
		Defaults: defaultsSection{
			Runner: "claude",
			Model:  "gpt-4",
		},
		Stages: map[string]stageTOML{
			"a": {
				Prompt: "a.md",
			},
			"b": {
				Prompt: "b.md",
				Model:  "claude-3",
			},
		},
	}

	pc, err := convertPipeline(pt, t.TempDir())
	require.NoError(t, err)

	// Stage a inherits default model.
	assert.Equal(t, "gpt-4", pc.Stages["a"].Model)
	// Stage b overrides it.
	assert.Equal(t, "claude-3", pc.Stages["b"].Model)
}

func TestStageModel(t *testing.T) {
	pc := &PipelineConfig{
		DefaultModel: "gpt-4",
		Stages: map[protocol.Stage]StageConfig{
			"a": {Model: ""}, // should fall back
			"b": {Model: "claude-3"},
		},
	}

	eng := New(nil)
	stageModel := eng.StageModel(pc)
	assert.Equal(t, "gpt-4", stageModel(protocol.Stage("a")))
	assert.Equal(t, "claude-3", stageModel(protocol.Stage("b")))
	assert.Equal(t, "gpt-4", stageModel(protocol.Stage("nonexistent")))
}

func TestGateOverrides(t *testing.T) {
	pc := &PipelineConfig{
		DefaultRunner: "claude",
		DefaultModel:  "gpt-4",
		Stages: map[protocol.Stage]StageConfig{
			"a": {
				Runner: "gemini",
				Model:  "pro",
				Gates: []GateConfig{{
					Prompt: "gp.md",
				}},
			},
			"b": {
				Runner: "gemini",
				Model:  "pro",
				Gates: []GateConfig{{
					Prompt: "gp.md",
					Runner: "codex",
					Model:  "gpt-3.5",
				}},
			},
		},
	}

	eng := New(nil)
	gateRunner := eng.GateRunner(pc)
	gateModel := eng.GateModel(pc)

	// Stage a gate: no explicit runner/model, falls back to pipeline defaults
	// (never the stage runner — gates must use independent runners).
	assert.Equal(t, "claude", gateRunner(protocol.Stage("a"), 0))
	assert.Equal(t, "gpt-4", gateModel(protocol.Stage("a"), 0))

	// Stage b gate: explicit runner+model overrides.
	assert.Equal(t, "codex", gateRunner(protocol.Stage("b"), 0))
	assert.Equal(t, "gpt-3.5", gateModel(protocol.Stage("b"), 0))

	// Non-existent stage falls back to pipeline defaults.
	assert.Equal(t, "claude", gateRunner(protocol.Stage("nonexistent"), 0))
	assert.Equal(t, "gpt-4", gateModel(protocol.Stage("nonexistent"), 0))

	// Out-of-range gate index also falls back to pipeline defaults.
	assert.Equal(t, "claude", gateRunner(protocol.Stage("a"), 5))
	assert.Equal(t, "gpt-4", gateModel(protocol.Stage("a"), 5))
}

func TestGateCount(t *testing.T) {
	pc := &PipelineConfig{
		Stages: map[protocol.Stage]StageConfig{
			"none":   {},
			"single": {Gates: []GateConfig{{Prompt: "a.md"}}},
			"multi":  {Gates: []GateConfig{{Prompt: "a.md"}, {Prompt: "b.md"}}},
		},
	}

	eng := New(nil)
	count := eng.GateCount(pc)
	assert.Equal(t, 0, count("none"))
	assert.Equal(t, 1, count("single"))
	assert.Equal(t, 2, count("multi"))
	assert.Equal(t, 0, count("unknown"))
}

func TestGateEndpoint_MultipleGates(t *testing.T) {
	// Each gate in a multi-gate stage resolves its endpoint
	// independently; index 0 uses its own override, index 1 falls back.
	pc := &PipelineConfig{
		DefaultEndpoint: "http://localhost:1234/v1",
		Stages: map[protocol.Stage]StageConfig{
			"review": {
				Endpoint: "http://stage.example/v1",
				Gates: []GateConfig{
					{Prompt: "a.md", Endpoint: "http://gate0.example/v1"},
					{Prompt: "b.md"},
				},
			},
		},
	}

	eng := New(nil)
	ep := eng.GateEndpoint(pc)
	assert.Equal(t, "http://gate0.example/v1", ep("review", 0), "first gate uses its own override")
	assert.Equal(t, "http://localhost:1234/v1", ep("review", 1), "second gate falls back to pipeline default, not stage")
}

func TestStageEndpoint(t *testing.T) {
	pc := &PipelineConfig{
		DefaultEndpoint: "http://localhost:1234/v1",
		Stages: map[protocol.Stage]StageConfig{
			"a": {Endpoint: ""},
			"b": {Endpoint: "http://localhost:11434/v1"},
		},
	}

	eng := New(nil)
	stageEndpoint := eng.StageEndpoint(pc)
	assert.Equal(t, "http://localhost:1234/v1", stageEndpoint(protocol.Stage("a")), "should fall back to default")
	assert.Equal(t, "http://localhost:11434/v1", stageEndpoint(protocol.Stage("b")), "should use override")
	assert.Equal(t, "http://localhost:1234/v1", stageEndpoint(protocol.Stage("nonexistent")), "unknown falls back to default")
}

func TestGateEndpoint(t *testing.T) {
	pc := &PipelineConfig{
		DefaultEndpoint: "http://localhost:1234/v1",
		Stages: map[protocol.Stage]StageConfig{
			"a": {
				Endpoint: "http://localhost:11434/v1",
				Gates:    []GateConfig{{Prompt: "gp.md"}},
			},
			"b": {
				Endpoint: "http://localhost:11434/v1",
				Gates: []GateConfig{{
					Prompt:   "gp.md",
					Endpoint: "http://localhost:9999/v1",
				}},
			},
		},
	}

	eng := New(nil)
	gateEndpoint := eng.GateEndpoint(pc)

	// Stage a gate: no explicit endpoint, falls back to pipeline default (never stage).
	assert.Equal(t, "http://localhost:1234/v1", gateEndpoint(protocol.Stage("a"), 0))
	// Stage b gate: explicit endpoint override.
	assert.Equal(t, "http://localhost:9999/v1", gateEndpoint(protocol.Stage("b"), 0))
	// Non-existent stage falls back to default.
	assert.Equal(t, "http://localhost:1234/v1", gateEndpoint(protocol.Stage("nonexistent"), 0))
}

func TestConvertPipeline_Endpoint(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "a"},
		Defaults: defaultsSection{
			Runner:   "openai",
			Endpoint: "http://localhost:1234/v1",
		},
		Stages: map[string]stageTOML{
			"a": {Prompt: "a.md"},
			"b": {Prompt: "b.md", Endpoint: "http://localhost:11434/v1"},
		},
	}

	pc, err := convertPipeline(pt, t.TempDir())
	require.NoError(t, err)

	assert.Equal(t, "http://localhost:1234/v1", pc.DefaultEndpoint)
	assert.Equal(t, "http://localhost:1234/v1", pc.Stages["a"].Endpoint)
	assert.Equal(t, "http://localhost:11434/v1", pc.Stages["b"].Endpoint)
}

func TestEngine_WorktreeTTL(t *testing.T) {
	pt := &pipelineTOML{
		Pipeline: pipelineSection{Entry: "a"},
		Defaults: defaultsSection{
			Runner:      "claude",
			WorktreeTTL: durationString(48 * time.Hour),
		},
		Stages: map[string]stageTOML{
			"a": {Prompt: "a.md"},
		},
	}

	pc, err := convertPipeline(pt, t.TempDir())
	require.NoError(t, err)

	e := New(testConfig(t))
	assert.Equal(t, 48*time.Hour, pc.DefaultWorktreeTTL)
	assert.Equal(t, 48*time.Hour, e.WorktreeTTL(pc), "accessor should surface the pipeline default")
}

// TestResolve_KnowledgeDefaults verifies that a pipeline using the
// embedded default (or one that doesn't declare any [knowledge] blocks)
// ends up with sensible per-stage injection defaults. The refine and
// analyze stages focus on Patterns and ArchitecturalTruths; implement
// focuses on Traps and Patterns; review and compound see all three.
// Regression guard: if any stage silently drops Knowledge.Enabled, the
// broker will post assignments with no prior art even for repos with a
// populated knowledge base.
func TestResolve_KnowledgeDefaults(t *testing.T) {
	e := New(testConfig(t))
	pc, err := e.Resolve(t.TempDir())
	require.NoError(t, err)

	cases := []struct {
		stage     protocol.Stage
		types     []string
		limit     int
		wantEnab  bool
		describes string
	}{
		{protocol.StageRefine, []string{protocol.KnowledgeTypePattern, protocol.KnowledgeTypeArchitecturalTruth}, 5, true, "refine sees Patterns + ArchitecturalTruths"},
		{protocol.StageAnalyze, []string{protocol.KnowledgeTypePattern, protocol.KnowledgeTypeArchitecturalTruth}, 5, true, "analyze sees Patterns + ArchitecturalTruths"},
		{protocol.StageImplement, []string{protocol.KnowledgeTypeTrap, protocol.KnowledgeTypePattern}, 5, true, "implement sees Traps + Patterns"},
		{protocol.StageReview, []string{protocol.KnowledgeTypePattern, protocol.KnowledgeTypeTrap, protocol.KnowledgeTypeArchitecturalTruth}, 5, true, "review sees all three"},
		{protocol.StageCompound, []string{protocol.KnowledgeTypePattern, protocol.KnowledgeTypeTrap, protocol.KnowledgeTypeArchitecturalTruth}, 10, true, "compound sees all three with higher limit"},
	}
	for _, tc := range cases {
		t.Run(string(tc.stage), func(t *testing.T) {
			sc := pc.Stages[tc.stage]
			assert.Equal(t, tc.wantEnab, sc.Knowledge.Enabled, tc.describes)
			assert.Equal(t, tc.types, sc.Knowledge.Types)
			assert.Equal(t, tc.limit, sc.Knowledge.Limit)
		})
	}
}

// TestResolve_KnowledgeOverride verifies a per-stage [knowledge] block
// overrides the defaults field-by-field: fields that are set override,
// fields that are omitted keep the default.
func TestResolve_KnowledgeOverride(t *testing.T) {
	dir := t.TempDir()
	writePipeline(t, dir, `
[pipeline]
entry = "refine"

[defaults]
runner = "claude"

[stages.refine]
description = "refine"
prompt = ".honeycomb/prompts/refine.md"
on_success = "done"

[stages.refine.knowledge]
enabled = false

[stages.done]
description = "done"
prompt = ".honeycomb/prompts/refine.md"

[stages.done.knowledge]
types = ["Trap"]
limit = 2
`)

	e := New(testConfig(t))
	pc, err := e.Resolve(dir)
	require.NoError(t, err)

	refine := pc.Stages[protocol.StageRefine]
	assert.False(t, refine.Knowledge.Enabled, "explicit enabled=false must win")
	// Types and Limit were not overridden — they keep the built-in refine default.
	assert.Equal(t, []string{protocol.KnowledgeTypePattern, protocol.KnowledgeTypeArchitecturalTruth}, refine.Knowledge.Types)
	assert.Equal(t, 5, refine.Knowledge.Limit)

	// "done" isn't a built-in stage, so its default KnowledgeConfig is
	// the zero value. The [knowledge] block then layers in types and
	// limit, but enabled stays false (default). This pins that a repo
	// author who wants to enable injection on a custom stage must set
	// enabled = true explicitly.
	done := pc.Stages[protocol.Stage("done")]
	assert.False(t, done.Knowledge.Enabled, "custom stage must explicitly opt in via enabled=true")
	assert.Equal(t, []string{protocol.KnowledgeTypeTrap}, done.Knowledge.Types)
	assert.Equal(t, 2, done.Knowledge.Limit)
}

// TestConvertPipeline_StageKind verifies that protocol.StageKind round-trips
// through the engine's conversion layer: empty → agent (default behaviour),
// explicit "observation" produces a stage that does not inherit defaults.runner
// or default-to-true on worktree, and observation stages reject any of the
// agent-only fields (prompt / runner / command / gate) so misconfiguration
// fails fast.
func TestConvertPipeline_StageKind(t *testing.T) {
	t.Run("kind defaults to agent and inherits defaults.runner", func(t *testing.T) {
		dir := t.TempDir()
		writePipeline(t, dir, `
[pipeline]
entry = "a"

[defaults]
runner = "claude"

[stages.a]
prompt = ".honeycomb/prompts/a.md"
`)
		// Provide the prompt so resolvePrompt finds it on disk.
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".honeycomb", "prompts"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "prompts", "a.md"), []byte("x"), 0o600))

		eng := New(testConfig(t))
		pc, err := eng.Resolve(dir)
		require.NoError(t, err)

		a := pc.Stages["a"]
		assert.Equal(t, protocol.StageKindAgent, a.Kind, "omitted kind must resolve to agent for backward compat")
		assert.Equal(t, "claude", a.Runner, "agent stages still inherit defaults.runner")
		assert.True(t, a.Worktree, "agent stages still default worktree=true")
	})

	t.Run("kind=observation skips runner/prompt/worktree defaults", func(t *testing.T) {
		dir := t.TempDir()
		writePipeline(t, dir, `
[pipeline]
entry = "a"

[defaults]
runner = "claude"

[stages.a]
description = "first"
on_success = "watch"

[stages.watch]
description = "PR-merged observation"
kind = "observation"
`)
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".honeycomb", "prompts"), 0o755))
		// `a` needs a prompt for validation to pass; observation `watch`
		// must not. resolvePrompt accepts the conventional layout via the
		// embedded fallback path, so we don't need a real file for `a`
		// when it points at .honeycomb/prompts/a.md and we write one.
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "prompts", "a.md"), []byte("x"), 0o600))
		// Patch the TOML to give `a` a prompt so the agent-stage validation
		// passes; we have to rewrite because writePipeline already wrote
		// the file above.
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "pipeline.toml"), []byte(`
[pipeline]
entry = "a"

[defaults]
runner = "claude"

[stages.a]
description = "first"
prompt = ".honeycomb/prompts/a.md"
on_success = "watch"

[stages.watch]
description = "PR-merged observation"
kind = "observation"
event = "pr_merged"
`), 0o600))

		eng := New(testConfig(t))
		pc, err := eng.Resolve(dir)
		require.NoError(t, err)

		watch := pc.Stages["watch"]
		assert.Equal(t, protocol.StageKindObservation, watch.Kind, "explicit kind=observation must round-trip")
		assert.Equal(t, protocol.ObservationEventPRMerged, watch.Event, "observation event must round-trip onto StageConfig")
		assert.Empty(t, watch.Runner, "observation stages must not inherit defaults.runner — they launch no process")
		assert.Empty(t, watch.Prompt, "observation stages must not have a prompt resolved")
		assert.False(t, watch.Worktree, "observation stages must default worktree=false (no process to isolate)")

		// StageKind accessor must return the same value.
		kindOf := eng.StageKind(pc)
		assert.Equal(t, protocol.StageKindObservation, kindOf("watch"))
		assert.Equal(t, protocol.StageKindAgent, kindOf("a"))
		// Unknown stage falls back to agent so callers default to the
		// historical dispatch path when they encounter a stage outside
		// the configured set.
		assert.Equal(t, protocol.StageKindAgent, kindOf("unknown-stage"))

		// StageObservationEvent accessor must surface the configured
		// trigger as a broker.BrokerEventType so the dispatch path can
		// compare incoming events without a string conversion at every
		// callsite. Agent stages and unknown stages must resolve to "".
		eventOf := eng.StageObservationEvent(pc)
		assert.Equal(t, broker.BrokerEventType("pr_merged"), eventOf("watch"))
		assert.Equal(t, broker.BrokerEventType(""), eventOf("a"),
			"agent stages must not resolve to a broker event")
		assert.Equal(t, broker.BrokerEventType(""), eventOf("unknown-stage"),
			"unknown stages must not resolve to a broker event")
	})

	t.Run("observation with prompt is rejected", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".honeycomb"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "pipeline.toml"), []byte(`
[pipeline]
entry = "watch"

[stages.watch]
kind = "observation"
event = "pr_merged"
prompt = ".honeycomb/prompts/watch.md"
`), 0o600))

		eng := New(testConfig(t))
		_, err := eng.Resolve(dir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "kind=observation")
		assert.Contains(t, err.Error(), "prompt")
	})

	t.Run("observation with explicit runner is rejected", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".honeycomb"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "pipeline.toml"), []byte(`
[pipeline]
entry = "watch"

[stages.watch]
kind = "observation"
event = "pr_merged"
runner = "claude"
`), 0o600))

		eng := New(testConfig(t))
		_, err := eng.Resolve(dir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "kind=observation")
		assert.Contains(t, err.Error(), "runner")
	})

	t.Run("observation with command is rejected", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".honeycomb"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "pipeline.toml"), []byte(`
[pipeline]
entry = "watch"

[stages.watch]
kind = "observation"
event = "pr_merged"
command = "/bin/true"
`), 0o600))

		eng := New(testConfig(t))
		_, err := eng.Resolve(dir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "kind=observation")
		assert.Contains(t, err.Error(), "command")
	})

	t.Run("observation with gate is rejected", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".honeycomb", "prompts"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "prompts", "g.md"), []byte("x"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "pipeline.toml"), []byte(`
[pipeline]
entry = "watch"

[stages.watch]
kind = "observation"
event = "pr_merged"

[stages.watch.gate]
prompt = ".honeycomb/prompts/g.md"
`), 0o600))

		eng := New(testConfig(t))
		_, err := eng.Resolve(dir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "kind=observation")
		assert.Contains(t, err.Error(), "gate")
	})

	t.Run("observation without event is rejected", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".honeycomb"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "pipeline.toml"), []byte(`
[pipeline]
entry = "watch"

[stages.watch]
kind = "observation"
`), 0o600))

		eng := New(testConfig(t))
		_, err := eng.Resolve(dir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "kind=observation")
		assert.Contains(t, err.Error(), "event")
	})

	t.Run("agent with event is rejected", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".honeycomb", "prompts"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "prompts", "a.md"), []byte("x"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "pipeline.toml"), []byte(`
[pipeline]
entry = "a"

[defaults]
runner = "claude"

[stages.a]
prompt = ".honeycomb/prompts/a.md"
event = "pr_merged"
`), 0o600))

		eng := New(testConfig(t))
		_, err := eng.Resolve(dir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "event")
		assert.Contains(t, err.Error(), "kind=observation")
	})

	t.Run("invalid event value is rejected at parse time", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".honeycomb"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "pipeline.toml"), []byte(`
[pipeline]
entry = "watch"

[stages.watch]
kind = "observation"
event = "pr_open"
`), 0o600))

		eng := New(testConfig(t))
		_, err := eng.Resolve(dir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "stages.watch.event")
		assert.Contains(t, err.Error(), "invalid observation event")
	})

	t.Run("invalid kind value is rejected at parse time", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".honeycomb"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".honeycomb", "pipeline.toml"), []byte(`
[pipeline]
entry = "a"

[stages.a]
kind = "observe"
`), 0o600))

		eng := New(testConfig(t))
		_, err := eng.Resolve(dir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "stages.a.kind")
		assert.Contains(t, err.Error(), "invalid stage kind")
	})
}
