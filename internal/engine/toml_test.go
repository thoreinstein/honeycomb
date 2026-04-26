package engine

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParsePipelineFile_FullConfig(t *testing.T) {
	data := []byte(`
[pipeline]
name = "default"
description = "Full development pipeline"
entry = "refine"

[defaults]
timeout = "30m"
max_retries = 2

[stages.refine]
description = "Refine rough idea into spec"
prompt = "You are a refinement agent."
command = "claude"
args = ["--model", "opus"]
on_success = "analyze"
on_failure = ["refine", "compound"]
worktree = false
timeout = "15m"
max_retries = 3

[[stages.refine.routing]]
condition = "needs_more_info"
target = "refine"
reason = "Spec incomplete, loop back"

[stages.analyze]
description = "Analyze spec into plan"
prompt = "You are an analysis agent."
command = "claude"
args = ["--model", "sonnet"]
on_success = ["implement"]
on_failure = "refine"
worktree = false
timeout = "20m"

[stages.implement]
description = "Implement the plan"
prompt = "You are an implementation agent."
command = "claude"
args = ["--model", "opus"]
on_success = "review"
on_failure = "analyze"
worktree = true
`)

	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)

	// Pipeline section
	assert.Equal(t, "default", cfg.Pipeline.Name)
	assert.Equal(t, "Full development pipeline", cfg.Pipeline.Description)
	assert.Equal(t, "refine", cfg.Pipeline.Entry)

	// Defaults section
	assert.Equal(t, durationString(30*time.Minute), cfg.Defaults.Timeout)
	assert.Equal(t, 2, cfg.Defaults.MaxRetries)

	// Stages
	require.Len(t, cfg.Stages, 3)

	// refine stage
	refine := cfg.Stages["refine"]
	assert.Equal(t, "Refine rough idea into spec", refine.Description)
	assert.Equal(t, "You are a refinement agent.", refine.Prompt)
	assert.Equal(t, "claude", refine.Command)
	assert.Equal(t, []string{"--model", "opus"}, refine.Args)
	assert.Equal(t, stringOrStrings{"analyze"}, refine.OnSuccess)
	assert.Equal(t, stringOrStrings{"refine", "compound"}, refine.OnFailure)
	require.NotNil(t, refine.Worktree)
	assert.False(t, *refine.Worktree)
	assert.Equal(t, durationString(15*time.Minute), refine.Timeout)
	require.NotNil(t, refine.MaxRetries)
	assert.Equal(t, 3, *refine.MaxRetries)

	// analyze stage — max_retries not set, worktree explicitly false
	analyze := cfg.Stages["analyze"]
	assert.Equal(t, stringOrStrings{"implement"}, analyze.OnSuccess)
	assert.Equal(t, stringOrStrings{"refine"}, analyze.OnFailure)
	assert.Nil(t, analyze.MaxRetries)
	assert.Equal(t, durationString(20*time.Minute), analyze.Timeout)
	require.NotNil(t, analyze.Worktree)
	assert.False(t, *analyze.Worktree)

	// implement stage — worktree true
	impl := cfg.Stages["implement"]
	require.NotNil(t, impl.Worktree)
	assert.True(t, *impl.Worktree)
	assert.Equal(t, stringOrStrings{"review"}, impl.OnSuccess)
	assert.Equal(t, stringOrStrings{"analyze"}, impl.OnFailure)

	// Routing rules on refine
	require.Len(t, refine.Routing, 1)
	assert.Equal(t, "needs_more_info", refine.Routing[0].Condition)
	assert.Equal(t, "refine", refine.Routing[0].Target)
	assert.Equal(t, "Spec incomplete, loop back", refine.Routing[0].Reason)
}

func TestParsePipelineFile_WorktreeTTL(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "run"

[defaults]
worktree_ttl = "48h"

[stages.run]
command = "true"
`)

	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)
	assert.Equal(t, durationString(48*time.Hour), cfg.Defaults.WorktreeTTL)
}

func TestParsePipelineFile_WorktreeTTL_Unset(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "run"

[stages.run]
command = "true"
`)

	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)
	assert.Equal(t, durationString(0), cfg.Defaults.WorktreeTTL)
}

func TestParsePipelineFile_WorktreeTTL_Invalid(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "run"

[defaults]
worktree_ttl = "nonsense"

[stages.run]
command = "true"
`)

	_, err := parsePipelineFile(data)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "worktree_ttl")
}

func TestParsePipelineFile_Minimal(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "build"

[stages.build]
command = "make"
`)

	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)

	assert.Equal(t, "build", cfg.Pipeline.Entry)
	assert.Empty(t, cfg.Pipeline.Name)
	assert.Empty(t, cfg.Pipeline.Description)

	require.Len(t, cfg.Stages, 1)
	build := cfg.Stages["build"]
	assert.Equal(t, "make", build.Command)
	assert.Nil(t, build.OnSuccess)
	assert.Nil(t, build.OnFailure)
	assert.Nil(t, build.MaxRetries)
	assert.Equal(t, durationString(0), build.Timeout)
	// Worktree omitted — remains nil at the TOML layer. The engine
	// resolves nil to the default (true) in convertPipeline.
	assert.Nil(t, build.Worktree)
}

func TestParsePipelineFile_WorktreeDefault(t *testing.T) {
	// Exercises the three shapes the parser must distinguish:
	// unset → nil (engine treats as true),
	// worktree = false → *false (explicit opt-out),
	// worktree = true → *true.
	data := []byte(`
[pipeline]
entry = "a"

[stages.a]
command = "true"

[stages.b]
command = "true"
worktree = false

[stages.c]
command = "true"
worktree = true
`)

	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)

	assert.Nil(t, cfg.Stages["a"].Worktree, "omitted worktree should decode as nil")

	require.NotNil(t, cfg.Stages["b"].Worktree)
	assert.False(t, *cfg.Stages["b"].Worktree, "explicit false should decode as *false")

	require.NotNil(t, cfg.Stages["c"].Worktree)
	assert.True(t, *cfg.Stages["c"].Worktree, "explicit true should decode as *true")
}

func TestParsePipelineFile_StringVsArray_OnSuccess(t *testing.T) {
	// Single string form
	dataSingle := []byte(`
[pipeline]
entry = "a"

[stages.a]
on_success = "b"
`)

	cfg, err := parsePipelineFile(dataSingle)
	require.NoError(t, err)
	assert.Equal(t, stringOrStrings{"b"}, cfg.Stages["a"].OnSuccess)

	// Array form
	dataArray := []byte(`
[pipeline]
entry = "a"

[stages.a]
on_success = ["b", "c"]
`)

	cfg, err = parsePipelineFile(dataArray)
	require.NoError(t, err)
	assert.Equal(t, stringOrStrings{"b", "c"}, cfg.Stages["a"].OnSuccess)
}

func TestParsePipelineFile_StringVsArray_OnFailure(t *testing.T) {
	// Single string form
	dataSingle := []byte(`
[pipeline]
entry = "a"

[stages.a]
on_failure = "err"
`)

	cfg, err := parsePipelineFile(dataSingle)
	require.NoError(t, err)
	assert.Equal(t, stringOrStrings{"err"}, cfg.Stages["a"].OnFailure)

	// Array form
	dataArray := []byte(`
[pipeline]
entry = "a"

[stages.a]
on_failure = ["err1", "err2"]
`)

	cfg, err = parsePipelineFile(dataArray)
	require.NoError(t, err)
	assert.Equal(t, stringOrStrings{"err1", "err2"}, cfg.Stages["a"].OnFailure)
}

func TestParsePipelineFile_RoutingRules(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "review"

[stages.review]
command = "review-agent"

[[stages.review.routing]]
condition = "approved"
target = "compound"
reason = "Review passed"

[[stages.review.routing]]
condition = "changes_requested"
target = "implement"
reason = "Needs rework"

[[stages.review.routing]]
condition = "rejected"
target = "refine"
reason = "Back to drawing board"
`)

	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)

	rules := cfg.Stages["review"].Routing
	require.Len(t, rules, 3)

	assert.Equal(t, "approved", rules[0].Condition)
	assert.Equal(t, "compound", rules[0].Target)
	assert.Equal(t, "Review passed", rules[0].Reason)

	assert.Equal(t, "changes_requested", rules[1].Condition)
	assert.Equal(t, "implement", rules[1].Target)

	assert.Equal(t, "rejected", rules[2].Condition)
	assert.Equal(t, "refine", rules[2].Target)
}

func TestParsePipelineFile_RunnerDefaults(t *testing.T) {
	data := []byte(`
[pipeline]
name = "t"
entry = "a"

[defaults]
runner = "claude"

[stages.a]
prompt = "prompt.md"
`)
	pt, err := parsePipelineFile(data)
	require.NoError(t, err)
	assert.Equal(t, "claude", pt.Defaults.Runner)
}

func TestParsePipelineFile_StageRunner(t *testing.T) {
	data := []byte(`
[pipeline]
name = "t"
entry = "a"

[defaults]
runner = "claude"

[stages.a]
prompt = "prompt.md"
runner = "codex"
`)
	pt, err := parsePipelineFile(data)
	require.NoError(t, err)
	assert.Equal(t, "claude", pt.Defaults.Runner)
	assert.Equal(t, "codex", pt.Stages["a"].Runner)
}

func TestParsePipelineFile_ExitCodes(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "review"

[stages.review]
command = "review-agent"

[stages.review.exit_codes]
"0" = "approved"
"1" = "changes_requested"
"2" = "rejected"
`)

	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)

	review := cfg.Stages["review"]
	require.NotNil(t, review.ExitCodes)
	assert.Equal(t, map[string]string{
		"0": "approved",
		"1": "changes_requested",
		"2": "rejected",
	}, review.ExitCodes)
}

func TestParsePipelineFile_GateConfig(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "refine"

[stages.refine]
command = "refine-agent"
on_success = "review"

[stages.refine.gate]
prompt = "prompts/refine-review.md"
description = "Review the refined spec"

[stages.review]
command = "review-agent"
`)
	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)

	refine := cfg.Stages["refine"]
	require.Len(t, refine.Gates, 1)
	assert.Equal(t, "prompts/refine-review.md", refine.Gates[0].Prompt)
	assert.Equal(t, "Review the refined spec", refine.Gates[0].Description)

	review := cfg.Stages["review"]
	assert.Empty(t, review.Gates)
}

func TestParsePipelineFile_GateConfig_NoPrompt(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "build"

[stages.build]
command = "make"

[stages.build.gate]
description = "Manual approval gate"
`)
	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)

	build := cfg.Stages["build"]
	require.Len(t, build.Gates, 1)
	assert.Empty(t, build.Gates[0].Prompt)
	assert.Equal(t, "Manual approval gate", build.Gates[0].Description)
}

// TestParsePipelineFile_MultipleGates verifies the array-of-tables form
// where a stage declares several gates that must run in sequence. Each
// gate retains its own configuration (mode, prompt, runner, etc.) and the
// order in the file is the dispatch order.
func TestParsePipelineFile_MultipleGates(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "review"

[stages.review]
command = "review-agent"

[[stages.review.gate]]
prompt = "prompts/automated-check.md"
description = "Automated quality check"
runner = "codex"

[[stages.review.gate]]
prompt = "prompts/manual-signoff.md"
description = "Human sign-off"
mode = "manual"
`)
	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)

	review := cfg.Stages["review"]
	require.Len(t, review.Gates, 2, "should parse both gates in order")

	assert.Equal(t, "prompts/automated-check.md", review.Gates[0].Prompt)
	assert.Equal(t, "Automated quality check", review.Gates[0].Description)
	assert.Equal(t, "codex", review.Gates[0].Runner)
	assert.Empty(t, review.Gates[0].Mode, "automated gate has no mode string")

	assert.Equal(t, "prompts/manual-signoff.md", review.Gates[1].Prompt)
	assert.Equal(t, "manual", review.Gates[1].Mode)
}

// TestParsePipelineFile_EmptyGateArray exercises the edge case of an
// explicitly empty [[stages.X.gate]] array. Older configs may rely on
// omitting the field entirely; an empty array must decode to no gates
// rather than fall through the type switch and error.
func TestParsePipelineFile_EmptyGateArray(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "a"

[stages.a]
command = "true"
gate = []
`)
	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)
	assert.Empty(t, cfg.Stages["a"].Gates, "empty array decodes to no gates")
}

func TestParsePipelineFile_InvalidTOML(t *testing.T) {
	data := []byte(`this is not valid [[[ toml !!!`)
	_, err := parsePipelineFile(data)
	assert.Error(t, err)
}

func TestParsePipelineFile_GateOverrides(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "a"

[stages.a]
prompt = "p.md"
[stages.a.gate]
prompt = "gp.md"
runner = "gemini"
model = "pro"
`)
	pt, err := parsePipelineFile(data)
	require.NoError(t, err)
	require.Len(t, pt.Stages["a"].Gates, 1)
	assert.Equal(t, "gemini", pt.Stages["a"].Gates[0].Runner)
	assert.Equal(t, "pro", pt.Stages["a"].Gates[0].Model)
}

func TestDecodeStringOrStrings(t *testing.T) {
	tests := []struct {
		name    string
		input   interface{}
		want    stringOrStrings
		wantErr bool
	}{
		{
			name:  "nil returns nil slice",
			input: nil,
			want:  nil,
		},
		{
			name:  "single string",
			input: "foo",
			want:  stringOrStrings{"foo"},
		},
		{
			name:  "empty string",
			input: "",
			want:  stringOrStrings{""},
		},
		{
			name:  "array of strings",
			input: []interface{}{"a", "b", "c"},
			want:  stringOrStrings{"a", "b", "c"},
		},
		{
			name:  "empty array",
			input: []interface{}{},
			want:  stringOrStrings{},
		},
		{
			name:    "integer errors",
			input:   42,
			wantErr: true,
		},
		{
			name:    "array with non-string element",
			input:   []interface{}{"a", 42},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decodeStringOrStrings(tt.input)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParsePipelineFile_Model(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "a"

[defaults]
model = "gpt-4"

[stages.a]
prompt = "p.md"

[stages.b]
prompt = "p.md"
model = "claude-3"
`)
	pt, err := parsePipelineFile(data)
	require.NoError(t, err)
	assert.Equal(t, "gpt-4", pt.Defaults.Model)
	assert.Equal(t, "", pt.Stages["a"].Model)
	assert.Equal(t, "claude-3", pt.Stages["b"].Model)
}

func TestParsePipelineFile_CaptureVerbose(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "a"

[capture]
verbose = true

[stages.a]
command = "true"

[stages.b]
command = "true"

[stages.b.capture]
verbose = false
`)
	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)

	assert.True(t, cfg.Capture.Verbose,
		"top-level [capture] verbose = true should parse")
	assert.Nil(t, cfg.Stages["a"].Capture,
		"stage with no [capture] sub-table should parse as nil (inherit)")
	require.NotNil(t, cfg.Stages["b"].Capture,
		"stage with [stages.b.capture] sub-table should parse a non-nil override")
	require.NotNil(t, cfg.Stages["b"].Capture.Verbose,
		"explicit verbose = false inside the capture sub-table should round-trip as a non-nil pointer")
	assert.False(t, *cfg.Stages["b"].Capture.Verbose,
		"explicit false should override the top-level default")
}

// TestParsePipelineFile_KnowledgeBlock covers the per-stage [knowledge]
// TOML block in its common shapes: omitted, partial override, full
// override, and explicit empty types array. A stage with no [knowledge]
// parses as Knowledge=nil so downstream code falls back to the built-in
// default; a block with a single field (e.g. `limit = 3`) keeps the other
// fields nil so defaults still apply to them; an explicit `types = []`
// round-trips as typesSet=true with a nil/empty slice so
// resolveKnowledgeConfig can treat it as "match all types".
func TestParsePipelineFile_KnowledgeBlock(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "a"

[stages.a]
command = "/bin/true"

[stages.b]
command = "/bin/true"

[stages.b.knowledge]
enabled = false

[stages.c]
command = "/bin/true"

[stages.c.knowledge]
enabled = true
types = ["Pattern", "Trap"]
limit = 3

[stages.d]
command = "/bin/true"

[stages.d.knowledge]
types = []
`)
	cfg, err := parsePipelineFile(data)
	require.NoError(t, err)

	assert.Nil(t, cfg.Stages["a"].Knowledge,
		"stage without a [knowledge] block should parse as nil (inherit defaults)")

	require.NotNil(t, cfg.Stages["b"].Knowledge)
	require.NotNil(t, cfg.Stages["b"].Knowledge.Enabled)
	assert.False(t, *cfg.Stages["b"].Knowledge.Enabled)
	assert.Nil(t, cfg.Stages["b"].Knowledge.Limit)
	assert.False(t, cfg.Stages["b"].Knowledge.typesSet)

	require.NotNil(t, cfg.Stages["c"].Knowledge)
	require.NotNil(t, cfg.Stages["c"].Knowledge.Enabled)
	assert.True(t, *cfg.Stages["c"].Knowledge.Enabled)
	assert.Equal(t, []string{"Pattern", "Trap"}, cfg.Stages["c"].Knowledge.Types)
	assert.True(t, cfg.Stages["c"].Knowledge.typesSet)
	require.NotNil(t, cfg.Stages["c"].Knowledge.Limit)
	assert.Equal(t, 3, *cfg.Stages["c"].Knowledge.Limit)

	require.NotNil(t, cfg.Stages["d"].Knowledge)
	assert.True(t, cfg.Stages["d"].Knowledge.typesSet,
		"explicit empty array should set typesSet=true so it overrides the default list")
	assert.Empty(t, cfg.Stages["d"].Knowledge.Types)
}

// TestParsePipelineFile_KnowledgeUnknownField pins the strict-validation
// contract: a typo in the [knowledge] block surfaces at parse time rather
// than being silently dropped and leaving the pipeline with a
// mis-configured default.
func TestParsePipelineFile_KnowledgeUnknownField(t *testing.T) {
	data := []byte(`
[pipeline]
entry = "a"

[stages.a]
command = "/bin/true"

[stages.a.knowledge]
enbaled = true
`)
	_, err := parsePipelineFile(data)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown knowledge field")
}

// TestParsePipelineFile_KnowledgeLimitBounds verifies that the limit
// field is range-checked during decode. A negative limit is caller
// error (the downstream short-circuit on limit <= 0 would mask it as
// "injection happened but fetched nothing") and a value larger than
// MaxInt would wrap silently on a 32-bit cast — both must surface as
// explicit parse errors instead.
func TestParsePipelineFile_KnowledgeLimitBounds(t *testing.T) {
	t.Run("negative limit", func(t *testing.T) {
		data := []byte(`
[pipeline]
entry = "a"

[stages.a]
command = "/bin/true"

[stages.a.knowledge]
limit = -1
`)
		_, err := parsePipelineFile(data)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "negative value",
			"negative limit must be rejected with a message naming the cause")
	})

	t.Run("overflow limit", func(t *testing.T) {
		// 2^62 is representable as int64 but exceeds math.MaxInt32 so
		// the old cast would wrap on 32-bit platforms. The decoder
		// must refuse regardless of platform width.
		data := []byte(`
[pipeline]
entry = "a"

[stages.a]
command = "/bin/true"

[stages.a.knowledge]
limit = 4611686018427387904
`)
		// Skip on platforms where int is 64-bit because 2^62 fits;
		// the overflow check only fires when int is narrower.
		if strconv.IntSize >= 64 {
			t.Skip("int is 64-bit on this platform; overflow path not reachable with this fixture")
		}
		_, err := parsePipelineFile(data)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "exceeds platform int range",
			"overflowing limit must be rejected with a message naming the cause")
	})

	t.Run("zero limit is valid", func(t *testing.T) {
		// limit = 0 is the downstream "don't inject" knob — valid as
		// a config shape even though fetchPriorArt treats it as
		// disabled.
		data := []byte(`
[pipeline]
entry = "a"

[stages.a]
command = "/bin/true"

[stages.a.knowledge]
limit = 0
`)
		_, err := parsePipelineFile(data)
		require.NoError(t, err, "limit = 0 must decode cleanly; it's the explicit no-inject form")
	})
}

// TestParsePipelineFile_KnowledgeMethod pins the new method field on
// the [knowledge] block: empty string and the canonical "recency"/
// "semantic" tokens decode cleanly; an unknown value surfaces at parse
// time so a typo doesn't silently fall through to the default recency
// path.
func TestParsePipelineFile_KnowledgeMethod(t *testing.T) {
	t.Run("recency parses", func(t *testing.T) {
		data := []byte(`
[pipeline]
entry = "a"

[stages.a]
command = "/bin/true"

[stages.a.knowledge]
method = "recency"
`)
		cfg, err := parsePipelineFile(data)
		require.NoError(t, err)
		assert.Equal(t, "recency", cfg.Stages["a"].Knowledge.Method)
	})

	t.Run("semantic parses", func(t *testing.T) {
		data := []byte(`
[pipeline]
entry = "a"

[stages.a]
command = "/bin/true"

[stages.a.knowledge]
method = "semantic"
`)
		cfg, err := parsePipelineFile(data)
		require.NoError(t, err)
		assert.Equal(t, "semantic", cfg.Stages["a"].Knowledge.Method)
	})

	t.Run("unknown value rejected", func(t *testing.T) {
		data := []byte(`
[pipeline]
entry = "a"

[stages.a]
command = "/bin/true"

[stages.a.knowledge]
method = "fuzzy"
`)
		_, err := parsePipelineFile(data)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "method")
	})
}

func TestParsePipelineFile_StageKind(t *testing.T) {
	t.Run("kind defaults to empty (agent semantics)", func(t *testing.T) {
		data := []byte(`
[pipeline]
entry = "a"

[stages.a]
command = "/bin/true"
`)
		cfg, err := parsePipelineFile(data)
		require.NoError(t, err)
		// The TOML layer keeps the raw string; protocol.ParseStageKind in
		// convertPipeline maps "" → StageKindAgent. Tests for the
		// resolved StageConfig.Kind live in engine_test.go.
		assert.Empty(t, cfg.Stages["a"].Kind)
	})

	t.Run("kind = observation parses verbatim", func(t *testing.T) {
		data := []byte(`
[pipeline]
entry = "a"

[stages.a]
kind = "observation"
`)
		cfg, err := parsePipelineFile(data)
		require.NoError(t, err)
		assert.Equal(t, "observation", cfg.Stages["a"].Kind)
	})

	t.Run("kind = agent parses verbatim", func(t *testing.T) {
		data := []byte(`
[pipeline]
entry = "a"

[stages.a]
kind = "agent"
command = "/bin/true"
`)
		cfg, err := parsePipelineFile(data)
		require.NoError(t, err)
		assert.Equal(t, "agent", cfg.Stages["a"].Kind)
	})
}
