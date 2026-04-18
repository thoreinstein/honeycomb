package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/defaults"
)

// resetInitFlags restores the package-level init flags to their zero values
// between test cases. Cobra flag state is module-global, so tests must clean
// up or they leak into one another.
func resetInitFlags(t *testing.T) {
	t.Helper()
	saved := struct {
		force, pipelineOnly, promptsOnly bool
	}{initForce, initPipelineOnly, initPromptsOnly}
	t.Cleanup(func() {
		initForce, initPipelineOnly, initPromptsOnly = saved.force, saved.pipelineOnly, saved.promptsOnly
	})
	initForce, initPipelineOnly, initPromptsOnly = false, false, false
}

func TestRunInit_CleanDirectory(t *testing.T) {
	resetInitFlags(t)
	dir := t.TempDir()

	var out bytes.Buffer
	require.NoError(t, runInit(&out, dir))

	// pipeline.toml was copied verbatim from the embedded defaults.
	got, err := os.ReadFile(filepath.Join(dir, ".honeycomb", "pipeline.toml"))
	require.NoError(t, err)
	want, err := defaults.FS.ReadFile("pipeline.toml")
	require.NoError(t, err)
	assert.Equal(t, want, got, "pipeline.toml content should match embedded default")

	// Every embedded prompt ended up on disk with matching content.
	promptsDir := filepath.Join(dir, ".honeycomb", "prompts")
	entries, err := defaults.FS.ReadDir("prompts")
	require.NoError(t, err)
	require.NotEmpty(t, entries, "sanity: embedded prompts should not be empty")
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		wantPrompt, rerr := defaults.FS.ReadFile("prompts/" + e.Name())
		require.NoError(t, rerr)
		gotPrompt, rerr := os.ReadFile(filepath.Join(promptsDir, e.Name()))
		require.NoError(t, rerr, "prompt %s should exist on disk", e.Name())
		assert.Equal(t, wantPrompt, gotPrompt, "prompt %s content should match", e.Name())
	}

	// Next-steps guidance reaches stdout.
	assert.Contains(t, out.String(), "Next steps:")
	assert.Contains(t, out.String(), "hc up")
}

func TestRunInit_RefusesExistingDir(t *testing.T) {
	resetInitFlags(t)
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, ".honeycomb"), 0o755))

	var out bytes.Buffer
	err := runInit(&out, dir)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "already exists")
	assert.Contains(t, err.Error(), "--force")
}

func TestRunInit_ForceOverwrites(t *testing.T) {
	resetInitFlags(t)
	dir := t.TempDir()

	// Pre-seed with a sentinel pipeline.toml to prove it gets replaced.
	honeycombDir := filepath.Join(dir, ".honeycomb")
	require.NoError(t, os.MkdirAll(honeycombDir, 0o755))
	sentinel := []byte("# stale content — must be replaced\n")
	require.NoError(t, os.WriteFile(filepath.Join(honeycombDir, "pipeline.toml"), sentinel, 0o644))

	initForce = true

	var out bytes.Buffer
	require.NoError(t, runInit(&out, dir))

	got, err := os.ReadFile(filepath.Join(honeycombDir, "pipeline.toml"))
	require.NoError(t, err)
	want, err := defaults.FS.ReadFile("pipeline.toml")
	require.NoError(t, err)
	assert.Equal(t, want, got, "--force should replace the sentinel with the embedded default")
}

// TestRunInit_ForceRemovesStaleFiles proves --force wipes files left over from
// previous scaffolds — obsolete prompts, renamed config, sibling files — so
// the on-disk directory matches the currently embedded defaults exactly. This
// guards the advertised "Overwrite an existing .honeycomb/ directory"
// semantic against regressions that only rewrite known paths.
func TestRunInit_ForceRemovesStaleFiles(t *testing.T) {
	resetInitFlags(t)
	dir := t.TempDir()

	honeycombDir := filepath.Join(dir, ".honeycomb")
	promptsDir := filepath.Join(honeycombDir, "prompts")
	require.NoError(t, os.MkdirAll(promptsDir, 0o755))

	// Pre-seed with files that are not part of the current embedded defaults.
	// These stand in for prompts that were renamed or removed upstream, and
	// for unrelated files the user dropped into .honeycomb/.
	obsoletePrompt := filepath.Join(promptsDir, "obsolete-stage.md")
	staleRootFile := filepath.Join(honeycombDir, "legacy.toml")
	staleNested := filepath.Join(honeycombDir, "vendor-junk", "cruft.txt")
	require.NoError(t, os.WriteFile(obsoletePrompt, []byte("# obsolete prompt\n"), 0o644))
	require.NoError(t, os.WriteFile(staleRootFile, []byte("# legacy config\n"), 0o644))
	require.NoError(t, os.MkdirAll(filepath.Dir(staleNested), 0o755))
	require.NoError(t, os.WriteFile(staleNested, []byte("cruft"), 0o644))

	initForce = true

	var out bytes.Buffer
	require.NoError(t, runInit(&out, dir))

	// Every stale artifact must be gone — the directory should look like a
	// fresh scaffold, not a merge of old and new.
	for _, p := range []string{obsoletePrompt, staleRootFile, staleNested} {
		_, err := os.Stat(p)
		assert.Truef(t, os.IsNotExist(err), "stale artifact %s should have been removed (err=%v)", p, err)
	}

	// The nested junk directory itself should also be gone.
	_, err := os.Stat(filepath.Join(honeycombDir, "vendor-junk"))
	assert.True(t, os.IsNotExist(err), "stale nested directory should have been removed (err=%v)", err)

	// Sanity: the freshly embedded defaults are present.
	_, err = os.Stat(filepath.Join(honeycombDir, "pipeline.toml"))
	assert.NoError(t, err, "pipeline.toml should exist after --force")

	// And on-disk prompts match the embedded set exactly — no extras, no missing.
	embeddedPrompts, err := defaults.FS.ReadDir("prompts")
	require.NoError(t, err)
	wantNames := make(map[string]struct{}, len(embeddedPrompts))
	for _, e := range embeddedPrompts {
		if !e.IsDir() {
			wantNames[e.Name()] = struct{}{}
		}
	}
	diskEntries, err := os.ReadDir(promptsDir)
	require.NoError(t, err)
	gotNames := make(map[string]struct{}, len(diskEntries))
	for _, e := range diskEntries {
		gotNames[e.Name()] = struct{}{}
	}
	assert.Equal(t, wantNames, gotNames, "prompts/ on disk should match embedded set exactly after --force")
}

func TestRunInit_PipelineOnly(t *testing.T) {
	resetInitFlags(t)
	dir := t.TempDir()

	initPipelineOnly = true

	var out bytes.Buffer
	require.NoError(t, runInit(&out, dir))

	// pipeline.toml present.
	_, err := os.Stat(filepath.Join(dir, ".honeycomb", "pipeline.toml"))
	assert.NoError(t, err, "pipeline.toml should be written with --pipeline-only")

	// prompts/ should not exist.
	_, err = os.Stat(filepath.Join(dir, ".honeycomb", "prompts"))
	assert.True(t, os.IsNotExist(err), "prompts/ should be skipped with --pipeline-only (got err=%v)", err)
}

func TestRunInit_PromptsOnly(t *testing.T) {
	resetInitFlags(t)
	dir := t.TempDir()

	initPromptsOnly = true

	var out bytes.Buffer
	require.NoError(t, runInit(&out, dir))

	// pipeline.toml should not exist.
	_, err := os.Stat(filepath.Join(dir, ".honeycomb", "pipeline.toml"))
	assert.True(t, os.IsNotExist(err), "pipeline.toml should be skipped with --prompts-only (got err=%v)", err)

	// prompts/ directory should contain at least one .md file.
	entries, err := os.ReadDir(filepath.Join(dir, ".honeycomb", "prompts"))
	require.NoError(t, err)
	assert.NotEmpty(t, entries, "prompts/ should contain the embedded defaults")
}

func TestRunInit_MutuallyExclusiveFlags(t *testing.T) {
	resetInitFlags(t)
	dir := t.TempDir()

	initPipelineOnly = true
	initPromptsOnly = true

	var out bytes.Buffer
	err := runInit(&out, dir)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mutually exclusive")

	// Nothing should have been created.
	_, err = os.Stat(filepath.Join(dir, ".honeycomb"))
	assert.True(t, os.IsNotExist(err), ".honeycomb/ should not be created on flag conflict (got err=%v)", err)
}

// TestRunInit_PipelineOnlyForce_PreservesPrompts verifies the scoped --force
// path: --pipeline-only --force on an existing tree must wipe sibling files
// (so a renamed/removed top-level default disappears) while preserving the
// prompts/ subdirectory the user may have customized outside this run's scope.
func TestRunInit_PipelineOnlyForce_PreservesPrompts(t *testing.T) {
	resetInitFlags(t)
	dir := t.TempDir()

	honeycombDir := filepath.Join(dir, ".honeycomb")
	promptsDir := filepath.Join(honeycombDir, "prompts")
	require.NoError(t, os.MkdirAll(promptsDir, 0o755))

	// Seed: a user-customized prompt (should survive) and a stale top-level
	// sibling file (should be removed).
	customPrompt := filepath.Join(promptsDir, "refine.md")
	staleSibling := filepath.Join(honeycombDir, "user-config.toml")
	customBody := []byte("# user-customized refine prompt\n")
	require.NoError(t, os.WriteFile(customPrompt, customBody, 0o644))
	require.NoError(t, os.WriteFile(staleSibling, []byte("user stuff\n"), 0o644))

	initForce = true
	initPipelineOnly = true

	var out bytes.Buffer
	require.NoError(t, runInit(&out, dir))

	// pipeline.toml rewritten from embedded defaults.
	_, err := os.Stat(filepath.Join(honeycombDir, "pipeline.toml"))
	assert.NoError(t, err, "pipeline.toml should exist after --pipeline-only --force")

	// Stale sibling file removed.
	_, err = os.Stat(staleSibling)
	assert.True(t, os.IsNotExist(err), "stale top-level sibling file should be removed by --pipeline-only --force")

	// User's customized prompt preserved — the whole point of --pipeline-only.
	gotBody, err := os.ReadFile(customPrompt)
	require.NoError(t, err, "user-customized prompt must survive --pipeline-only --force")
	assert.Equal(t, customBody, gotBody, "prompts/ content must not be touched by --pipeline-only --force")
}

// TestRunInit_PromptsOnlyForce_PreservesPipeline mirrors the above for the
// inverse scope: --prompts-only --force must wipe and re-seed prompts/ while
// leaving a user-edited pipeline.toml untouched.
func TestRunInit_PromptsOnlyForce_PreservesPipeline(t *testing.T) {
	resetInitFlags(t)
	dir := t.TempDir()

	honeycombDir := filepath.Join(dir, ".honeycomb")
	promptsDir := filepath.Join(honeycombDir, "prompts")
	require.NoError(t, os.MkdirAll(promptsDir, 0o755))

	// Seed: user-edited pipeline.toml (must survive) and an obsolete prompt
	// (should be removed so renamed defaults don't linger).
	userPipeline := filepath.Join(honeycombDir, "pipeline.toml")
	obsoletePrompt := filepath.Join(promptsDir, "obsolete-stage.md")
	userPipelineBody := []byte("# user-edited pipeline config\n")
	require.NoError(t, os.WriteFile(userPipeline, userPipelineBody, 0o644))
	require.NoError(t, os.WriteFile(obsoletePrompt, []byte("# obsolete\n"), 0o644))

	initForce = true
	initPromptsOnly = true

	var out bytes.Buffer
	require.NoError(t, runInit(&out, dir))

	// User's pipeline.toml preserved.
	gotBody, err := os.ReadFile(userPipeline)
	require.NoError(t, err, "user-edited pipeline.toml must survive --prompts-only --force")
	assert.Equal(t, userPipelineBody, gotBody, "pipeline.toml must not be touched by --prompts-only --force")

	// Obsolete prompt removed and on-disk prompts now match the embedded set.
	_, err = os.Stat(obsoletePrompt)
	assert.True(t, os.IsNotExist(err), "obsolete prompt should be removed by --prompts-only --force")

	diskEntries, err := os.ReadDir(promptsDir)
	require.NoError(t, err)
	diskNames := make(map[string]struct{}, len(diskEntries))
	for _, e := range diskEntries {
		diskNames[e.Name()] = struct{}{}
	}
	embeddedPrompts, err := defaults.FS.ReadDir("prompts")
	require.NoError(t, err)
	wantNames := make(map[string]struct{}, len(embeddedPrompts))
	for _, e := range embeddedPrompts {
		if !e.IsDir() {
			wantNames[e.Name()] = struct{}{}
		}
	}
	assert.Equal(t, wantNames, diskNames, "prompts/ should match embedded defaults exactly after --prompts-only --force")
}

// TestRunInit_ForceRecoversFromNonDirectoryPath covers the edge case where
// .honeycomb exists but is a regular file (e.g. the user typoed it into a
// non-directory entry). Without --force the command still refuses; with
// --force we RemoveAll the path and rebuild it as a directory instead of
// falling into removeForRewrite's scoped branches (which would ENOTDIR).
func TestRunInit_ForceRecoversFromNonDirectoryPath(t *testing.T) {
	resetInitFlags(t)
	dir := t.TempDir()

	// Drop a regular FILE at .honeycomb rather than a directory.
	bogus := filepath.Join(dir, ".honeycomb")
	require.NoError(t, os.WriteFile(bogus, []byte("oops\n"), 0o644))

	initForce = true
	initPipelineOnly = true

	var out bytes.Buffer
	require.NoError(t, runInit(&out, dir),
		"--force must recover from a non-directory .honeycomb path by removing it and rebuilding")

	// After init, .honeycomb should be a directory with pipeline.toml written.
	info, err := os.Stat(bogus)
	require.NoError(t, err)
	assert.True(t, info.IsDir(), ".honeycomb should now be a directory")
	_, err = os.Stat(filepath.Join(bogus, "pipeline.toml"))
	assert.NoError(t, err, "pipeline.toml should exist after recovery")
}

// TestRunInit_NextStepsOmitsSkippedScope verifies that the post-init guidance
// doesn't tell the user to edit prompts/*.md under --pipeline-only or to edit
// pipeline.toml under --prompts-only. Each flag should only enumerate the
// scope that was actually written.
func TestRunInit_NextStepsOmitsSkippedScope(t *testing.T) {
	t.Run("pipeline-only skips prompts guidance", func(t *testing.T) {
		resetInitFlags(t)
		dir := t.TempDir()
		initPipelineOnly = true

		var out bytes.Buffer
		require.NoError(t, runInit(&out, dir))

		text := out.String()
		assert.Contains(t, text, "pipeline.toml",
			"next-steps should mention pipeline.toml when it was written")
		assert.NotContains(t, text, "prompts/*.md",
			"next-steps must not tell the user to edit prompts/ under --pipeline-only")
	})
	t.Run("prompts-only skips pipeline guidance", func(t *testing.T) {
		resetInitFlags(t)
		dir := t.TempDir()
		initPromptsOnly = true

		var out bytes.Buffer
		require.NoError(t, runInit(&out, dir))

		text := out.String()
		assert.Contains(t, text, "prompts/*.md",
			"next-steps should mention prompts/*.md when they were written")
		assert.NotContains(t, text, "pipeline.toml",
			"next-steps must not tell the user to review pipeline.toml under --prompts-only")
	})
	t.Run("default scaffold lists both", func(t *testing.T) {
		resetInitFlags(t)
		dir := t.TempDir()

		var out bytes.Buffer
		require.NoError(t, runInit(&out, dir))

		text := out.String()
		assert.Contains(t, text, "pipeline.toml", "default scaffold should mention pipeline.toml")
		assert.Contains(t, text, "prompts/*.md", "default scaffold should mention prompts/*.md")
	})
}
