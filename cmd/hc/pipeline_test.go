package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/firebase/genkit/go/genkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/knowledge"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/ticket/beads"
	"github.com/theappiary/honeycomb/internal/ticket/github"
	"github.com/theappiary/honeycomb/internal/worktree"
)

// TestPipelineNewsgroups_IncludesVerboseForOptedInStages is the regression
// cover for the review finding that verbose posts were failing on a real
// leafnode substrate because their newsgroups were never registered via
// EnsureNewsgroups. Leafnode refuses POSTs to unprovisioned groups, so every
// newsgroup the agent may post to must appear in the output of this helper.
func TestPipelineNewsgroups_IncludesVerboseForOptedInStages(t *testing.T) {
	stages := []protocol.Stage{
		protocol.StageRefine,
		protocol.StageAnalyze,
		protocol.StageImplement,
	}

	// Only analyze opts into verbose capture. The function must emit a
	// verbose newsgroup for that stage and no others.
	verboseFor := func(s protocol.Stage) bool {
		return s == protocol.StageAnalyze
	}

	got := pipelineNewsgroups("testrepo", stages, verboseFor)

	want := []string{
		"honeycomb.testrepo.pipeline.refine",
		"honeycomb.testrepo.pipeline.analyze",
		"honeycomb.testrepo.pipeline.verbose.analyze",
		"honeycomb.testrepo.pipeline.implement",
		"honeycomb.testrepo.knowledge",
		"honeycomb.testrepo.control",
		"honeycomb.testrepo.pipeline.cleanup",
	}
	assert.Equal(t, want, got,
		"verbose newsgroups must be registered for opted-in stages so leafnode accepts POSTs")
}

// TestPipelineNewsgroups_AllVerbose covers the capture.verbose=true pipeline
// default: every stage gets a verbose newsgroup in addition to its primary.
func TestPipelineNewsgroups_AllVerbose(t *testing.T) {
	stages := []protocol.Stage{protocol.StageRefine, protocol.StageReview}
	verboseFor := func(protocol.Stage) bool { return true }

	got := pipelineNewsgroups("repo", stages, verboseFor)

	want := []string{
		"honeycomb.repo.pipeline.refine",
		"honeycomb.repo.pipeline.verbose.refine",
		"honeycomb.repo.pipeline.review",
		"honeycomb.repo.pipeline.verbose.review",
		"honeycomb.repo.knowledge",
		"honeycomb.repo.control",
		"honeycomb.repo.pipeline.cleanup",
	}
	assert.Equal(t, want, got)
}

// TestPipelineNewsgroups_NoVerbose covers the default pipeline where no
// stage opts into verbose capture — no verbose newsgroups should be
// registered, matching the pre-feature behaviour.
func TestPipelineNewsgroups_NoVerbose(t *testing.T) {
	stages := []protocol.Stage{protocol.StageRefine, protocol.StageAnalyze}
	verboseFor := func(protocol.Stage) bool { return false }

	got := pipelineNewsgroups("repo", stages, verboseFor)

	want := []string{
		"honeycomb.repo.pipeline.refine",
		"honeycomb.repo.pipeline.analyze",
		"honeycomb.repo.knowledge",
		"honeycomb.repo.control",
		"honeycomb.repo.pipeline.cleanup",
	}
	assert.Equal(t, want, got)
	for _, g := range got {
		assert.NotContains(t, g, "pipeline.verbose.",
			"no verbose newsgroup should be registered when no stage opts in")
	}
}

// TestPipelineNewsgroups_NilVerboseFunc guards against a nil callback
// crashing the setup path. A nil verboseFor is treated as "no stage opts in".
func TestPipelineNewsgroups_NilVerboseFunc(t *testing.T) {
	stages := []protocol.Stage{protocol.StageRefine}

	got := pipelineNewsgroups("repo", stages, nil)

	want := []string{
		"honeycomb.repo.pipeline.refine",
		"honeycomb.repo.knowledge",
		"honeycomb.repo.control",
		"honeycomb.repo.pipeline.cleanup",
	}
	assert.Equal(t, want, got)
}

// TestPipelineNewsgroups_IncludesCleanupGroup is the dedicated regression cover
// for the review finding that the post-merge cleanup observability newsgroup
// was never provisioned. The MergeCleanupAgent posts one article per cleanup
// phase to honeycomb.<repo>.pipeline.cleanup; leafnode rejects POSTs to
// unprovisioned groups, so a missing entry here produces silent failure on
// every cleanup-report POST against a real substrate.
//
// The expected name is computed via protocol.Newsgroup(repo, StageCleanup) —
// the same call the agent uses internally — so this test also pins the
// invariant that the bootstrap path and the agent path agree on the name.
func TestPipelineNewsgroups_IncludesCleanupGroup(t *testing.T) {
	stages := []protocol.Stage{protocol.StageRefine, protocol.StageImplement}
	verboseFor := func(protocol.Stage) bool { return false }

	got := pipelineNewsgroups("repo", stages, verboseFor)

	wantCleanup := protocol.Newsgroup("repo", protocol.StageCleanup)
	assert.Contains(t, got, wantCleanup,
		"cleanup newsgroup must be provisioned so MergeCleanupAgent's per-phase POSTs land")
	assert.Equal(t, "honeycomb.repo.pipeline.cleanup", wantCleanup,
		"cleanup newsgroup format must match the agent's emitted Newsgroups header")
}

// TestBuildPRPoller_NoopStore_DisablesPoller covers the short-circuit
// that protects against running the PR poller when no RunStore is
// configured — without persistence the poller would re-announce every
// historical comment on every cold start. Regression guard for the
// hc-4ni.1 production-wiring review finding: the poller must NEVER be
// wired when Dolt is unavailable, otherwise the fallback path produces
// a noisy event stream instead of a silent skip.
func TestBuildPRPoller_NoopStore_DisablesPoller(t *testing.T) {
	poller, repo := buildPRPoller(context.Background(), &config.Config{}, &broker.NoopRunStore{}, func(broker.BrokerEvent) {})
	assert.Nil(t, poller, "NoopRunStore must produce no poller")
	assert.Empty(t, repo, "no repo should be reported when polling is disabled")
}

// TestBuildPRPoller_NilStore_DisablesPoller mirrors the NoopRunStore
// guard for the explicit-nil case. The production code path never
// passes nil today (config cascade always returns at minimum a noop
// store), but a future refactor that drops the noop middleman must
// still fail safely.
func TestBuildPRPoller_NilStore_DisablesPoller(t *testing.T) {
	poller, repo := buildPRPoller(context.Background(), &config.Config{}, nil, func(broker.BrokerEvent) {})
	assert.Nil(t, poller)
	assert.Empty(t, repo)
}

// fakeFetcher for Phase 3 pipeline tests — satisfies broker.NNTPFetcher
// with zero-value responses. buildPRAutoOpener only consults it via
// NewPRAutoOpener's nil-check, so behaviour is irrelevant.
type pipelineFakeFetcher struct{}

func (pipelineFakeFetcher) Fetch(context.Context, string) (protocol.Article, error) {
	return protocol.Article{}, nil
}
func (pipelineFakeFetcher) FetchRecentKnowledge(context.Context, string, int, []string) ([]protocol.Article, error) {
	return nil, nil
}

// TestBuildPRAutoOpener_NoopStore_Disabled is the same defence-in-depth
// guard as TestBuildPRPoller_NoopStore: without persistence, the opener
// has no StageHistory to pull article Message-IDs from, so the whole
// feature must silently skip rather than degrade to empty-body PRs.
func TestBuildPRAutoOpener_NoopStore_Disabled(t *testing.T) {
	opener, observer, repo := buildPRAutoOpener(
		context.Background(),
		&config.Config{},
		&broker.NoopRunStore{},
		pipelineFakeFetcher{},
		nil, // ticketFetcher: optional, nil is fine for guard tests
		worktree.NewManager(t.TempDir()),
		func(broker.BrokerEvent) {},
		"testrepo",
	)
	assert.Nil(t, opener, "NoopRunStore must disable the auto-opener")
	assert.Nil(t, observer, "observer must be nil when opener is disabled")
	assert.Empty(t, repo)
}

// TestBuildPRAutoOpener_NilStore_Disabled mirrors the guard for the
// nil case. As with the poller, nothing in production passes nil, but
// the helper must still fail safely.
func TestBuildPRAutoOpener_NilStore_Disabled(t *testing.T) {
	opener, observer, repo := buildPRAutoOpener(
		context.Background(),
		&config.Config{},
		nil,
		pipelineFakeFetcher{},
		nil, // ticketFetcher: optional, nil is fine for guard tests
		worktree.NewManager(t.TempDir()),
		func(broker.BrokerEvent) {},
		"testrepo",
	)
	assert.Nil(t, opener)
	assert.Nil(t, observer)
	assert.Empty(t, repo)
}

// TestBuildPRAutoOpener_NilFetcher_Disabled — without a fetcher the
// opener cannot read implement/review article bodies, so the feature
// would degrade to the minimal-body fallback on every run. Skipping
// the whole feature is the right choice when the fetcher is missing.
func TestBuildPRAutoOpener_NilFetcher_Disabled(t *testing.T) {
	// Use a fakeRunStore from the broker package. We can't reach it
	// from cmd/hc — instead construct a minimal inline store that is
	// NOT a NoopRunStore so the earlier guard doesn't fire.
	opener, observer, repo := buildPRAutoOpener(
		context.Background(),
		&config.Config{},
		&nonNoopStore{},
		nil, // nil fetcher
		nil, // ticketFetcher: optional, nil is fine for guard tests
		worktree.NewManager(t.TempDir()),
		func(broker.BrokerEvent) {},
		"testrepo",
	)
	assert.Nil(t, opener)
	assert.Nil(t, observer)
	assert.Empty(t, repo)
}

// TestBuildPRAutoOpener_NilWtMgr_Disabled ensures a missing worktree
// manager also disables the feature — without a Push method there's
// nothing to push the branch up with.
func TestBuildPRAutoOpener_NilWtMgr_Disabled(t *testing.T) {
	opener, observer, repo := buildPRAutoOpener(
		context.Background(),
		&config.Config{},
		&nonNoopStore{},
		pipelineFakeFetcher{},
		nil, // ticketFetcher: optional, nil is fine for guard tests
		nil, // nil wtMgr
		func(broker.BrokerEvent) {},
		"testrepo",
	)
	assert.Nil(t, opener)
	assert.Nil(t, observer)
	assert.Empty(t, repo)
}

// TestPRAutoOpenerGuards_SatisfiedByConcreteTypes pins the interface
// contracts the PRAutoOpener consumes. Each assignment is a runtime
// interface-satisfaction check — a future refactor that removes Push
// from *worktree.Manager or CreatePR from *github.Client would fail
// to compile this test, reinforcing the `var _ ...` compile-time
// guards in pipeline.go so a tooling edit that stripped those
// wouldn't silently land.
func TestPRAutoOpenerGuards_SatisfiedByConcreteTypes(t *testing.T) {
	var _ broker.PRAutoOpenerGitClient = worktree.NewManager(t.TempDir())
	var _ broker.PRAutoOpenerGithubClient = github.NewClient("owner/repo")
}

// nonNoopStore is a minimal non-Noop broker.RunStore so the
// NoopRunStore guard in buildPRAutoOpener does not short-circuit when
// we actually want to test the later guards (nil fetcher, nil wtMgr).
// Embedding NoopRunStore gives us every method without reimplementing
// the RunStore surface; the assertion target is the concrete type
// (*broker.NoopRunStore), so a distinct wrapper type defeats the check
// even though the behaviour is identical.
type nonNoopStore struct{ broker.NoopRunStore }

// TestBuildPRCommentsAgent_NoopStore_Disabled — mirrors the
// AutoOpener guard. Without persistence, the loop guard has nowhere
// to store iteration counters, so re-runs would retrigger indefinitely.
func TestBuildPRCommentsAgent_NoopStore_Disabled(t *testing.T) {
	agent, observer, repo := buildPRCommentsAgent(
		context.Background(),
		&config.Config{},
		&broker.NoopRunStore{},
		pipelineFakeFetcher{},
		worktree.NewManager(t.TempDir()),
		"testrepo",
		nil,
		nil,
		nil, // tickets: optional, nil is fine for guard tests
		func(broker.BrokerEvent) {},
	)
	assert.Nil(t, agent, "NoopRunStore must disable the comments agent")
	assert.Nil(t, observer)
	assert.Empty(t, repo)
}

func TestBuildPRCommentsAgent_NilStore_Disabled(t *testing.T) {
	agent, observer, repo := buildPRCommentsAgent(
		context.Background(),
		&config.Config{},
		nil,
		pipelineFakeFetcher{},
		worktree.NewManager(t.TempDir()),
		"testrepo",
		nil,
		nil,
		nil, // tickets: optional, nil is fine for guard tests
		func(broker.BrokerEvent) {},
	)
	assert.Nil(t, agent)
	assert.Nil(t, observer)
	assert.Empty(t, repo)
}

func TestBuildPRCommentsAgent_NilFetcher_Disabled(t *testing.T) {
	agent, observer, repo := buildPRCommentsAgent(
		context.Background(),
		&config.Config{},
		&nonNoopStore{},
		nil,
		worktree.NewManager(t.TempDir()),
		"testrepo",
		nil,
		nil,
		nil, // tickets: optional, nil is fine for guard tests
		func(broker.BrokerEvent) {},
	)
	assert.Nil(t, agent)
	assert.Nil(t, observer)
	assert.Empty(t, repo)
}

func TestBuildPRCommentsAgent_NilWtMgr_Disabled(t *testing.T) {
	agent, observer, repo := buildPRCommentsAgent(
		context.Background(),
		&config.Config{},
		&nonNoopStore{},
		pipelineFakeFetcher{},
		nil,
		"testrepo",
		nil,
		nil,
		nil, // tickets: optional, nil is fine for guard tests
		func(broker.BrokerEvent) {},
	)
	assert.Nil(t, agent)
	assert.Nil(t, observer)
	assert.Empty(t, repo)
}

// TestBuildPRCommentsAgent_NilTickets_Disabled covers the new
// fail-open guard: when pickTicketBackend returns nil because the
// configured backend's prerequisites aren't met (binary missing on
// PATH, etc.), the comments agent must skip itself rather than
// loop forever on follow-up ticket creation.
func TestBuildPRCommentsAgent_NilTickets_Disabled(t *testing.T) {
	agent, observer, repo := buildPRCommentsAgent(
		context.Background(),
		&config.Config{},
		&nonNoopStore{},
		pipelineFakeFetcher{},
		worktree.NewManager(t.TempDir()),
		"testrepo",
		nil,
		nil,
		nil, // tickets nil — the explicit case under test
		func(broker.BrokerEvent) {},
	)
	assert.Nil(t, agent, "nil ticket creator must disable the comments agent")
	assert.Nil(t, observer)
	assert.Empty(t, repo)
}

// TestBuildPRCheckFixAgent_NoopStore_Disabled mirrors the same guard
// the comments-agent builder enforces: without persistence the
// PRState.CheckFixIterations counter has nowhere to live, so a
// perpetually-broken CI step would re-trigger the agent on every
// poller tick.
func TestBuildPRCheckFixAgent_NoopStore_Disabled(t *testing.T) {
	agent, observer, repo := buildPRCheckFixAgent(
		context.Background(),
		&config.Config{},
		&broker.NoopRunStore{},
		worktree.NewManager(t.TempDir()),
		"testrepo",
		&broker.DeferTriager{},
		nil,
		nil, // tickets: optional, nil is fine for guard tests
		func(broker.BrokerEvent) {},
	)
	assert.Nil(t, agent, "NoopRunStore must disable the check-fix agent")
	assert.Nil(t, observer)
	assert.Empty(t, repo)
}

// TestBuildPRCheckFixAgent_NilWtMgr_Disabled covers the remaining
// guard. The agent runs SubagentCodeFixer against the worktree, so
// no manager → no agent.
func TestBuildPRCheckFixAgent_NilWtMgr_Disabled(t *testing.T) {
	agent, observer, repo := buildPRCheckFixAgent(
		context.Background(),
		&config.Config{},
		&nonNoopStore{},
		nil,
		"testrepo",
		&broker.DeferTriager{},
		nil,
		nil, // tickets: optional, nil is fine for guard tests
		func(broker.BrokerEvent) {},
	)
	assert.Nil(t, agent, "nil worktree manager must disable the check-fix agent")
	assert.Nil(t, observer)
	assert.Empty(t, repo)
}

// TestBuildPRCheckFixAgent_NilTickets_Disabled covers the new
// fail-open guard: when pickTicketBackend returns nil (binary
// missing on PATH, repo undetectable for github, etc.), the
// check-fix agent must skip itself rather than loop forever
// trying to file follow-up tickets via a missing backend.
//
// This replaces the previous TestBuildPRCheckFixAgent_BdMissing_Disabled,
// which probed PATH for `bd`; backend selection now happens upstream
// in pickTicketBackend so the agent builder just checks tickets ==
// nil regardless of which backend was configured.
func TestBuildPRCheckFixAgent_NilTickets_Disabled(t *testing.T) {
	agent, observer, repo := buildPRCheckFixAgent(
		context.Background(),
		&config.Config{},
		&nonNoopStore{},
		worktree.NewManager(t.TempDir()),
		"testrepo",
		&broker.DeferTriager{},
		nil,
		nil, // tickets nil — the explicit case under test
		func(broker.BrokerEvent) {},
	)
	assert.Nil(t, agent, "nil ticket creator must disable the check-fix agent")
	assert.Nil(t, observer)
	assert.Empty(t, repo)
}

// TestPRCheckFixAgentGuards_SatisfiedByConcreteTypes pins the
// FailedJobLogsFetcher consumer-side interface to the production
// *github.Client so a signature drift surfaces at compile time
// here rather than at runtime in pipeline boot. Also pins the
// AdaptedCheckFixTriager → CheckFixTriager assignment so a future
// change to the interface (e.g. an extra method) breaks the wiring
// at compile time, where it's cheap to fix, rather than silently
// at runtime when the agent first sees a CI failure.
func TestPRCheckFixAgentGuards_SatisfiedByConcreteTypes(t *testing.T) {
	var _ broker.FailedJobLogsFetcher = github.NewClient("owner/repo")
	var _ broker.CodeFixer = (*broker.SubagentCodeFixer)(nil)
	var _ broker.CheckFixTriager = broker.DeferCheckFixTriager{}
	var _ broker.CheckFixTriager = (*broker.AdaptedCheckFixTriager)(nil)
}

// TestBuildClaudeFixPrompt_ScopesByPathAndLine pins the prompt
// composition that focuses the subagent on the comment's edit site.
// When both a path and a positive line number are supplied, the
// prompt MUST name them so the subagent doesn't have to grep the
// repo to find where to apply the fix. Path-only and bare prompts
// fall back to softer phrasings.
func TestBuildClaudeFixPrompt_ScopesByPathAndLine(t *testing.T) {
	cases := []struct {
		name string
		args broker.CodeFixRunnerArgs
		want string
	}{
		{
			name: "path and line",
			args: broker.CodeFixRunnerArgs{Fixes: []broker.FixContext{{
				FixPrompt: "Rename Foo to Bar", CommentPath: "pkg/foo.go", CommentLine: 42,
			}}},
			want: "Fix the issue in pkg/foo.go at line 42: Rename Foo to Bar",
		},
		{
			name: "path without line",
			args: broker.CodeFixRunnerArgs{Fixes: []broker.FixContext{{
				FixPrompt: "Inline this helper", CommentPath: "pkg/foo.go",
			}}},
			want: "Fix the issue in pkg/foo.go: Inline this helper",
		},
		{
			name: "path with zero line falls back to path-only",
			args: broker.CodeFixRunnerArgs{Fixes: []broker.FixContext{{
				FixPrompt: "Inline this helper", CommentPath: "pkg/foo.go", CommentLine: 0,
			}}},
			want: "Fix the issue in pkg/foo.go: Inline this helper",
		},
		{
			name: "no path returns the prompt verbatim",
			args: broker.CodeFixRunnerArgs{Fixes: []broker.FixContext{{
				FixPrompt: "  Add a regression test  ",
			}}},
			want: "Add a regression test",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, buildClaudeFixPrompt(tc.args))
		})
	}
}

// TestRequireCleanWorktree_CleanRepo verifies that the invariant
// check returns nil when the target directory is a git checkout with
// no pending changes. Spins up a real temporary git repo with one
// committed file so the test exercises the actual `git status
// --porcelain` codepath.
func TestRequireCleanWorktree_CleanRepo(t *testing.T) {
	dir := newGitRepoForTest(t)
	require.NoError(t, requireCleanWorktree(context.Background(), dir),
		"a freshly committed worktree must satisfy the clean-worktree invariant")
}

// TestRequireCleanWorktree_DirtyRepo is the primary safety guard for
// claudeCodeFixRunner: SubagentCodeFixer's blind `git add -A` would
// sweep any pre-existing dirty state into the auto-commit, so the
// runner refuses to invoke the subagent when the worktree isn't
// clean. The error must mention the directory so operators can tell
// which worktree triggered the abort.
func TestRequireCleanWorktree_DirtyRepo(t *testing.T) {
	dir := newGitRepoForTest(t)
	// Modify the tracked file so `git status --porcelain` reports it.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tracked.txt"), []byte("dirty content\n"), 0o644))

	err := requireCleanWorktree(context.Background(), dir)
	require.Error(t, err, "a dirty worktree must fail the invariant check")
	assert.Contains(t, err.Error(), "uncommitted changes",
		"error must name the failure mode so operators recognise it in logs")
	assert.Contains(t, err.Error(), dir,
		"error must include the worktree path so the right repo is identified")
}

// TestRequireCleanWorktree_MissingDirectory covers the error path
// when args.Dir does not exist. We get here when the broker hands
// the runner a stale worktree path — better to fail loudly than to
// silently succeed and skip the subagent.
func TestRequireCleanWorktree_MissingDirectory(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	err := requireCleanWorktree(context.Background(), missing)
	require.Error(t, err, "git status against a missing directory must surface as an error")
	assert.Contains(t, err.Error(), "git status",
		"error must name the failed command so the diagnostic is unambiguous")
}

// TestSummarizePorcelain_BoundsVeryDirtyOutput is the regression
// cover for the log-payload bound: a worktree with many pending
// entries must produce a small, fixed-size error string with a count,
// not a body that grows with the dirty set. Guards the memory /
// log-sink pressure Copilot called out on PR #129.
//
// The body fits inside the TailWriter's 4 KiB ring (100 entries × ~16
// bytes), so this exercises the not-truncated branch where the
// historical "showing first N" wording is preserved.
func TestSummarizePorcelain_BoundsVeryDirtyOutput(t *testing.T) {
	var b strings.Builder
	const n = 100
	for i := range n {
		fmt.Fprintf(&b, " M file-%03d.txt\n", i)
	}

	// Not truncated: writer captured every byte; totalLines matches
	// the full count.
	summary := summarizePorcelain([]byte(b.String()), n, false)

	assert.Contains(t, summary, "100 entries",
		"summary must name the total count so operators see scale even after truncation")
	assert.Contains(t, summary, "showing first 20",
		"summary must disclose the truncation ceiling so the body isn't misread as exhaustive")
	assert.Contains(t, summary, "80 more",
		"summary must name the hidden-entry count so nothing is silently dropped")
	assert.NotContains(t, summary, "file-050.txt",
		"entries past the 20-line ceiling must not appear in the summary body")
}

// TestSummarizePorcelain_SmallOutputNotTruncated verifies the bound
// is a ceiling, not a floor: a short dirty list flows through
// verbatim (with a count) so no context is lost in common cases.
func TestSummarizePorcelain_SmallOutputNotTruncated(t *testing.T) {
	body := " M a.txt\n M b.txt\n"
	summary := summarizePorcelain([]byte(body), 2, false)
	assert.Contains(t, summary, "2 entries",
		"short dirty lists still include the count for consistency")
	assert.Contains(t, summary, "a.txt")
	assert.Contains(t, summary, "b.txt")
	assert.NotContains(t, summary, "showing",
		"no display qualifier when the full body fits under the ceiling")
}

// TestSummarizePorcelain_TruncatedTailReportsFromTail covers the new
// branch the TailWriter integration introduced: when the writer
// evicted bytes, the visible lines are the leading portion of the
// retained tail (i.e. somewhere in the middle of git's enumeration),
// NOT the first lines of the original output. The wording must shift
// to "from tail" so operators don't misread the snippet as the start
// of the dirty list. The total count must still come from the
// writer's full-payload TotalLines counter so the "X more" arithmetic
// is honest about scale.
func TestSummarizePorcelain_TruncatedTailReportsFromTail(t *testing.T) {
	// Simulate the writer state for a payload of 5000 lines where
	// only the trailing 5 made it into the ring. Each tail line is
	// distinguishable so the test can assert on what's visible.
	tail := []byte(" M file-4995.txt\n M file-4996.txt\n M file-4997.txt\n M file-4998.txt\n M file-4999.txt\n")
	summary := summarizePorcelain(tail, 5000, true)

	assert.Contains(t, summary, "5000 entries",
		"total count must reflect the writer's TotalLines, not just the tail's line count")
	assert.Contains(t, summary, "showing from tail 5",
		"truncated branch must use the from-tail wording so operators don't misread the snippet as the start of git's enumeration")
	assert.Contains(t, summary, "4995 more",
		"hidden-count arithmetic must stay accurate (totalLines - visible)")
	assert.Contains(t, summary, "file-4999.txt",
		"the trailing entries the writer retained must appear in the body")
	assert.NotContains(t, summary, "file-0001.txt",
		"entries the writer evicted must not appear in the summary")
}

// TestSummarizePorcelain_EmptyTailDefensiveFallback covers the
// defensive empty-tail branch. requireCleanWorktree guards against
// invoking summarizePorcelain on a clean worktree, but if every
// byte of the porcelain output were somehow evicted (extremely
// long lines, undersized ring), the function must still return a
// well-formed string rather than panic on an out-of-range slice.
func TestSummarizePorcelain_EmptyTailDefensiveFallback(t *testing.T) {
	summary := summarizePorcelain(nil, 42, true)
	assert.Equal(t, "(42 entries)", summary,
		"empty tail must fall back to the bare entry count so the error string is still well-formed")
}

// TestClaudeCodeFixRunner_DirtyWorktreeAborts is the end-to-end
// regression cover for the clean-worktree invariant: even when the
// stub claude exec would succeed, the runner MUST abort before
// invoking the subagent if the worktree is dirty. Otherwise
// SubagentCodeFixer would commit unrelated edits under the PR
// reply's name.
func TestClaudeCodeFixRunner_DirtyWorktreeAborts(t *testing.T) {
	dir := newGitRepoForTest(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tracked.txt"), []byte("dirty\n"), 0o644))

	// Stub the exec layer to record whether the subagent was reached.
	var invoked bool
	withClaudeExecStub(t, func(context.Context, string, string) error {
		invoked = true
		return nil
	})

	err := claudeCodeFixRunner(context.Background(), broker.CodeFixRunnerArgs{
		Dir:   dir,
		Fixes: []broker.FixContext{{FixPrompt: "fix it"}},
	})
	require.Error(t, err, "dirty worktree must abort before the subagent runs")
	assert.False(t, invoked, "claude must NOT be invoked when the worktree is dirty")
	assert.Contains(t, err.Error(), "uncommitted changes")
}

// TestClaudeCodeFixRunner_SubagentErrorPropagates pins the failure-
// surface contract: when the `claude` CLI exits non-zero, the runner
// must return a wrapped error so SubagentCodeFixer skips the
// commit+push sequence (and PRCommentsAgent leaves the comment
// unprocessed for the next poller tick to retry).
func TestClaudeCodeFixRunner_SubagentErrorPropagates(t *testing.T) {
	dir := newGitRepoForTest(t)
	withClaudeExecStub(t, func(context.Context, string, string) error {
		return fmt.Errorf("claude exited with status 1: synthetic test failure")
	})

	err := claudeCodeFixRunner(context.Background(), broker.CodeFixRunnerArgs{
		Dir:   dir,
		Fixes: []broker.FixContext{{FixPrompt: "rename Foo"}},
	})
	require.Error(t, err, "subagent failures must surface to the caller")
	assert.Contains(t, err.Error(), "claude code fix runner",
		"wrapped error must identify the runner so the failure source is unambiguous")
	assert.Contains(t, err.Error(), "synthetic test failure",
		"wrapped error must preserve the underlying cause")
}

// TestClaudeCodeFixRunner_PassesScopedPromptToExec verifies the
// happy path: a clean worktree plus a successful subagent invocation
// returns nil, and the exec layer receives the scoped prompt that
// includes the comment's path and line so the LLM can find the edit
// site without searching the repo.
func TestClaudeCodeFixRunner_PassesScopedPromptToExec(t *testing.T) {
	dir := newGitRepoForTest(t)
	var gotDir, gotPrompt string
	withClaudeExecStub(t, func(_ context.Context, d, p string) error {
		gotDir = d
		gotPrompt = p
		return nil
	})

	err := claudeCodeFixRunner(context.Background(), broker.CodeFixRunnerArgs{
		Dir: dir,
		Fixes: []broker.FixContext{{
			FixPrompt:   "Rename Foo to Bar",
			CommentPath: "pkg/foo.go",
			CommentLine: 42,
		}},
	})
	require.NoError(t, err, "happy path must succeed when worktree is clean and exec returns nil")
	assert.Equal(t, dir, gotDir,
		"exec must run with cwd == args.Dir so claude edits the right worktree")
	assert.Equal(t, "Fix the issue in pkg/foo.go at line 42: Rename Foo to Bar", gotPrompt,
		"exec must receive the scoped prompt so the subagent doesn't re-derive the edit site")
}

// TestClaudeCodeFixRunner_EmptyDirRejected guards the explicit
// dir-required precondition. The broker should always supply a
// non-empty directory, but a nil/empty value flowing through must
// fail loudly rather than landing on `git status --porcelain` with
// the test's CWD.
func TestClaudeCodeFixRunner_EmptyDirRejected(t *testing.T) {
	withClaudeExecStub(t, func(context.Context, string, string) error { return nil })
	err := claudeCodeFixRunner(context.Background(), broker.CodeFixRunnerArgs{
		Fixes: []broker.FixContext{{FixPrompt: "x"}},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dir is required")
}

// TestClaudeCodeFixRunner_FailureDiagnostics is the contract-level
// regression cover for the stdout-tail diagnostic plan: when the
// inner runClaudeFix surfaces a wrapped error of the new
// "stderr=... stdout_tail=..." shape, the outer claudeCodeFixRunner
// MUST pass both fragments through to the agent layer unchanged.
// SubagentCodeFixer attaches the wrapped error to the
// EventCodeFixSkipped payload, which is what operators see in the
// TUI's Events Log — losing either token here would put us back in
// the original "claude: exit status 1: " empty-diagnostic state
// that motivated the integration.
func TestClaudeCodeFixRunner_FailureDiagnostics(t *testing.T) {
	dir := newGitRepoForTest(t)
	// Stub returns the exact shape defaultRunClaudeFix produces on
	// non-zero exit. The contract being tested is the wrapping
	// behaviour, not the internal format string — that's covered
	// end-to-end by TestDefaultRunClaudeFix_FailingBinaryEmitsTailDiagnostics.
	stubErr := fmt.Errorf("claude: exit status 1: stderr=%q stdout_tail=%q",
		"auth required: no API key configured",
		"...prompting for credentials before exit",
	)
	withClaudeExecStub(t, func(context.Context, string, string) error {
		return stubErr
	})

	err := claudeCodeFixRunner(context.Background(), broker.CodeFixRunnerArgs{
		Dir:   dir,
		Fixes: []broker.FixContext{{FixPrompt: "fix this"}},
	})
	require.Error(t, err, "subagent failure must surface to the caller")
	msg := err.Error()
	assert.Contains(t, msg, "claude code fix runner",
		"outer wrap must identify the runner so the failure source is unambiguous")
	assert.Contains(t, msg, `stderr="auth required: no API key configured"`,
		"stderr fragment must survive the outer wrap so operators see the upstream cause")
	assert.Contains(t, msg, `stdout_tail="...prompting for credentials before exit"`,
		"stdout_tail fragment must survive the outer wrap so diagnostics the CLI prints to stdout aren't dropped")
}

// TestDefaultRunClaudeFix_FailingBinaryEmitsTailDiagnostics is the
// end-to-end regression cover for the format string
// defaultRunClaudeFix produces on non-zero exit. Substitutes a
// synthetic shell script for the real `claude` binary by prepending
// a temp dir to PATH, so the test exercises the actual exec path
// without depending on a deployed claude install (or its auth, or
// network). Asserts both stderr and stdout_tail are present and that
// the "..." truncation marker is absent for a small payload.
//
// macOS/Linux only — the test skips on Windows because the synthetic
// binary uses /bin/sh shebang semantics. Honeycomb's supported
// platforms are macOS and Linux today (per the nix flake), so the
// skip is informational rather than a coverage gap.
func TestDefaultRunClaudeFix_FailingBinaryEmitsTailDiagnostics(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("sh not on PATH; cannot stage a synthetic claude binary: %v", err)
	}

	// Stage a fake claude script that prints to both streams and
	// exits non-zero. The script's content is the synthetic
	// diagnostic we want to see survive in the wrapped error.
	binDir := t.TempDir()
	scriptPath := filepath.Join(binDir, "claude")
	const scriptBody = `#!/bin/sh
echo "synthetic stderr line: rate limit exceeded" 1>&2
echo "synthetic stdout line: please retry in 60s"
exit 1
`
	require.NoError(t, os.WriteFile(scriptPath, []byte(scriptBody), 0o755),
		"writing synthetic claude script must succeed for the test to be meaningful")

	// Prepend the temp dir to PATH so exec.LookPath("claude")
	// resolves our script. t.Setenv restores the original on
	// cleanup.
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	err := defaultRunClaudeFix(context.Background(), t.TempDir(), "ignored prompt")
	require.Error(t, err, "non-zero exit from the synthetic binary must surface as an error")
	msg := err.Error()
	assert.Contains(t, msg, "claude:",
		"wrapped error must keep the claude: prefix so the source is identifiable")
	assert.Contains(t, msg, `stderr="synthetic stderr line: rate limit exceeded"`,
		"stderr from the synthetic binary must appear verbatim in the wrapped error")
	assert.Contains(t, msg, `stdout_tail="synthetic stdout line: please retry in 60s"`,
		"stdout from the synthetic binary must appear in the stdout_tail fragment so failure causes printed to stdout are surfaced")
	assert.NotContains(t, msg, "...synthetic",
		"truncation marker must not appear for a short payload that fits inside the ring")
}

// TestDefaultRunClaudeFix_OversizedStdoutTruncatedWithMarker pins
// the bounded-memory contract end-to-end: a synthetic binary that
// streams more bytes than the TailWriter's 4 KiB capacity must
// produce a wrapped error whose stdout_tail starts with the "..."
// marker (signalling truncation to log readers) and whose body is
// the trailing slice of what the binary printed. Together with
// TestTailWriter_LargeStreamConstantFootprint this proves the
// runner stays bounded against runaway transcripts.
func TestDefaultRunClaudeFix_OversizedStdoutTruncatedWithMarker(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("sh not on PATH: %v", err)
	}

	binDir := t.TempDir()
	scriptPath := filepath.Join(binDir, "claude")
	// Stream ~16 KiB of distinguishable content, then a marker line
	// that MUST land in the retained 4 KiB tail. The marker's
	// position past the 12 KiB cutoff guarantees the leading bytes
	// got evicted.
	const scriptBody = `#!/bin/sh
i=0
while [ $i -lt 256 ]; do
  printf 'leading-noise-line-%03d-padding-padding-padding-padding\n' "$i"
  i=$((i+1))
done
echo "TAIL-MARKER: this line must survive in the retained tail"
exit 1
`
	require.NoError(t, os.WriteFile(scriptPath, []byte(scriptBody), 0o755))
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	err := defaultRunClaudeFix(context.Background(), t.TempDir(), "ignored")
	require.Error(t, err)
	msg := err.Error()
	assert.Contains(t, msg, "TAIL-MARKER:",
		"the trailing marker line must survive in the retained tail; eviction order is FIFO so the latest writes are kept")
	assert.Contains(t, msg, `stdout_tail="...`,
		"stdout_tail must start with the truncation marker when bytes were evicted, mirroring TailWriter.String()'s prefix contract")
	assert.NotContains(t, msg, "leading-noise-line-000",
		"the earliest-written lines must have been evicted from the ring")
}

// TestClaudeCodeFixRunner_CancelledContextAborts verifies that an
// already-cancelled context terminates the runner before any
// subagent invocation. Models the pipeline-shutdown case where the
// SubagentCodeFixer's total-budget context is cancelled mid-Fix.
func TestClaudeCodeFixRunner_CancelledContextAborts(t *testing.T) {
	dir := newGitRepoForTest(t)
	var invoked bool
	withClaudeExecStub(t, func(context.Context, string, string) error {
		invoked = true
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel before invoking

	err := claudeCodeFixRunner(ctx, broker.CodeFixRunnerArgs{
		Dir:   dir,
		Fixes: []broker.FixContext{{FixPrompt: "x"}},
	})
	require.Error(t, err, "a cancelled context must surface as an error from the runner")
	assert.False(t, invoked, "the subagent must not run when the context is already cancelled")
}

// withClaudeExecStub swaps runClaudeFix for the duration of a test
// and restores the production default in cleanup. Centralised so the
// production var is touched in exactly one place across the suite.
func withClaudeExecStub(t *testing.T, stub func(ctx context.Context, dir, prompt string) error) {
	t.Helper()
	prev := runClaudeFix
	runClaudeFix = stub
	t.Cleanup(func() { runClaudeFix = prev })
}

// newGitRepoForTest initialises a hermetic git repository with a
// single committed file so the clean-worktree invariant can be
// exercised against the real `git status --porcelain` codepath.
// Configures user.email / user.name locally so the commit succeeds
// even on machines without global git identity.
func newGitRepoForTest(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	mustGit(t, dir, "init", "--quiet")
	mustGit(t, dir, "config", "user.email", "test@example.com")
	mustGit(t, dir, "config", "user.name", "Honeycomb Test")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tracked.txt"), []byte("seed\n"), 0o644))
	mustGit(t, dir, "add", "tracked.txt")
	mustGit(t, dir, "commit", "--quiet", "-m", "seed")
	return dir
}

// mustGit runs a git subcommand against dir and fails the test on
// any non-zero exit. Stderr is captured so a CI failure reports the
// exact reason git rejected the operation.
func mustGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), "git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %v failed: %s", args, string(out))
}

// TestBuildPRCommentsAgent_NilTicketCreator_Disabled pins the
// fail-open posture for a missing TicketCreator. The shipping
// DeferTriager creates a follow-up ticket for every handled
// comment, so a missing TicketCreator would fail every dispatch
// and the same event would retry on every poller tick. The
// builder must disable itself silently when tickets is nil,
// matching the fail-open posture of the other guards. Backend
// selection (bd vs gh) happens upstream in pickTicketBackend;
// this test only asserts the agent's nil-tickets behaviour.
func TestBuildPRCommentsAgent_NilTicketCreator_Disabled(t *testing.T) {
	agent, observer, repo := buildPRCommentsAgent(
		context.Background(),
		&config.Config{},
		&nonNoopStore{},
		pipelineFakeFetcher{},
		worktree.NewManager(t.TempDir()),
		"testrepo",
		nil,
		nil,
		nil, // tickets nil — simulates pickTicketBackend returning nil
		func(broker.BrokerEvent) {},
	)
	assert.Nil(t, agent, "agent must not wire when ticket backend is unavailable")
	assert.Nil(t, observer)
	assert.Empty(t, repo)
}

// TestPRCommentsAgentGuards_SatisfiedByConcreteTypes pins the three
// consumer-side interfaces the agent depends on to their production
// types. Mirrors TestPRAutoOpenerGuards_SatisfiedByConcreteTypes —
// a signature drift on any of these triggers a compile error here
// and at pipeline.go's `var _ ...` block.
func TestPRCommentsAgentGuards_SatisfiedByConcreteTypes(t *testing.T) {
	var _ broker.PRCommentReplier = github.NewClient("owner/repo")
	var _ broker.CodeFixGitClient = worktree.NewManager(t.TempDir())
	var _ broker.TicketCreator = &beadsTicketCreator{}
}

// TestBuildCommentTriager_UsesGenkitWhenModelConfigured is the
// primary regression guard for the GenkitTriager wiring: when the
// outer pipeline has a Genkit instance and a non-empty model, the
// comment-agent builder must pick the LLM-backed triager directly
// (no DisableApplyTriager wrapper) so APPLY verdicts flow through
// to claudeCodeFixRunner end-to-end. Anything else — a bare
// DeferTriager fallback, or re-introducing the APPLY clamp —
// silently breaks the auto-fix path for every deployment that
// configured a coordinator model.
func TestBuildCommentTriager_UsesGenkitWhenModelConfigured(t *testing.T) {
	g := genkit.Init(context.Background())
	got := buildCommentTriager(context.Background(), &config.Config{}, g, "openai/gpt-4o-mini", 10*time.Second, nil)
	gt, ok := got.(*broker.GenkitTriager)
	require.True(t, ok, "wiring must return an unwrapped *broker.GenkitTriager so APPLY verdicts reach claudeCodeFixRunner; got %T", got)
	assert.Same(t, g, gt.Genkit,
		"triager must reuse the same Genkit instance as the coordinator so the plugin is initialised exactly once")
	assert.Equal(t, "openai/gpt-4o-mini", gt.Model,
		"triager must carry the provider-prefixed model name end-to-end")
	assert.Equal(t, 10*time.Second, gt.Timeout)
	assert.NotNil(t, gt.Fallback,
		"GenkitTriager must always ship with a fallback so LLM failures never drop comments")
	hd, ok := gt.Fallback.(*broker.HeuristicDropTriager)
	require.True(t, ok, "Fallback must be a *broker.HeuristicDropTriager so bot-shaped review summaries DROP even when the LLM path fails; got %T", gt.Fallback)
	_, isDefer := hd.Inner.(*broker.DeferTriager)
	assert.True(t, isDefer,
		"HeuristicDropTriager.Inner must be the conservative DeferTriager so non-matched comments still open follow-up tickets")
}

// TestBuildCommentTriager_NoApplyClampInWiring is the regression
// guard for the decision to stop demoting APPLY → DEFER in
// production wiring. The previous version wrapped the GenkitTriager
// in a DisableApplyTriager; removing that wrapper is how auto-fix
// actually reaches claudeCodeFixRunner. If a future refactor
// accidentally restores the wrapper (e.g., as part of a "defensive"
// default), this test fails loudly.
//
// The wrapper itself still lives in internal/broker and is covered
// by its own tests in comment_triager_test.go — this assertion is
// only about its absence from the default production path.
func TestBuildCommentTriager_NoApplyClampInWiring(t *testing.T) {
	g := genkit.Init(context.Background())
	got := buildCommentTriager(context.Background(), &config.Config{}, g, "openai/gpt-4o-mini", time.Second, nil)
	_, wrapped := got.(*broker.DisableApplyTriager)
	require.False(t, wrapped,
		"production wiring must not wrap the GenkitTriager in a DisableApplyTriager; APPLY verdicts must flow through to claudeCodeFixRunner")
}

// TestBuildCommentTriager_UsesDeferWhenNoModel covers the absent-
// model case: without an API key the coordinator isn't constructed
// (see SetupPipelineWithDeps), so the comments agent must stay on
// the conservative DeferTriager. Regression guard for a future
// refactor that accidentally returns a GenkitTriager with nil
// Genkit — the triager would fall back on every event, wasting
// every poller tick on a pointless LLM attempt.
func TestBuildCommentTriager_UsesDeferWhenNoModel(t *testing.T) {
	got := buildCommentTriager(context.Background(), &config.Config{}, nil, "", 0, nil)
	_, ok := got.(*broker.DeferTriager)
	assert.True(t, ok, "DeferTriager must be selected when no coordinator model is configured; got %T", got)
}

// TestBuildCommentTriager_UsesDeferWhenModelEmpty — even with a
// Genkit instance, a missing model name can't produce useful LLM
// calls. Avoiding GenkitTriager here keeps every operator unclear
// about whether the field was intentional from seeing confusing
// WARN log spam.
func TestBuildCommentTriager_UsesDeferWhenModelEmpty(t *testing.T) {
	g := genkit.Init(context.Background())
	got := buildCommentTriager(context.Background(), &config.Config{}, g, "   ", time.Second, nil)
	_, ok := got.(*broker.DeferTriager)
	assert.True(t, ok, "whitespace-only model name must be treated as unconfigured")
}

// TestBuildCommentTriager_UsesRepoRootForPromptOverride pins the
// override-path resolution. Operators drop a customised prompt into
// `<repo_root>/.honeycomb/prompts/pr-comment.md` and the triager must
// discover it by cfg.RepoRoot, not by walking the filesystem at
// triage time. This test asserts the path composition; the actual
// load behaviour (override wins / missing falls back to embedded) is
// already covered in comment_triager_test.go.
func TestBuildCommentTriager_UsesRepoRootForPromptOverride(t *testing.T) {
	g := genkit.Init(context.Background())
	repoRoot := t.TempDir()
	cfg := &config.Config{RepoRoot: repoRoot}
	got := buildCommentTriager(context.Background(), cfg, g, "openai/gpt-4o", 5*time.Second, nil)
	gt, ok := got.(*broker.GenkitTriager)
	require.True(t, ok, "wiring must return an unwrapped *broker.GenkitTriager; got %T", got)
	wantPath := filepath.Join(repoRoot, ".honeycomb", "prompts", "pr-comment.md")
	assert.Equal(t, wantPath, gt.PromptPath,
		"prompt override path must be rooted at cfg.RepoRoot so .honeycomb/prompts/pr-comment.md is picked up")
}

// TestBuildCommentTriager_EmptyRepoRootLeavesPromptPathEmpty —
// greenfield invocations (no config file discovered, tests that
// don't set RepoRoot) leave cfg.RepoRoot as "". The triager must
// then fall back to the embedded default unconditionally rather
// than constructing a path rooted at the current working dir —
// otherwise a binary launched from /tmp would end up probing
// `/tmp/.honeycomb/prompts/pr-comment.md` every triage call.
func TestBuildCommentTriager_EmptyRepoRootLeavesPromptPathEmpty(t *testing.T) {
	g := genkit.Init(context.Background())
	got := buildCommentTriager(context.Background(), &config.Config{}, g, "openai/gpt-4o", time.Second, nil)
	gt, ok := got.(*broker.GenkitTriager)
	require.True(t, ok, "wiring must return an unwrapped *broker.GenkitTriager; got %T", got)
	assert.Empty(t, gt.PromptPath,
		"empty RepoRoot must leave PromptPath empty so the triager uses the embedded default")
}

// withStubBuildClaudeCLITriager installs a stub for the
// buildClaudeCLITriager package var so wiring tests can exercise the
// "claude-cli" selector without depending on a real `claude` binary
// on PATH. Restored on cleanup so tests don't leak state across the
// suite. The stub returns (triager, true) to simulate the
// binary-present path; tests that want to exercise the missing-
// binary fallthrough should return (nil, false) instead.
func withStubBuildClaudeCLITriager(t *testing.T, stub func(ctx context.Context, cfg *config.Config, timeout time.Duration, emit func(broker.BrokerEvent)) (broker.Triager, bool)) {
	t.Helper()
	orig := buildClaudeCLITriager
	buildClaudeCLITriager = stub
	t.Cleanup(func() { buildClaudeCLITriager = orig })
}

// TestBuildCommentTriager_SelectorClaudeCLI pins the new selector
// path: when cfg.PRComments.Triager == "claude-cli" the wiring must
// hand off to buildClaudeCLITriager regardless of whether a Genkit
// instance is configured. Operators paying for Claude Code want their
// triage to run there even if they happen to have an OpenAI key in
// their env, so the selector overrides the genkit default.
func TestBuildCommentTriager_SelectorClaudeCLI(t *testing.T) {
	var called int
	withStubBuildClaudeCLITriager(t, func(_ context.Context, _ *config.Config, _ time.Duration, _ func(broker.BrokerEvent)) (broker.Triager, bool) {
		called++
		return &broker.ClaudeCLITriager{}, true
	})
	g := genkit.Init(context.Background())
	cfg := &config.Config{PRComments: config.PRCommentsConfig{Triager: "claude-cli"}}
	got := buildCommentTriager(context.Background(), cfg, g, "openai/gpt-4o", 5*time.Second, nil)
	_, ok := got.(*broker.ClaudeCLITriager)
	require.True(t, ok, "selector 'claude-cli' must produce *broker.ClaudeCLITriager regardless of genkit availability; got %T", got)
	assert.Equal(t, 1, called, "buildClaudeCLITriager must be invoked exactly once for the claude-cli selector")
}

// TestBuildCommentTriager_SelectorClaudeCLICaseInsensitive pins that
// the selector matches case-insensitively after trimming whitespace —
// "Claude-CLI" / " claude-cli " must resolve the same way as the
// canonical form. Operators copy-pasting from docs into TOML
// shouldn't trip on a casing mismatch.
func TestBuildCommentTriager_SelectorClaudeCLICaseInsensitive(t *testing.T) {
	withStubBuildClaudeCLITriager(t, func(_ context.Context, _ *config.Config, _ time.Duration, _ func(broker.BrokerEvent)) (broker.Triager, bool) {
		return &broker.ClaudeCLITriager{}, true
	})
	g := genkit.Init(context.Background())
	cfg := &config.Config{PRComments: config.PRCommentsConfig{Triager: "  Claude-CLI  "}}
	got := buildCommentTriager(context.Background(), cfg, g, "openai/gpt-4o", time.Second, nil)
	_, ok := got.(*broker.ClaudeCLITriager)
	require.True(t, ok, "selector matching must be case-insensitive and whitespace-tolerant; got %T", got)
}

// TestBuildCommentTriager_SelectorDefer pins the operator-explicit
// "disable LLM triage" path. Useful for dry-runs and for shutting
// down auto-triage without unwinding the rest of the Genkit wiring.
func TestBuildCommentTriager_SelectorDefer(t *testing.T) {
	g := genkit.Init(context.Background())
	cfg := &config.Config{PRComments: config.PRCommentsConfig{Triager: "defer"}}
	got := buildCommentTriager(context.Background(), cfg, g, "openai/gpt-4o", time.Second, nil)
	_, ok := got.(*broker.DeferTriager)
	require.True(t, ok, "selector 'defer' must produce *broker.DeferTriager unconditionally; got %T", got)
}

// TestBuildCommentTriager_SelectorGenkitExplicit covers the
// belt-and-braces case: an operator who explicitly writes
// triager = "genkit" should get the same behaviour as leaving the
// field empty (the existing genkit-or-defer default).
func TestBuildCommentTriager_SelectorGenkitExplicit(t *testing.T) {
	g := genkit.Init(context.Background())
	cfg := &config.Config{PRComments: config.PRCommentsConfig{Triager: "genkit"}}
	got := buildCommentTriager(context.Background(), cfg, g, "openai/gpt-4o", time.Second, nil)
	_, ok := got.(*broker.GenkitTriager)
	require.True(t, ok, "explicit selector 'genkit' must select GenkitTriager; got %T", got)
}

// TestBuildCommentTriager_SelectorUnknownFallsBackToDefault pins the
// fail-open posture for typos. An unknown selector must NOT refuse to
// boot — it logs a WARN and returns the default (genkit-or-defer)
// triager, so a misspelled config doesn't take the daemon down.
func TestBuildCommentTriager_SelectorUnknownFallsBackToDefault(t *testing.T) {
	g := genkit.Init(context.Background())
	cfg := &config.Config{PRComments: config.PRCommentsConfig{Triager: "not-a-real-triager"}}
	got := buildCommentTriager(context.Background(), cfg, g, "openai/gpt-4o", time.Second, nil)
	_, ok := got.(*broker.GenkitTriager)
	require.True(t, ok,
		"unknown selector must fall back to the default (GenkitTriager when model is configured); got %T", got)
}

// TestBuildClaudeCLITriager_FallbackWhenBinaryMissing pins the
// boot-time PATH probe. When `claude` is missing the wiring logs a
// WARN and returns (nil, false) so the caller (buildCommentTriager)
// can fall through to its NEXT-BEST triager — typically Genkit when
// a model is configured. Refusing to boot would be a worse failure
// mode: the PR Comments Agent is one of many subsystems and an
// unrelated CLI gap should not block the whole daemon.
//
// The test uses a PATH override via os.Setenv to ensure the lookup
// can't succeed regardless of the host environment.
func TestBuildClaudeCLITriager_FallbackWhenBinaryMissing(t *testing.T) {
	// Replace PATH with an empty temp dir so exec.LookPath cannot
	// find `claude`. Restored on cleanup.
	t.Setenv("PATH", t.TempDir())

	got, ok := realBuildClaudeCLITriager(context.Background(), &config.Config{}, time.Second, nil)
	assert.False(t, ok,
		"missing `claude` binary must signal fall-through (ok==false), not collapse straight to DeferTriager")
	assert.Nil(t, got,
		"missing `claude` binary must return nil so the caller routes through its next-best selection; got %T", got)
}

// TestBuildCommentTriager_ClaudeCLIMissingFallsBackToGenkit pins the
// review-driven selector contract: when the operator selects
// "claude-cli" but the binary isn't installed, the wiring must NOT
// silently collapse to DeferTriager — it must fall through to the
// SAME genkit-or-defer selection the default path would produce.
// Hosts that happen to lose the CLI but still have a working Genkit
// configuration keep their automated triage running on Genkit
// instead of silently downgrading to DEFER on every comment.
func TestBuildCommentTriager_ClaudeCLIMissingFallsBackToGenkit(t *testing.T) {
	// Stub the CLI builder to report "binary missing" without
	// actually probing PATH. Returning (nil, false) is the
	// production contract realBuildClaudeCLITriager honours when
	// exec.LookPath fails.
	withStubBuildClaudeCLITriager(t, func(_ context.Context, _ *config.Config, _ time.Duration, _ func(broker.BrokerEvent)) (broker.Triager, bool) {
		return nil, false
	})

	g := genkit.Init(context.Background())
	cfg := &config.Config{PRComments: config.PRCommentsConfig{Triager: "claude-cli"}}
	got := buildCommentTriager(context.Background(), cfg, g, "openai/gpt-4o", time.Second, nil)
	_, ok := got.(*broker.GenkitTriager)
	require.True(t, ok,
		"claude-cli selector with missing binary AND a configured Genkit model must fall through to GenkitTriager (the next-best triager); got %T", got)
}

// TestBuildCommentTriager_ClaudeCLIMissingFallsBackToDeferWhenNoModel
// covers the second branch of the fall-through contract: when the
// CLI is missing AND no Genkit model is configured, the next-best
// triager IS DeferTriager — but it must arrive there by genuine
// selection (no model) rather than by an early hardwire that would
// also collapse the model-configured branch.
func TestBuildCommentTriager_ClaudeCLIMissingFallsBackToDeferWhenNoModel(t *testing.T) {
	withStubBuildClaudeCLITriager(t, func(_ context.Context, _ *config.Config, _ time.Duration, _ func(broker.BrokerEvent)) (broker.Triager, bool) {
		return nil, false
	})

	cfg := &config.Config{PRComments: config.PRCommentsConfig{Triager: "claude-cli"}}
	// nil genkit + empty model is the "no LLM configured" shape the
	// default path collapses to DeferTriager — same contract the
	// claude-cli fall-through must produce.
	got := buildCommentTriager(context.Background(), cfg, nil, "", time.Second, nil)
	_, ok := got.(*broker.DeferTriager)
	require.True(t, ok,
		"claude-cli selector with missing binary AND no Genkit model must fall through to DeferTriager via the default path; got %T", got)
}

// TestBuildClaudeCLITriager_UsesRepoRootForPromptOverride pins the
// override-path resolution for the CLI prompt. Operators drop a
// customised prompt into `<repo_root>/.honeycomb/prompts/pr-comment-cli.md`
// and the triager must discover it by cfg.RepoRoot. The PATH probe
// is shimmed by writing a fake `claude` executable into a temp dir
// and prepending it to PATH so the lookup succeeds without depending
// on a real install.
//
// macOS/Linux only — the synthetic binary uses /bin/sh shebang
// semantics. Honeycomb's supported platforms are macOS and Linux
// today (per the nix flake), so the skip is informational rather
// than a coverage gap.
func TestBuildClaudeCLITriager_UsesRepoRootForPromptOverride(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("synthetic claude binary uses /bin/sh shebang; Windows test runners cannot execute it")
	}
	binDir := t.TempDir()
	fakeBin := filepath.Join(binDir, "claude")
	require.NoError(t, os.WriteFile(fakeBin, []byte("#!/bin/sh\nexit 0\n"), 0o755))
	t.Setenv("PATH", binDir)

	repoRoot := t.TempDir()
	cfg := &config.Config{
		RepoRoot:   repoRoot,
		PRComments: config.PRCommentsConfig{Triager: "claude-cli"},
	}
	got, ok := realBuildClaudeCLITriager(context.Background(), cfg, 5*time.Second, nil)
	require.True(t, ok, "wiring must signal success (ok==true) when claude is on PATH")
	ct, isCLI := got.(*broker.ClaudeCLITriager)
	require.True(t, isCLI, "wiring must return *broker.ClaudeCLITriager when claude is on PATH; got %T", got)
	wantPath := filepath.Join(repoRoot, ".honeycomb", "prompts", "pr-comment-cli.md")
	assert.Equal(t, wantPath, ct.PromptPath,
		"prompt override path must be rooted at cfg.RepoRoot so .honeycomb/prompts/pr-comment-cli.md is picked up")
	assert.Equal(t, 5*time.Second, ct.Timeout, "timeout must flow through unchanged")
	assert.NotNil(t, ct.Fallback, "wiring must always supply a Fallback so CLI failures never drop comments")
	hd, isHeuristic := ct.Fallback.(*broker.HeuristicDropTriager)
	require.True(t, isHeuristic, "Fallback must be a *broker.HeuristicDropTriager so bot-shaped review summaries DROP even when the CLI path fails; got %T", ct.Fallback)
	_, isDefer := hd.Inner.(*broker.DeferTriager)
	assert.True(t, isDefer,
		"HeuristicDropTriager.Inner must be the conservative DeferTriager so non-matched comments still open follow-up tickets")
}

// fetcherWithoutCloser satisfies broker.TicketFetcher but NOT
// broker.TicketCloser, exercising the "fetcher cannot close" branch
// of pickTicketCloser. No compile-time guard is needed because Go's
// interface satisfaction already enforces the absence of Close.
type fetcherWithoutCloser struct{}

func (fetcherWithoutCloser) Fetch(context.Context, string) (broker.TicketContent, error) {
	return broker.TicketContent{}, nil
}

// fetcherAndCloser satisfies BOTH broker.TicketFetcher and
// broker.TicketCloser, used to exercise the backend-neutral success
// path of pickTicketCloser. The fake lets the test stand in for a
// future tracker without depending on the real beads or github
// clients' behaviour.
type fetcherAndCloser struct {
	fetchErr error
	closeErr error
}

func (f *fetcherAndCloser) Fetch(context.Context, string) (broker.TicketContent, error) {
	return broker.TicketContent{}, f.fetchErr
}

func (f *fetcherAndCloser) Close(context.Context, string) error { return f.closeErr }

// TestPickTicketCloser_BeadsFetcher is the primary regression guard
// for the review finding that the previous implementation preferred
// gh whenever `gh repo view` succeeded, regardless of which backend
// actually issued the ticket IDs flowing into runs. When the wired
// TicketFetcher is beads, the selected closer MUST be the same beads
// client — anything else dispatches beads-shaped IDs to the wrong
// tracker and fails permanently.
func TestPickTicketCloser_BeadsFetcher(t *testing.T) {
	fetcher := beads.NewClient(nil)
	closer, desc := pickTicketCloser(context.Background(), fetcher)
	require.NotNil(t, closer, "beads.Client implements TicketCloser; picker must reuse it")
	assert.Same(t, broker.TicketCloser(fetcher), closer,
		"closer must be the same instance as the fetcher so ticket IDs stay within one backend")
	assert.Contains(t, desc, "beads.Client",
		"descriptor must name the backend so the startup log is unambiguous")
	assert.NotContains(t, desc, "github",
		"descriptor must not mention github when the configured fetcher is beads")
}

// TestPickTicketCloser_ArbitraryFetcherAndCloser exercises the generic
// "fetcher also implements TicketCloser" branch without depending on
// a specific production backend. Guards against a future refactor
// that accidentally adds backend-specific logic (e.g. a type switch
// on *beads.Client) to what must remain a plain interface-assertion
// picker.
func TestPickTicketCloser_ArbitraryFetcherAndCloser(t *testing.T) {
	fetcher := &fetcherAndCloser{}
	closer, desc := pickTicketCloser(context.Background(), fetcher)
	require.NotNil(t, closer)
	assert.Same(t, broker.TicketCloser(fetcher), closer,
		"picker must reuse the fetcher instance; any other behaviour risks id/backend mismatch")
	assert.NotEqual(t, "none", desc,
		"descriptor must name the backend when closing is available")
}

// TestPickTicketCloser_NilFetcher covers the disabled-closer
// deployment: no TicketFetcher wired means Phase 1 is an explicit
// no-op, and the descriptor reports "none" so the startup log is
// explicit about why.
func TestPickTicketCloser_NilFetcher(t *testing.T) {
	closer, desc := pickTicketCloser(context.Background(), nil)
	assert.Nil(t, closer)
	assert.Equal(t, "none", desc)
}

// TestPickTicketCloser_FetcherWithoutCloser covers a future backend
// whose fetcher does not implement broker.TicketCloser. Phase 1 must
// degrade silently — the regression we're avoiding is the old
// implementation's PATH-probe fallback, which would have guessed
// at a second backend whenever gh or bd happened to be installed.
func TestPickTicketCloser_FetcherWithoutCloser(t *testing.T) {
	closer, desc := pickTicketCloser(context.Background(), fetcherWithoutCloser{})
	assert.Nil(t, closer, "a fetcher that cannot close must yield a nil closer")
	assert.Equal(t, "none", desc)
}

// TestBuildMergeCleanupAgent_UsesFetcherAsCloser is the end-to-end
// wiring assertion for the closer selection: when the ticketFetcher
// is a *beads.Client, the constructed agent's closer descriptor must
// name the beads backend (and NOT github), regardless of whether gh
// is on PATH or a GitHub remote is detectable. The prior
// implementation detected gh independently and preferred it, so a
// beads-tracking deployment running on a GitHub-hosted repo would
// dispatch beads IDs to `gh issue close` and fail permanently.
func TestBuildMergeCleanupAgent_UsesFetcherAsCloser(t *testing.T) {
	fetcher := beads.NewClient(nil)
	agent, observer, desc := buildMergeCleanupAgent(
		context.Background(),
		&config.Config{},
		&nonNoopStore{},
		pipelineFakeFetcher{},
		nil, // poster optional
		fetcher,
		worktree.NewManager(t.TempDir()),
		func(broker.BrokerEvent) {},
		"testrepo",
	)
	require.NotNil(t, agent, "agent must be constructed when non-noop deps are present")
	require.NotNil(t, observer, "observer must be wired alongside the agent")
	assert.Contains(t, desc, "beads.Client",
		"closer descriptor must identify the beads backend, not github")
	assert.NotContains(t, desc, "github",
		"closer must not fall back to github when a beads fetcher is configured")
}

// TestBuildMergeCleanupAgent_NilFetcher_BuildsWithDisabledCloser
// covers the deployment that runs without a ticket tracker at all:
// Phase 1 must be a no-op but Phases 2 and 3 should still wire, and
// the descriptor should say "none" so the operator can see why from
// the startup log.
func TestBuildMergeCleanupAgent_NilFetcher_BuildsWithDisabledCloser(t *testing.T) {
	agent, observer, desc := buildMergeCleanupAgent(
		context.Background(),
		&config.Config{},
		&nonNoopStore{},
		pipelineFakeFetcher{},
		nil, // poster optional
		nil, // ticketFetcher absent
		worktree.NewManager(t.TempDir()),
		func(broker.BrokerEvent) {},
		"testrepo",
	)
	require.NotNil(t, agent, "agent must still build without a ticket closer")
	require.NotNil(t, observer)
	assert.Equal(t, "none", desc)
}

// newKnowledgeBrokerForTest constructs a minimal *broker.Broker
// suitable as the side-effect target of buildKnowledgeIndexer. The
// helper does not start the broker — buildKnowledgeIndexer only
// invokes WithKnowledgeSearcher on it, which is a pure setter.
func newKnowledgeBrokerForTest(t *testing.T) *broker.Broker {
	t.Helper()
	return broker.NewBroker(process.NewManager(), []protocol.Stage{
		protocol.StageRefine, protocol.StageImplement, protocol.StageCompound,
	})
}

// TestBuildKnowledgeIndexer_DisabledWhenModelUnset pins the opt-in
// shape: the indexer is off by default, even when a fetcher and a
// data dir are supplied. Operators who haven't configured an
// embedder model expect prior-art retrieval to stay on the
// recency-based fetch — surprising them with a half-wired indexer
// that immediately fails on the first compound event would be a
// regression on a deployment that's been running fine without it.
func TestBuildKnowledgeIndexer_DisabledWhenModelUnset(t *testing.T) {
	cfg := &config.Config{
		DataDir:   t.TempDir(),
		Knowledge: config.KnowledgeConfig{}, // EmbedderModel intentionally empty
	}
	b := newKnowledgeBrokerForTest(t)

	indexer, observer, _, desc := buildKnowledgeIndexer(
		context.Background(), cfg, pipelineFakeFetcher{}, b,
	)
	assert.Nil(t, indexer, "no embedder model means no indexer")
	assert.Nil(t, observer, "observer must not be wired without an indexer")
	assert.Empty(t, desc)
}

// TestBuildKnowledgeIndexer_DisabledWhenFetcherNil mirrors the
// disabled-by-config case for the dependency that the broker would
// otherwise inject. Without a fetcher there is no path from a
// compound-stage event Message-ID to an article body to embed; the
// helper must short-circuit rather than build a half-wired indexer
// that would fail every event at runtime.
func TestBuildKnowledgeIndexer_DisabledWhenFetcherNil(t *testing.T) {
	cfg := &config.Config{
		DataDir: t.TempDir(),
		Knowledge: config.KnowledgeConfig{
			EmbedderModel: "nomic-embed-text",
		},
	}
	b := newKnowledgeBrokerForTest(t)

	indexer, observer, _, desc := buildKnowledgeIndexer(
		context.Background(), cfg, nil, b,
	)
	assert.Nil(t, indexer)
	assert.Nil(t, observer)
	assert.Empty(t, desc)
}

// TestBuildKnowledgeIndexer_WiresIndexerObserverAndSearcher is the
// happy-path coverage the prior review flagged as missing: when an
// embedder model is configured and the sidecar opens cleanly, the
// helper must (a) return a non-nil indexer + observer the caller can
// attach to the broker and (b) install a knowledge.Searcher on the
// supplied broker so the retrieval-side dispatch path has a backend.
// Splitting these — wiring the indexer without the searcher, or
// vice versa — would let a deployment populate a store nothing
// reads from, which the helper's doc-comment promises to prevent.
//
// We don't actually issue an embedding here:
// NewOpenAICompatEmbedder defers the HTTP call until Embed() is
// invoked, so construction stays hermetic. The descriptor string is
// asserted to surface both the model and the resolved sidecar path
// so the startup log carries the operator-actionable info.
func TestBuildKnowledgeIndexer_WiresIndexerObserverAndSearcher(t *testing.T) {
	dataDir := t.TempDir()
	cfg := &config.Config{
		DataDir: dataDir,
		Knowledge: config.KnowledgeConfig{
			EmbedderModel: "nomic-embed-text",
		},
	}
	b := newKnowledgeBrokerForTest(t)

	indexer, observer, _, desc := buildKnowledgeIndexer(
		context.Background(), cfg, pipelineFakeFetcher{}, b,
	)
	require.NotNil(t, indexer, "happy path must wire an indexer")
	require.NotNil(t, observer, "happy path must wire the companion observer")
	assert.Contains(t, desc, "model=nomic-embed-text",
		"descriptor must surface the embedder model so the startup log identifies the wiring")
	assert.Contains(t, desc, "store=",
		"descriptor must surface the resolved sidecar path for operator debuggability")
	assert.Contains(t, desc, dataDir,
		"descriptor must reflect the resolved DataDir-relative sidecar path")
}

// TestBuildKnowledgeIndexer_DisabledOnMalformedSidecar is the
// regression cover for the review finding that the helper used to
// log every NewMemoryStore failure with the same generic phrasing.
// A corrupted sidecar (header dimension 0 with non-empty entries —
// the exact loader gap the companion fix in memory.go closes) must
// surface as a distinct branch so operators see "delete the file"
// guidance in the startup log instead of an opaque "open failed"
// line they'd waste cycles diagnosing as a permission or path
// issue. The helper still returns nil, nil, "" because the indexer
// can't run against a corrupt store; it does NOT panic and does NOT
// install a Searcher on the broker.
func TestBuildKnowledgeIndexer_DisabledOnMalformedSidecar(t *testing.T) {
	dataDir := t.TempDir()
	storePath := filepath.Join(dataDir, "knowledge", "vectors.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(storePath), 0o755))
	// dimension==0 with a non-empty entry list — exactly the shape
	// the loader fix now rejects via ErrMalformedSidecar.
	malformed := `{
		"version": 1,
		"dimension": 0,
		"entries": [
			{"Article": {"MessageID": "<a@honeycomb.local>", "KnowledgeType": "Pattern"}, "Vector": [1, 0, 0]}
		]
	}`
	require.NoError(t, os.WriteFile(storePath, []byte(malformed), 0o600))

	// Sanity check: NewMemoryStore must report ErrMalformedSidecar so
	// the helper has the sentinel to branch on. If this assertion ever
	// flips, the helper's branch becomes dead code and this test no
	// longer pins the wiring.
	if _, err := knowledge.NewMemoryStore(storePath); !errors.Is(err, knowledge.ErrMalformedSidecar) {
		t.Fatalf("expected ErrMalformedSidecar from NewMemoryStore, got %v", err)
	}

	cfg := &config.Config{
		DataDir: dataDir,
		Knowledge: config.KnowledgeConfig{
			EmbedderModel: "nomic-embed-text",
		},
	}
	b := newKnowledgeBrokerForTest(t)

	indexer, observer, _, desc := buildKnowledgeIndexer(
		context.Background(), cfg, pipelineFakeFetcher{}, b,
	)
	assert.Nil(t, indexer, "malformed sidecar must disable the indexer")
	assert.Nil(t, observer)
	assert.Empty(t, desc)
}

// TestBuildKnowledgeIndexer_RespectsExplicitStoreFile pins the
// override path: when cfg.Knowledge.StoreFile is set explicitly, the
// helper must use it instead of synthesising one under DataDir. A
// regression here would silently re-route the index to a path the
// operator didn't configure, and the next compound run would fail to
// find the stored vectors.
func TestBuildKnowledgeIndexer_RespectsExplicitStoreFile(t *testing.T) {
	dataDir := t.TempDir()
	overrideDir := t.TempDir()
	override := filepath.Join(overrideDir, "explicit.json")
	cfg := &config.Config{
		DataDir: dataDir,
		Knowledge: config.KnowledgeConfig{
			EmbedderModel: "nomic-embed-text",
			StoreFile:     override,
		},
	}
	b := newKnowledgeBrokerForTest(t)

	indexer, observer, _, desc := buildKnowledgeIndexer(
		context.Background(), cfg, pipelineFakeFetcher{}, b,
	)
	require.NotNil(t, indexer)
	require.NotNil(t, observer)
	assert.Contains(t, desc, "store="+override,
		"descriptor must reference the explicit StoreFile path, not the DataDir-derived default")
	assert.NotContains(t, desc, dataDir,
		"explicit StoreFile must NOT be silently joined under DataDir")
}

// TestResolveEmbedderEndpoint pins the operator-supplied endpoint
// normalisation contract. It exists because the prior shape of this
// helper rewrote any non-/embeddings URL by appending "/v1/embeddings"
// verbatim, which silently produced "https://api.openai.com/v1/v1/embeddings"
// for the canonical OpenAI base URL — the exact shape `OPENAI_BASE_URL`
// already exports. That regression slipped through review precisely
// because the helper itself was untested, so the table below
// enumerates every accepted shape (empty, host-only, versioned base,
// full path) plus the whitespace and trailing-slash trims that
// sanitise operator config before composition.
//
// Each case names the operator-facing intent rather than the literal
// transformation, so a future maintainer who breaks the contract sees
// "OpenAI versioned base must not double the /v1 segment" in the
// failure output instead of an opaque diff.
func TestResolveEmbedderEndpoint(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "empty defaults to local Ollama OpenAI-compat URL",
			in:   "",
			want: "http://127.0.0.1:11434/v1/embeddings",
		},
		{
			name: "whitespace-only is treated as empty",
			in:   "   \t\n",
			want: "http://127.0.0.1:11434/v1/embeddings",
		},
		{
			name: "host-only Ollama URL gets full /v1/embeddings suffix",
			in:   "http://127.0.0.1:11434",
			want: "http://127.0.0.1:11434/v1/embeddings",
		},
		{
			name: "host-only OpenAI URL gets full /v1/embeddings suffix",
			in:   "https://api.openai.com",
			want: "https://api.openai.com/v1/embeddings",
		},
		{
			name: "host-only with trailing slash trims before suffix",
			in:   "https://api.openai.com/",
			want: "https://api.openai.com/v1/embeddings",
		},
		{
			name: "OpenAI versioned base must not double the /v1 segment",
			in:   "https://api.openai.com/v1",
			want: "https://api.openai.com/v1/embeddings",
		},
		{
			name: "OpenAI versioned base with trailing slash still appends only /embeddings",
			in:   "https://api.openai.com/v1/",
			want: "https://api.openai.com/v1/embeddings",
		},
		{
			name: "Fireworks-style versioned base must not double the /v1 segment",
			in:   "https://api.fireworks.ai/inference/v1",
			want: "https://api.fireworks.ai/inference/v1/embeddings",
		},
		{
			name: "fully qualified /v1/embeddings is used verbatim",
			in:   "https://api.openai.com/v1/embeddings",
			want: "https://api.openai.com/v1/embeddings",
		},
		{
			name: "fully qualified /v1/embeddings with trailing slash trims the slash",
			in:   "https://api.openai.com/v1/embeddings/",
			want: "https://api.openai.com/v1/embeddings",
		},
		{
			name: "non-standard /embeddings path is honoured verbatim for reverse-proxy setups",
			in:   "https://proxy.internal/embeddings",
			want: "https://proxy.internal/embeddings",
		},
		{
			name: "leading and trailing whitespace on a versioned base is trimmed before normalisation",
			in:   "  https://api.openai.com/v1  ",
			want: "https://api.openai.com/v1/embeddings",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveEmbedderEndpoint(tc.in)
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestSetupPipeline_ClosesKnowledgeStoreOnCleanup verifies that the
// knowledge store returned by buildKnowledgeIndexer is properly closed
// when the pipeline's Cleanup function is invoked. This is the regression
// cover for the VectorStore lifecycle cleanup requirement.
func TestSetupPipeline_ClosesKnowledgeStoreOnCleanup(t *testing.T) {
	// Swap the knowledge indexer builder with a stub that returns our mock store.
	prev := buildKnowledgeIndexer
	defer func() { buildKnowledgeIndexer = prev }()

	mockStore := &mockVectorStore{}
	buildKnowledgeIndexer = func(ctx context.Context, cfg *config.Config, fetcher broker.NNTPFetcher, b *broker.Broker) (*broker.KnowledgeIndexer, *broker.Observer, knowledge.VectorStore, string) {
		// Return a non-nil indexer so SetupPipelineWithDeps treats it as enabled
		// and captures the store in its cleanup closure.
		indexer, _ := broker.NewKnowledgeIndexer(broker.NewObserver(1), pipelineFakeFetcher{}, &knowledge.FakeEmbedder{}, mockStore)
		return indexer, broker.NewObserver(1), mockStore, "mock"
	}

	cfg := &config.Config{
		DataDir: t.TempDir(),
		Knowledge: config.KnowledgeConfig{
			EmbedderModel: "mock",
		},
	}

	// Minimal substrates for SetupPipelineWithDeps.
	mgr := substrate.NewManager(cfg)
	store := &broker.NoopRunStore{}
	poster := &brokerPoster{}

	setup, err := SetupPipelineWithDeps(context.Background(), cfg, mgr, nil, store, poster, poster)
	require.NoError(t, err)

	// Trigger cleanup and verify the store was closed.
	setup.Cleanup()
	assert.Equal(t, 1, mockStore.closeCalls, "VectorStore.Close() must be called exactly once during pipeline cleanup")
}

// TestSetupPipeline_KnowledgeStoreCloseErrorSurfacesToStderr verifies that a
// failure to close the knowledge store during pipeline cleanup results in a
// warning message written to os.Stderr. This is the regression cover for the
// diagnostic reporting requirement.
func TestSetupPipeline_KnowledgeStoreCloseErrorSurfacesToStderr(t *testing.T) {
	// 1. Setup mock store that returns an error on Close
	closeErr := errors.New("disk sync failure")
	mockStore := &mockVectorStore{closeErr: closeErr}

	// 2. Inject mock store via buildKnowledgeIndexer stub
	prevIndexer := buildKnowledgeIndexer
	t.Cleanup(func() { buildKnowledgeIndexer = prevIndexer })

	buildKnowledgeIndexer = func(ctx context.Context, cfg *config.Config, fetcher broker.NNTPFetcher, b *broker.Broker) (*broker.KnowledgeIndexer, *broker.Observer, knowledge.VectorStore, string) {
		observer := broker.NewObserver(1)
		indexer, _ := broker.NewKnowledgeIndexer(observer, pipelineFakeFetcher{}, &knowledge.FakeEmbedder{}, mockStore)
		return indexer, observer, mockStore, "mock"
	}

	cfg := &config.Config{
		DataDir: t.TempDir(),
		Knowledge: config.KnowledgeConfig{
			EmbedderModel: "mock",
		},
	}

	// 3. Capture os.Stderr
	origStderr := os.Stderr
	r, w, err := os.Pipe()
	require.NoError(t, err)
	os.Stderr = w
	t.Cleanup(func() {
		os.Stderr = origStderr
		_ = w.Close()
		_ = r.Close()
	})

	// 4. Run pipeline cleanup
	mgr := substrate.NewManager(cfg)
	setup, err := SetupPipelineWithDeps(context.Background(), cfg, mgr, nil, &broker.NoopRunStore{}, &brokerPoster{}, &brokerPoster{})
	require.NoError(t, err)

	setup.Cleanup()

	// 5. Verify stderr output
	_ = w.Close()
	var buf bytes.Buffer
	_, err = io.Copy(&buf, r)
	require.NoError(t, err)

	output := buf.String()
	assert.Contains(t, output, "warning: failed to close knowledge store:",
		"stderr output must contain the canonical warning prefix")
	assert.Contains(t, output, closeErr.Error(),
		"stderr output must contain the specific error returned by the store")
	assert.Equal(t, 1, mockStore.closeCalls)
}

// TestBuildKnowledgeIndexer_ClosesStoreOnEmbedderFailure pins the
// construction-time cleanup contract: when realBuildKnowledgeIndexer
// successfully opens the vector store but then fails to construct the
// embedder (helper exits non-zero, helper produces empty output,
// endpoint or model is empty), the store handle MUST be closed before
// the helper returns nil. Without this, every misconfigured boot leaks
// whatever resources a future persistent backend (SQLite-VSS, on-disk
// HNSW index) holds — MemoryStore.Close is a no-op today, but the
// VectorStore interface is the contract the cleanup is written
// against, and the swap-in mock is what lets us prove the call
// happens regardless of which concrete implementation backs it.
//
// The test triggers the embedder-failure branch by pointing the API
// key helper at a command that exits non-zero — `false(1)` is the
// canonical Unix tool for this and is universally available on the
// CI runners we target. The newMemoryStore factory is swapped to
// return the mock, then restored via t.Cleanup so the package-level
// global doesn't bleed into sibling tests.
func TestBuildKnowledgeIndexer_ClosesStoreOnEmbedderFailure(t *testing.T) {
	mockStore := &mockVectorStore{}

	prevFactory := newMemoryStore
	t.Cleanup(func() { newMemoryStore = prevFactory })
	newMemoryStore = func(string) (knowledge.VectorStore, error) {
		return mockStore, nil
	}

	cfg := &config.Config{
		DataDir: t.TempDir(),
		Knowledge: config.KnowledgeConfig{
			EmbedderModel: "nomic-embed-text",
			// `false` exits non-zero, which the helper runner surfaces
			// as a wrapped error from NewOpenAICompatEmbedder. That
			// drives realBuildKnowledgeIndexer down the embedder-
			// construction-failure branch where the cleanup lives.
			EmbedderAPIKeyHelper: "false",
		},
	}
	b := newKnowledgeBrokerForTest(t)

	indexer, observer, store, desc := realBuildKnowledgeIndexer(
		context.Background(), cfg, pipelineFakeFetcher{}, b,
	)
	assert.Nil(t, indexer, "embedder failure must disable the indexer")
	assert.Nil(t, observer)
	assert.Nil(t, store, "failed-construction return must surface a nil store so callers don't double-close")
	assert.Empty(t, desc)
	assert.Equal(t, 1, mockStore.closeCalls,
		"VectorStore.Close() must be called exactly once when embedder construction fails")
}

type mockVectorStore struct {
	knowledge.VectorStore
	closeCalls int
	closeErr   error
}

func (m *mockVectorStore) Close() error {
	m.closeCalls++
	return m.closeErr
}

func (m *mockVectorStore) Upsert(context.Context, knowledge.Entry) error { return nil }
func (m *mockVectorStore) Search(context.Context, knowledge.Vector, int, []string) ([]knowledge.SearchResult, error) {
	return nil, nil
}

// TestPickTicketBackend_BeadsByDefault is the primary regression
// guard for the historical posture: an unset Backend resolves to
// beads. Existing installations boot unchanged when the new key
// is absent. The bd PATH probe is part of pickTicketBackend, so
// a deployment without bd installed gets nil — but with bd present
// the constructed fetcher is a *beads.Client and the creator wraps
// the same instance via *beadsTicketCreator.
func TestPickTicketBackend_BeadsByDefault(t *testing.T) {
	if _, err := exec.LookPath("bd"); err != nil {
		t.Skip("bd not on PATH; skipping the wired-backend assertion")
	}
	cfg := &config.Config{}
	cfg.Ticket.Backend = config.TicketBackendBeads

	fetcher, creator, desc := pickTicketBackend(context.Background(), cfg)
	require.NotNil(t, fetcher, "beads fetcher must wire when bd is on PATH")
	require.NotNil(t, creator, "beads creator must wire alongside the fetcher")
	assert.Contains(t, desc, "beads.Client",
		"descriptor must name the beads backend so the startup log is unambiguous")
	_, ok := fetcher.(*beads.Client)
	assert.True(t, ok, "fetcher must be a *beads.Client when backend=beads; got %T", fetcher)
	_, ok = creator.(*beadsTicketCreator)
	assert.True(t, ok, "creator must wrap the beads client in beadsTicketCreator; got %T", creator)
}

// TestPickTicketBackend_BeadsBdMissing pins the fail-open posture:
// when bd isn't on PATH the backend selector returns nil for both
// fetcher and creator, mirroring the pre-config behaviour the agent
// builders relied on.
func TestPickTicketBackend_BeadsBdMissing(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	cfg := &config.Config{}
	cfg.Ticket.Backend = config.TicketBackendBeads

	fetcher, creator, desc := pickTicketBackend(context.Background(), cfg)
	assert.Nil(t, fetcher, "missing bd must yield a nil fetcher")
	assert.Nil(t, creator, "missing bd must yield a nil creator")
	assert.Empty(t, desc)
}

// TestPickTicketBackend_GitHubGhMissing covers the symmetric guard
// for the GitHub backend: without `gh` on PATH, the backend cannot
// fetch / create / close issues, so pickTicketBackend must return
// nil. The descriptor empty string lets the startup log skip the
// "wired" line.
func TestPickTicketBackend_GitHubGhMissing(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	cfg := &config.Config{}
	cfg.Ticket.Backend = config.TicketBackendGitHub

	fetcher, creator, desc := pickTicketBackend(context.Background(), cfg)
	assert.Nil(t, fetcher, "missing gh must yield a nil fetcher")
	assert.Nil(t, creator, "missing gh must yield a nil creator")
	assert.Empty(t, desc)
}

// TestPickTicketBackend_UnsupportedBackend exercises the defensive
// default branch. Resolve() validates the backend identifier before
// the wiring layer ever sees it, so reaching this branch indicates
// a programmer error (backend added to validator but not wiring).
// pickTicketBackend must fail-open with nil rather than silently
// substituting beads — the operator's choice should be honoured or
// refused, not paper-overed.
func TestPickTicketBackend_UnsupportedBackend(t *testing.T) {
	cfg := &config.Config{}
	cfg.Ticket.Backend = "jira" // never registered in pickTicketBackend's switch

	fetcher, creator, desc := pickTicketBackend(context.Background(), cfg)
	assert.Nil(t, fetcher)
	assert.Nil(t, creator)
	assert.Empty(t, desc)
}

// TestGitHubIssueAdapter_FetchTranslatesFields pins the wiring
// boundary translation: github.IssueDetails fields must land on
// broker.TicketContent verbatim so the broker's task body
// rendering sees the same metadata it would from beads. Uses a
// stub runner so the test runs without gh on PATH.
func TestGitHubIssueAdapter_FetchTranslatesFields(t *testing.T) {
	runner := func(_ context.Context, _ string, _ ...string) ([]byte, error) {
		return []byte(`{"number":7,"title":"T","body":"B","state":"OPEN","assignees":[],"labels":[{"name":"x"}]}`), nil
	}
	inner := github.NewIssueClient("owner/repo", github.WithIssueRunner(runner))
	adapter := &githubIssueAdapter{inner: inner}

	got, err := adapter.Fetch(context.Background(), "gh-7")
	require.NoError(t, err)
	assert.Equal(t, "gh-7", got.ID, "ID must round-trip with the synthetic prefix")
	assert.Equal(t, "T", got.Title)
	assert.Equal(t, "B", got.Description)
	assert.Equal(t, []string{"x"}, got.Labels)
}

// TestGitHubIssueAdapter_CreateTranslatesRequest verifies the
// reverse direction: broker.TicketCreateRequest fields must reach
// github.IssueCreateRequest unchanged so a DEFER verdict files a
// follow-up ticket with the right title/body/labels/parent.
func TestGitHubIssueAdapter_CreateTranslatesRequest(t *testing.T) {
	var capturedTitle, capturedBody string
	var capturedLabels []string
	runner := func(_ context.Context, _ string, args ...string) ([]byte, error) {
		for i, a := range args {
			switch a {
			case "--title":
				if i+1 < len(args) {
					capturedTitle = args[i+1]
				}
			case "--body":
				if i+1 < len(args) {
					capturedBody = args[i+1]
				}
			case "--label":
				if i+1 < len(args) {
					capturedLabels = append(capturedLabels, args[i+1])
				}
			}
		}
		return []byte("https://github.com/owner/repo/issues/99\n"), nil
	}
	inner := github.NewIssueClient("owner/repo", github.WithIssueRunner(runner))
	adapter := &githubIssueAdapter{inner: inner}

	id, err := adapter.Create(context.Background(), broker.TicketCreateRequest{
		Title:    "Title",
		Body:     "Body",
		Labels:   []string{"a", "b"},
		ParentID: "gh-1",
	})
	require.NoError(t, err)
	assert.Equal(t, "gh-99", id, "created id must carry the synthetic prefix")
	assert.Equal(t, "Title", capturedTitle)
	assert.Contains(t, capturedBody, "Body")
	assert.Contains(t, capturedBody, "Discovered from: gh-1")
	assert.Equal(t, []string{"a", "b"}, capturedLabels)
}

// TestGitHubIssueAdapter_SatisfiesBrokerInterfaces is a compile-time
// assertion that the wiring adapter implements every ticket
// contract the broker depends on. A signature drift on any of the
// three interfaces fails this test at build time, before pipeline
// startup, just like the var _ guards already used elsewhere.
func TestGitHubIssueAdapter_SatisfiesBrokerInterfaces(t *testing.T) {
	var (
		_ broker.TicketFetcher = (*githubIssueAdapter)(nil)
		_ broker.TicketCloser  = (*githubIssueAdapter)(nil)
		_ broker.TicketCreator = (*githubIssueAdapter)(nil)
	)
}
