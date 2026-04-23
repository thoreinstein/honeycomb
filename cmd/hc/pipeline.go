package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/firebase/genkit/go/ai"
	"github.com/firebase/genkit/go/genkit"
	oai "github.com/firebase/genkit/go/plugins/compat_oai/openai"
	"github.com/openai/openai-go/option"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/coordinator"
	"github.com/theappiary/honeycomb/internal/engine"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/ticket/beads"
	"github.com/theappiary/honeycomb/internal/ticket/github"
	"github.com/theappiary/honeycomb/internal/worktree"
)

// PipelineSetup holds a fully wired broker ready for Submit + Run.
type PipelineSetup struct {
	Broker   *broker.Broker
	Config   *engine.PipelineConfig
	NNTPAddr string
	Cleanup  func() // closes Dolt DB connection and stops background goroutines
}

// SetupPipeline resolves the pipeline config, connects to Dolt, creates the
// broker with all wiring, and ensures NNTP newsgroups exist. The caller is
// responsible for calling Cleanup when done. If logFile is non-nil, child
// process stdout/stderr are directed there instead of inheriting the parent's.
func SetupPipeline(ctx context.Context, cfg *config.Config, mgr *substrate.Manager, logFile *os.File) (*PipelineSetup, error) {
	// Connect to Dolt for pipeline state persistence.
	var store broker.RunStore = &broker.NoopRunStore{}
	var db *sql.DB
	dbConn, err := sql.Open("mysql", mgr.DoltDSN())
	if err == nil {
		if pingErr := dbConn.PingContext(ctx); pingErr == nil {
			db = dbConn
			store = broker.NewDoltStore(db)
		} else {
			dbConn.Close() //nolint:errcheck
			hclog.FromContext(ctx).WarnContext(ctx, "Dolt unavailable, using in-memory store",
				hclog.KeyError, pingErr)
		}
	}

	nntpAddr := fmt.Sprintf("localhost:%d", cfg.NNTPPort)
	poster := &brokerPoster{addr: nntpAddr}

	setup, err := SetupPipelineWithDeps(ctx, cfg, mgr, logFile, store, poster, poster)
	if err != nil {
		if db != nil {
			db.Close() //nolint:errcheck
		}
		return nil, err
	}

	// Wrap cleanup to also close our local DB connection.
	innerCleanup := setup.Cleanup
	setup.Cleanup = func() {
		innerCleanup()
		if db != nil {
			db.Close() //nolint:errcheck
		}
	}

	return setup, nil
}

// SetupPipelineWithDeps is a variant of SetupPipeline that uses the provided
// store, poster, and fetcher instead of creating new ones. The poster and
// fetcher are passed separately (rather than via a single dual-interface
// parameter) so the helper honors both halves of the broker's NNTP contract
// explicitly and cannot be misused with a read-only or write-only backend.
func SetupPipelineWithDeps(ctx context.Context, cfg *config.Config, mgr *substrate.Manager, logFile *os.File, store broker.RunStore, poster broker.NNTPPoster, fetcher broker.NNTPFetcher) (*PipelineSetup, error) {
	// Resolve pipeline from .honeycomb/pipeline.toml or embedded default.
	eng := engine.New(cfg)
	workDir, err := os.Getwd()
	if err != nil {
		return nil, fmt.Errorf("get working directory: %w", err)
	}
	pc, err := eng.Resolve(workDir)
	if err != nil {
		return nil, fmt.Errorf("resolve pipeline: %w", err)
	}

	hclog.FromContext(ctx).InfoContext(ctx, "pipeline loaded",
		"name", pc.Name,
		"stages", len(pc.Stages),
		"entry", string(pc.Entry),
	)

	repo := filepath.Base(workDir)
	if err := validateRepoName(repo); err != nil {
		return nil, err
	}

	// Ensure NNTP newsgroups exist for every pipeline stage + knowledge +
	// any verbose-capture targets. Leafnode rejects POSTs to groups that
	// weren't provisioned via groupinfo, so every newsgroup the agent may
	// ever post to must be registered here — including the verbose
	// newsgroup for each stage that opts into capture.
	groups := pipelineNewsgroups(repo, pc.Order, eng.StageVerbose(pc))
	if err := mgr.EnsureNewsgroups(groups); err != nil {
		return nil, fmt.Errorf("ensure newsgroups: %w", err)
	}

	wtMgr := worktree.NewManager(workDir)

	// Substrate addresses for stage env vars.
	nntpAddr := fmt.Sprintf("localhost:%d", cfg.NNTPPort)

	procMgr := process.NewManager()
	if logFile != nil {
		procMgr = procMgr.WithOutput(logFile)
	}
	ticketFetcher := beads.NewClient(nil)

	b := broker.NewBroker(procMgr, pc.Order).
		WithEntry(pc.Entry).
		WithSuccessors(eng.Successors(pc)).
		WithRunStore(store).
		WithDataDir(cfg.DataDir).
		WithTicketFetcher(ticketFetcher).
		WithStageCommand(eng.StageCommand(pc)).
		WithRouteEvaluator(eng.RouteEvaluator(pc)).
		WithGateCommand(eng.GateCommand(pc)).
		WithWorktreeStages(eng.WorktreeStages(pc)).
		WithWorktreeManager(wtMgr).
		WithRepo(repo).
		WithNNTPPoster(poster).
		WithNNTPFetcher(fetcher).
		WithMaxRetries(eng.MaxRetries(pc)).
		WithStageRunner(eng.StageRunner(pc)).
		WithStageModel(eng.StageModel(pc)).
		WithStageVerbose(eng.StageVerbose(pc)).
		WithGateRunner(eng.GateRunner(pc)).
		WithGateModel(eng.GateModel(pc)).
		WithStageEndpoint(eng.StageEndpoint(pc)).
		WithGateEndpoint(eng.GateEndpoint(pc)).
		WithStagePrompt(eng.StagePrompt(pc)).
		WithGatePrompt(eng.GatePrompt(pc)).
		WithGateMode(eng.GateMode(pc)).
		WithGateCount(eng.GateCount(pc)).
		WithStageKnowledge(eng.StageKnowledge(pc)).
		WithWorktreeTTL(eng.WorktreeTTL(pc))

	// Auto-wire the local-first GitHub PR poller (hc-4ni.1) when the
	// working directory is a gh-accessible repo. Failures are logged
	// and skipped silently — PR polling is advisory, and a deployment
	// without gh on PATH should still boot the pipeline. The cascade-
	// configured interval/jitter/log-every values flow from the same
	// config struct the substrate settings come from, so an operator
	// edits `.honeycomb/config.toml` to retune polling without
	// touching code.
	//
	// The sink is constructed AFTER the broker so it can reference
	// b.Emit — PR events then appear on observer channels alongside
	// stage/gate events without a separate subscription path.
	if prPoller, prPollerDesc := buildPRPoller(ctx, cfg, store, b.Emit); prPoller != nil {
		b = b.WithPRPoller(prPoller).
			WithPRPollInterval(time.Duration(cfg.GitHub.PollIntervalSeconds) * time.Second).
			WithPRPollJitter(time.Duration(cfg.GitHub.JitterSeconds) * time.Second).
			WithPRPollRateLimitLogEvery(cfg.GitHub.RateLimitLogEvery).
			WithPRPollProbe(broker.NewPRRateLimitProbeAdapter(github.NewRateLimitProbe()))
		hclog.FromContext(ctx).InfoContext(ctx, "pr poller enabled", "repo", prPollerDesc)
	}

	// Genkit state shared between the coordinator (stage-routing
	// fallback) and the PR comments agent (LLM-backed triage). Both
	// features key on cfg.Coordinator.Model today — a single init
	// serves both so we don't pay for a second plugin registration or
	// drift on the provider-prefixed model name. When the model is
	// unset these stay zero, and the comments agent quietly uses the
	// conservative DeferTriager.
	var (
		genkitInstance *genkit.Genkit
		genkitModel    string
		genkitTimeout  time.Duration
	)

	// Initialize coordinator if configured.
	if cfg.Coordinator.Model != "" {
		apiKey := cfg.Coordinator.APIKey
		if apiKey == "" && cfg.Coordinator.Endpoint != "" {
			apiKey = "unused"
		}
		if apiKey == "" {
			return nil, fmt.Errorf("coordinator model %q requires HONEYCOMB_COORDINATOR_API_KEY (or set endpoint for local models)", cfg.Coordinator.Model)
		}
		plugin := &oai.OpenAI{APIKey: apiKey}
		if cfg.Coordinator.Endpoint != "" {
			plugin.Opts = []option.RequestOption{option.WithBaseURL(cfg.Coordinator.Endpoint)}
		}

		g := genkit.Init(ctx,
			genkit.WithDefaultModel(cfg.Coordinator.Model),
			genkit.WithPlugins(plugin),
		)

		// Genkit registers models under "openai/<name>". Ensure the model
		// name has the provider prefix so Genkit can resolve it, and use
		// the same resolved name for both DefineModel and the coordinator.
		modelName := cfg.Coordinator.Model
		if !strings.Contains(modelName, "/") {
			modelName = "openai/" + modelName
		}
		plugin.DefineModel(modelName, ai.ModelOptions{})

		timeoutSec := cfg.Coordinator.TimeoutSeconds
		if timeoutSec <= 0 {
			timeoutSec = 30
		}
		timeout := time.Duration(timeoutSec) * time.Second
		coord := coordinator.NewGenkitCoordinator(g, modelName, timeout, cfg.Coordinator.SystemPromptPath)
		b = b.WithCoordinator(coord)

		genkitInstance = g
		genkitModel = modelName
		genkitTimeout = timeout

		hclog.FromContext(ctx).InfoContext(ctx, "coordinator enabled",
			"model", cfg.Coordinator.Model)
	}

	// Wire the PR auto-opener when the prerequisites are met (real
	// RunStore + detectable GitHub repo). Observer attaches to the
	// broker via WithObserver so compound-success events flow to the
	// opener alongside any TUI observer; the opener's goroutine runs
	// until the setup's Cleanup func cancels it.
	var prAutoCancel context.CancelFunc
	var prAutoDone chan struct{}
	if opener, observer, openerDesc := buildPRAutoOpener(ctx, cfg, store, fetcher, wtMgr, b.Emit, repo); opener != nil {
		b = b.WithObserver(observer)

		// Derive a context that keeps the setup ctx's values (most
		// importantly the logger attached via hclog.NewContext) but
		// ignores its cancellation — a caller-provided timeout on
		// the setup ctx must not cut the goroutine short. The
		// Cleanup closure handles shutdown explicitly via the
		// cancel returned below.
		openerCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		prAutoCancel = cancel
		prAutoDone = make(chan struct{})
		go func() {
			defer close(prAutoDone)
			_ = opener.Run(openerCtx)
		}()
		hclog.FromContext(ctx).InfoContext(ctx, "pr auto-opener enabled", "repo", openerDesc)
	}

	// Wire the PR Comments Agent when the prerequisites are met
	// (real RunStore + detectable GitHub repo + working beads
	// binary). Mirrors the auto-opener pattern: attach a dedicated
	// observer to the broker, run the agent on a ctx that outlives
	// the setup ctx's cancellation, and stop it from Cleanup.
	//
	// Triager selection: when a coordinator model is configured the
	// builder wires a GenkitTriager (LLM-backed, fail-conservative
	// with a DeferTriager fallback); otherwise it stays on the plain
	// DeferTriager so operators without an API key still get the
	// follow-up-ticket behaviour and idempotent event handling.
	triager := buildCommentTriager(ctx, cfg, genkitInstance, genkitModel, genkitTimeout)
	var prCommentsCancel context.CancelFunc
	var prCommentsDone chan struct{}
	if agent, observer, agentDesc := buildPRCommentsAgent(ctx, cfg, store, fetcher, wtMgr, repo, triager); agent != nil {
		b = b.WithObserver(observer)
		agentCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		prCommentsCancel = cancel
		prCommentsDone = make(chan struct{})
		go func() {
			defer close(prCommentsDone)
			_ = agent.Run(agentCtx)
		}()
		hclog.FromContext(ctx).InfoContext(ctx, "pr comments agent enabled", "repo", agentDesc)
	}

	// Wire the MergeCleanupAgent (hc-4ni.5) when the prerequisites are
	// met. Mirrors the other agents' wiring shape: dedicated observer,
	// detached ctx so setup-ctx cancellation doesn't kill mid-cleanup
	// subprocesses, blocking Cleanup that waits for the goroutine to
	// drain. Ordered last in the cancel sequence so any EventPRMerged
	// that lands during shutdown still has an agent to consume it.
	//
	// Pass the same ticketFetcher wired into the broker so the
	// MergeCleanupAgent's closer selection sees it and can reuse the
	// same client instance when it satisfies broker.TicketCloser. See
	// buildMergeCleanupAgent for the reasoning — fetcher and closer
	// must be paired by backend, not chosen independently.
	var mergeCleanupCancel context.CancelFunc
	var mergeCleanupDone chan struct{}
	if agent, observer, agentDesc := buildMergeCleanupAgent(ctx, cfg, store, fetcher, poster, ticketFetcher, wtMgr, b.Emit, repo); agent != nil {
		b = b.WithObserver(observer)
		agentCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		mergeCleanupCancel = cancel
		mergeCleanupDone = make(chan struct{})
		go func() {
			defer close(mergeCleanupDone)
			_ = agent.Run(agentCtx)
		}()
		hclog.FromContext(ctx).InfoContext(ctx, "merge cleanup agent enabled", "repo", agentDesc)
	}

	cleanup := func() {
		// Stop background goroutines cleanly so their "stopped" log
		// lines fire in order and shutdown stays predictable. Each
		// agent owns its own Observer — the broker fans events out
		// independently, so neither channel feeds the other — but
		// cancelling the auto-opener first still reduces the window
		// in which new compound-completion events could land while
		// the comments agent is shutting down. Each cancel is
		// followed by a blocking receive on the goroutine's done
		// channel so the function returns only after every
		// auto-opener / comments-agent / cleanup-agent invocation
		// has finished.
		if prAutoCancel != nil {
			prAutoCancel()
			<-prAutoDone
		}
		if prCommentsCancel != nil {
			prCommentsCancel()
			<-prCommentsDone
		}
		if mergeCleanupCancel != nil {
			mergeCleanupCancel()
			<-mergeCleanupDone
		}
	}

	return &PipelineSetup{
		Broker:   b,
		Config:   pc,
		NNTPAddr: nntpAddr,
		Cleanup:  cleanup,
	}, nil
}

// buildPRAutoOpener assembles a broker.PRAutoOpener + companion Observer
// when the conditions for auto-opening a PR are met. Returns
// (nil, nil, "") when the feature should be disabled — specifically:
//   - The RunStore is a NoopRunStore (no persistence → no StageHistory
//     → no article bodies → a useless PR body).
//   - github.DetectRepo fails (not a gh-accessible checkout, gh missing).
//
// The third return is a human-readable repo descriptor for the startup
// log; callers should not use it for anything else.
//
// Dependencies are injected so tests can swap the worktree manager and
// NNTP fetcher without a real substrate. The repoName is the short
// newsgroup-repo slug (not owner/repo) — the opener uses it for
// knowledge-fetch calls; the gh binding uses the owner/repo form
// internally via the github.Client we construct here.
func buildPRAutoOpener(ctx context.Context, cfg *config.Config, store broker.RunStore, fetcher broker.NNTPFetcher, wtMgr *worktree.Manager, emit func(broker.BrokerEvent), repoName string) (*broker.PRAutoOpener, *broker.Observer, string) {
	logger := hclog.FromContext(ctx)

	if _, noop := store.(*broker.NoopRunStore); noop || store == nil {
		logger.InfoContext(ctx, "pr auto-opener disabled: no RunStore configured")
		return nil, nil, ""
	}
	if fetcher == nil {
		logger.InfoContext(ctx, "pr auto-opener disabled: no NNTPFetcher configured")
		return nil, nil, ""
	}
	if wtMgr == nil {
		logger.InfoContext(ctx, "pr auto-opener disabled: no worktree manager configured")
		return nil, nil, ""
	}

	detectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ghRepo, err := github.DetectRepo(detectCtx)
	if err != nil {
		logger.InfoContext(ctx, "pr auto-opener disabled: repo not detected",
			hclog.KeyError, err)
		return nil, nil, ""
	}

	observer := broker.NewObserver(64)
	ghClient := github.NewClient(ghRepo)
	opener, err := broker.NewPRAutoOpener(
		observer,
		store,
		fetcher,
		wtMgr,
		ghClient,
		emit,
		repoName,
	)
	if err != nil {
		logger.InfoContext(ctx, "pr auto-opener disabled: construction failed",
			hclog.KeyError, err)
		return nil, nil, ""
	}
	_ = cfg // reserved: future per-repo base/ticket-prefix wiring
	return opener, observer, ghRepo
}

// buildPRCommentsAgent wires a broker.PRCommentsAgent plus its
// companion Observer when the prerequisites are met. Returns
// (nil, nil, "") when the feature should be disabled — specifically
// when the RunStore is a NoopRunStore, the worktree manager is
// missing, or `gh` can't detect a repo for the current checkout.
//
// The third return value is a human-readable repo descriptor for
// the startup log. Callers should not interpret it for anything
// else.
//
// `triager` is the Triager selected by the outer wiring (typically
// buildCommentTriager): a GenkitTriager when a coordinator model is
// configured, a DeferTriager otherwise. A nil triager falls back to
// DeferTriager so this helper can still be called from tests that
// don't care about triage behaviour.
//
// The CodeFixer runs a stub subagent command for now — running a
// real LLM-backed editor subprocess requires assembly of an NNTP
// assignment article and is out of scope for this change. The
// current wiring is **fail-closed**, not a no-op confirmation path:
// placeholderCodeFixRunner returns an error so SubagentCodeFixer
// aborts before commit+push (see its doc-comment for the reason
// dirty-worktree auto-commit is the failure mode to prevent).
// When triage lands on APPLY (only possible with the GenkitTriager
// wired in) the runner aborts before any commit, so APPLY remains
// a no-op reviewer path today; once a real subagent runner lands,
// APPLY verdicts will actually modify the worktree.
func buildPRCommentsAgent(ctx context.Context, cfg *config.Config, store broker.RunStore, fetcher broker.NNTPFetcher, wtMgr *worktree.Manager, repoName string, triager broker.Triager) (*broker.PRCommentsAgent, *broker.Observer, string) {
	logger := hclog.FromContext(ctx)

	if _, noop := store.(*broker.NoopRunStore); noop || store == nil {
		logger.InfoContext(ctx, "pr comments agent disabled: no RunStore configured")
		return nil, nil, ""
	}
	if fetcher == nil {
		logger.InfoContext(ctx, "pr comments agent disabled: no NNTPFetcher configured")
		return nil, nil, ""
	}
	if wtMgr == nil {
		logger.InfoContext(ctx, "pr comments agent disabled: no worktree manager configured")
		return nil, nil, ""
	}

	// The shipping DeferTriager creates a follow-up ticket for every
	// handled comment, so a missing or broken `bd` binary would fail
	// every dispatch and the same event would retry on every poller
	// tick — a steady stream of WARN lines with no reviewer reply.
	// Probe once at wiring time and disable the agent silently when
	// bd isn't on PATH. Same fail-open posture as the other builder
	// guards; operators who don't use beads simply never see the
	// agent boot. A follow-up could degrade DEFER → REPLY here
	// instead of disabling entirely, but that's a behavioural change
	// to think about separately.
	if _, err := exec.LookPath("bd"); err != nil {
		logger.InfoContext(ctx, "pr comments agent disabled: bd binary not found on PATH",
			hclog.KeyError, err)
		return nil, nil, ""
	}

	detectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ghRepo, err := github.DetectRepo(detectCtx)
	if err != nil {
		logger.InfoContext(ctx, "pr comments agent disabled: repo not detected",
			hclog.KeyError, err)
		return nil, nil, ""
	}

	// Construct the code fixer with a placeholder runner (see
	// placeholderCodeFixRunner for the fail-closed rationale) and
	// the default exec-based commit runner. Since the shipping
	// Triager is DeferTriager, the APPLY path is never reached in
	// production today — the runner exists to keep the invariant
	// holding for the moment an LLM-backed Triager swaps in before
	// the real runner lands.
	fixer, err := broker.NewSubagentCodeFixer(wtMgr, placeholderCodeFixRunner, broker.DefaultCommitRunner())
	if err != nil {
		logger.InfoContext(ctx, "pr comments agent disabled: fixer construction failed",
			hclog.KeyError, err)
		return nil, nil, ""
	}

	ghClient := github.NewClient(ghRepo)
	tickets := &beadsTicketCreator{inner: beads.NewClient(nil)}
	// Fall back to DeferTriager when the outer wiring didn't select
	// an LLM-backed triager (e.g. no coordinator model, or a test that
	// explicitly omits one). Keeps the constructor's nil-guard at bay
	// and matches the pre-LLM behaviour operators are already
	// deployed against.
	if triager == nil {
		triager = &broker.DeferTriager{}
	}

	observer := broker.NewObserver(64)
	agent, err := broker.NewPRCommentsAgent(
		observer,
		store,
		fetcher,
		triager,
		ghClient,
		tickets,
		fixer,
		repoName,
	)
	if err != nil {
		logger.InfoContext(ctx, "pr comments agent disabled: construction failed",
			hclog.KeyError, err)
		return nil, nil, ""
	}
	_ = cfg // reserved: future per-repo max-iterations / labels wiring
	return agent, observer, ghRepo
}

// buildCommentTriager picks the Triager implementation for the PR
// Comments Agent based on whether the outer wiring produced a usable
// Genkit instance + model. Extracted so the selection is directly
// unit-testable without constructing a full pipeline.
//
// Selection rules:
//
//   - g != nil AND model != "" → GenkitTriager (LLM-backed) with a
//     DeferTriager fallback, wrapped in a DisableApplyTriager so any
//     APPLY verdict is demoted to DEFER until the CodeFixer is out
//     of placeholder mode (see buildPRCommentsAgent for the fixer
//     rationale). The prompt path points at
//     `<repo_root>/.honeycomb/prompts/pr-comment.md` when cfg.RepoRoot
//     is set; when it isn't (greenfield invocation, tests), the path
//     stays empty and the triager reads the embedded default.
//   - Otherwise → DeferTriager. Matches the pre-LLM behaviour so an
//     operator without an API key still gets follow-up-ticket tracking
//     and idempotent event handling. No clamp needed since
//     DeferTriager never emits APPLY.
//
// The APPLY-demotion wrapper is applied uniformly around every
// LLM-backed triager to keep the agent's dispatch path safe: a
// successful APPLY would hit `placeholderCodeFixRunner`, which always
// errors, and PRCommentsAgent.handleEvent treats dispatch errors as
// "retry on the next poller tick" without marking the comment
// processed — a deterministic retry storm. The clamp keeps the
// idempotency contract intact without changing the Triager interface
// or the agent's loop logic.
//
// The timeout arg is consumed as-is; callers are responsible for
// choosing a sensible default (SetupPipelineWithDeps mirrors the
// coordinator's 30s when the config doesn't override it).
func buildCommentTriager(ctx context.Context, cfg *config.Config, g *genkit.Genkit, model string, timeout time.Duration) broker.Triager {
	logger := hclog.FromContext(ctx)
	if g == nil || strings.TrimSpace(model) == "" {
		logger.InfoContext(ctx, "pr comments: using DeferTriager (no coordinator model configured)")
		return &broker.DeferTriager{}
	}
	var promptPath string
	if root := strings.TrimSpace(cfg.RepoRoot); root != "" {
		promptPath = filepath.Join(root, ".honeycomb", "prompts", "pr-comment.md")
	}
	logger.InfoContext(ctx, "pr comments: using GenkitTriager with APPLY demotion",
		"model", model, "prompt_override", promptPath)
	genkitTriager := &broker.GenkitTriager{
		Genkit:     g,
		Model:      model,
		Timeout:    timeout,
		PromptPath: promptPath,
		Fallback:   &broker.DeferTriager{},
	}
	// Wrap in DisableApplyTriager so an LLM-proposed APPLY gets
	// demoted to DEFER before it reaches the agent's dispatch loop.
	// Remove this wrapper when placeholderCodeFixRunner is replaced
	// with a production-grade subagent runner.
	return &broker.DisableApplyTriager{
		Inner: genkitTriager,
	}
}

// buildMergeCleanupAgent assembles a broker.MergeCleanupAgent plus its
// companion Observer when the prerequisites are met. Returns
// (nil, nil, "") when the feature should be disabled — specifically:
//   - The RunStore is a NoopRunStore: the agent's entire state machine
//     depends on persisted CleanupState markers, and a restart under
//     NoopRunStore would redo every phase on every EventPRMerged.
//   - The NNTPFetcher is nil: Phase 2 cannot verify the compound
//     article without it, and disabling rather than booting a
//     partly-capable agent keeps the operator expectations clear.
//   - The worktree manager is nil: Phase 3 has nothing to reap.
//
// The TicketCloser MUST be the same backend as the TicketFetcher
// that fed this run's ticket IDs — a closer keyed on a different
// tracker would try to dispatch a beads-shaped ID to `gh issue
// close` (or vice versa) and fail permanently. We achieve that by
// reusing the ticketFetcher itself when it also satisfies
// broker.TicketCloser (both *beads.Client and *github.Client do).
// If the fetcher cannot close, Phase 1 is a no-op; we deliberately
// do NOT probe PATH for a second tracker, because the fetcher's
// backend is the source of truth for ticket ID shape.
//
// The third return value is a human-readable descriptor for the
// startup log; callers should not interpret it for anything else.
func buildMergeCleanupAgent(ctx context.Context, cfg *config.Config, store broker.RunStore, nntpFetcher broker.NNTPFetcher, poster broker.NNTPPoster, ticketFetcher broker.TicketFetcher, wtMgr *worktree.Manager, emit func(broker.BrokerEvent), repoName string) (*broker.MergeCleanupAgent, *broker.Observer, string) {
	logger := hclog.FromContext(ctx)

	if _, noop := store.(*broker.NoopRunStore); noop || store == nil {
		logger.InfoContext(ctx, "merge cleanup agent disabled: no RunStore configured")
		return nil, nil, ""
	}
	if nntpFetcher == nil {
		logger.InfoContext(ctx, "merge cleanup agent disabled: no NNTPFetcher configured")
		return nil, nil, ""
	}
	if wtMgr == nil {
		logger.InfoContext(ctx, "merge cleanup agent disabled: no worktree manager configured")
		return nil, nil, ""
	}

	closer, closerDesc := pickTicketCloser(ctx, ticketFetcher)

	observer := broker.NewObserver(64)
	opts := []broker.MergeCleanupOption{}
	if closer != nil {
		opts = append(opts, broker.WithMergeCleanupTicketCloser(closer))
	}
	if poster != nil {
		opts = append(opts, broker.WithMergeCleanupPoster(poster))
	}
	agent, err := broker.NewMergeCleanupAgent(observer, store, nntpFetcher, wtMgr, emit, repoName, opts...)
	if err != nil {
		logger.InfoContext(ctx, "merge cleanup agent disabled: construction failed",
			hclog.KeyError, err)
		return nil, nil, ""
	}
	_ = cfg // reserved: future per-repo overrides (e.g., skip-ticket-close for read-only trackers)
	return agent, observer, closerDesc
}

// pickTicketCloser returns the TicketCloser paired with the given
// TicketFetcher. The pipeline's TicketFetcher is the source of truth
// for which ticket backend issues the IDs carried on every run, so
// the closer MUST use the same backend: a beads-issued ID passed to
// `gh issue close` (or vice versa) would fail permanently, and an
// independent PATH-probe for gh/bd would silently pick the wrong
// backend whenever both tools happen to be installed alongside the
// "other" tracker — the exact regression surfaced by the review.
//
// The contract is: if the fetcher itself satisfies TicketCloser (both
// *beads.Client and *github.Client do; the compile-time guards live in
// pipeline.go's `var _ ...` block and in the beads package), reuse the
// same instance. Otherwise Phase 1 becomes a no-op and the startup log
// says so at INFO. The second return is a short descriptor for the
// startup log; callers should not interpret it for anything else.
//
// Split out of buildMergeCleanupAgent so the selection is directly
// unit-testable without constructing a full agent + worktree manager.
func pickTicketCloser(ctx context.Context, ticketFetcher broker.TicketFetcher) (broker.TicketCloser, string) {
	logger := hclog.FromContext(ctx)
	if ticketFetcher == nil {
		logger.InfoContext(ctx, "merge cleanup agent: no ticket fetcher configured; Phase 1 will be a no-op")
		return nil, "none"
	}
	tc, ok := ticketFetcher.(broker.TicketCloser)
	if !ok {
		logger.InfoContext(ctx,
			"merge cleanup agent: ticket fetcher does not implement TicketCloser; Phase 1 will be a no-op",
			"fetcher_type", fmt.Sprintf("%T", ticketFetcher))
		return nil, "none"
	}
	return tc, fmt.Sprintf("%T", ticketFetcher)
}

// mergeCleanupAgentWorktreeGuard is a compile-time assertion that
// *worktree.Manager satisfies the narrow WorktreeReaper contract the
// MergeCleanupAgent depends on. Catches signature drift at build time
// so the build breaks here instead of at runtime wiring.
var _ broker.WorktreeReaper = (*worktree.Manager)(nil)

// beadsTicketCreator adapts a *beads.Client to
// broker.TicketCreator. The broker package defines its own narrow
// TicketCreateRequest so the ticket/beads package doesn't have to
// import internal/broker for the type; the adapter handles the
// translation and lives at the wiring boundary.
type beadsTicketCreator struct {
	inner *beads.Client
}

func (a *beadsTicketCreator) Create(ctx context.Context, req broker.TicketCreateRequest) (string, error) {
	return a.inner.Create(ctx, beads.CreateRequest{
		Title:    req.Title,
		Body:     req.Body,
		Labels:   req.Labels,
		ParentID: req.ParentID,
	})
}

// prCommentsGuards pin the production types to the consumer-side
// interfaces the agent and fixer depend on. A drift in any of these
// signatures breaks the build here instead of at pipeline startup.
var (
	_ broker.PRCommentReplier = (*github.Client)(nil)
	_ broker.CodeFixGitClient = (*worktree.Manager)(nil)
	_ broker.TicketCreator    = (*beadsTicketCreator)(nil)
)

// placeholderCodeFixRunner is the production CodeFixRunner wired into
// PRCommentsAgent until a real subagent-driven implementation lands.
// It MUST fail closed: returning nil would report "success without
// edits" to SubagentCodeFixer, and because the runner is paired with
// DefaultCommitRunner any pre-existing dirty worktree state — left
// behind by a stage retry, an earlier compound run, or a human poking
// at the branch — would get swept into a commit and pushed under the
// placeholder's name. That would be both surprising and incorrect.
// The explicit error keeps APPLY safe today (the Triager ships as
// DeferTriager so APPLY is never reached), and keeps it safe for the
// moment an LLM-backed Triager gets swapped in before the real runner
// lands.
//
// Extracted to a package-level function so a test can assert the
// fail-closed contract without spinning up the full pipeline.
func placeholderCodeFixRunner(ctx context.Context, args broker.CodeFixRunnerArgs) error {
	hclog.FromContext(ctx).WarnContext(ctx,
		"pr comments agent: code fix requested but subagent runner is a placeholder; apply is disabled",
		"prompt_preview", placeholderPromptPreview(args.Prompt),
		"prompt_length", len(args.Prompt),
		"path", args.CommentPath, "line", args.CommentLine,
	)
	return fmt.Errorf("pr comments agent code-fix runner is a placeholder; refusing to apply changes")
}

// placeholderPromptPreview returns a short leading slice of the fix
// prompt for log context. The full prompt is reviewer-provided text
// that can be long and occasionally contains snippets operators
// haven't chosen to publish — logging only a preview plus the length
// keeps the "something arrived here" signal without dumping the body
// verbatim into structured logs.
func placeholderPromptPreview(prompt string) string {
	const maxPreview = 200
	if len(prompt) <= maxPreview {
		return prompt
	}
	return prompt[:maxPreview] + "…"
}

// prAutoOpenerGuard is a compile-time assertion that *worktree.Manager
// satisfies the narrow Push contract broker.PRAutoOpener depends on.
// If the worktree API ever diverges, the build breaks here instead of
// at pipeline startup.
var _ broker.PRAutoOpenerGitClient = (*worktree.Manager)(nil)

// prAutoOpenerGuardGH mirrors the guard above for the gh side: the
// production github.Client must expose ListPRs and CreatePR with the
// exact shape broker.PRAutoOpenerGithubClient declares.
var _ broker.PRAutoOpenerGithubClient = (*github.Client)(nil)

// ticketCloserGuardGH pins the broker.TicketCloser contract on the
// production github.Client used by MergeCleanupAgent (hc-4ni.5). The
// guard lives here rather than in internal/ticket/github/ because
// the broker package already imports github, so importing broker
// back into github would close a dependency cycle. An interface
// drift (parameter rename, signature change) fails the build here
// before wiring time.
var _ broker.TicketCloser = (*github.Client)(nil)

// buildPRPoller attempts to construct a broker.PRPoller for the
// current repo. Returns (nil, "") when polling should be disabled —
// for example if gh is missing, the checkout has no GitHub remote,
// or the NoopRunStore is in effect (no persistence means no
// idempotent cold-start anchor for the poller). The caller treats
// both return values as advisory; successful wiring surfaces the
// detected `owner/repo` slug in the second return so the startup
// log can report which repo polling is tracking.
//
// The `emit` callback wires the poller's PR events into the broker's
// observer fan-out. Passing b.Emit (the broker's public entry point)
// means PR events appear on the same observer channels that stage
// and gate events use, without a separate subscription path.
//
// Failures are logged at INFO (not WARN or ERROR) because PR polling
// is optional — operators running Honeycomb against non-GitHub ticket
// systems or offline environments legitimately do not want the
// poller, and a WARN would create alert noise in those deployments.
func buildPRPoller(ctx context.Context, cfg *config.Config, store broker.RunStore, emit func(broker.BrokerEvent)) (broker.PRPoller, string) {
	logger := hclog.FromContext(ctx)

	// Without a real RunStore the poller has nothing to persist into,
	// and every cold-start would re-announce every historical PR
	// comment. Skip silently when Dolt is unavailable.
	if _, noop := store.(*broker.NoopRunStore); noop || store == nil {
		logger.InfoContext(ctx, "pr poller disabled: no RunStore configured")
		return nil, ""
	}

	detectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	repo, err := github.DetectRepo(detectCtx)
	if err != nil {
		logger.InfoContext(ctx, "pr poller disabled: repo not detected",
			hclog.KeyError, err)
		return nil, ""
	}

	client := github.NewClient(repo)
	// broker.PRPollerSink directly satisfies github.StateSink (its
	// ActiveRuns and Notify methods have the exact signatures the
	// interface requires). No bridge adapter is needed here since the
	// refactor collapsed the old EmitEvent/SaveState pair into a
	// single Notify call on the sink.
	sink := broker.NewPRPollerSink(store, emit)
	poller := github.NewPoller(client, sink)
	_ = cfg // reserved: future per-stage / per-repo tuning
	return poller, repo
}

// pipelineNewsgroups returns the full set of newsgroups the broker and agents
// may post to during a pipeline run: one primary group per stage, the shared
// knowledge group, and an additional verbose group for every stage that opts
// into verbose capture. Leafnode refuses POSTs to unprovisioned groups, so
// any stage with verbose=true whose verbose newsgroup is missing from this
// list will silently fail to persist its deliberation artifact.
//
// verboseFor resolves the verbose flag for a stage; it is typically the
// result of engine.StageVerbose(pc) but is parameterised so tests can
// exercise this function without constructing an Engine.
func pipelineNewsgroups(repo string, stages []protocol.Stage, verboseFor func(protocol.Stage) bool) []string {
	// Worst case: every stage emits both a primary and a verbose group,
	// plus the shared knowledge group.
	groups := make([]string, 0, 2*len(stages)+1)
	for _, stage := range stages {
		groups = append(groups, protocol.Newsgroup(repo, stage))
		if verboseFor != nil && verboseFor(stage) {
			groups = append(groups, protocol.VerboseNewsgroup(repo, stage))
		}
	}
	groups = append(groups, protocol.KnowledgeNewsgroup(repo))
	return groups
}
