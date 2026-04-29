package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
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
	"github.com/theappiary/honeycomb/internal/knowledge"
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
	// Store is the RunStore wired into the Broker. Exposed separately
	// so the daemon can reach the persistence layer directly for
	// boot-time tasks (e.g. rehydration) without calling back through
	// the broker.
	Store broker.RunStore
	// WTMgr is the worktree.Manager wired into the Broker, exposed so
	// callers (TUI, control poller) can probe worktree existence
	// without holding a broker reference. Specifically, the
	// coordinator's get_run tool reads it to compute the resurrectable
	// flag and the TUI's terminal-run handlers query it before
	// attempting AdoptRunByID. Always non-nil after a successful
	// SetupPipelineWithDeps; the manager points at <cwd>/.worktrees.
	WTMgr *worktree.Manager
	// Repo is the validated newsgroup-safe repo slug derived from the
	// invocation cwd (filepath.Base(os.Getwd())). Provisioning of every
	// pipeline newsgroup uses this exact slug, so any consumer that
	// needs to look up the same groups (the control poller in cmdUp,
	// for example) MUST read it from here rather than re-deriving from
	// cfg.RepoRoot — running from a subdirectory of the repo would
	// produce a different basename and the consumer would point at a
	// group that was never provisioned (411 GROUP failures).
	Repo    string
	Cleanup func() // closes Dolt DB connection and stops background goroutines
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

	// The worktree manager must be rooted at the main checkout, NOT at
	// the operator's CWD. SetupPipelineWithDeps may be invoked from a
	// linked worktree (e.g. an operator running `hc daemon` inside a
	// .worktrees/<branch> directory while reviewing a feature branch);
	// in that case os.Getwd points at the linked worktree, and Phase 4
	// of MergeCleanupAgent (SyncMain — `git checkout main && git pull
	// --ff-only origin main`) would sync the linked worktree instead of
	// the host repository's main checkout. mainRepoRoot resolves the
	// host main checkout via `git rev-parse --git-common-dir` (the same
	// helper newWorktreeManagerFromCWD uses for `hc worktree ls/gc`),
	// so both pipeline and CLI worktree paths share one resolver.
	mainRoot, err := mainRepoRoot(ctx, workDir)
	if err != nil {
		return nil, fmt.Errorf("resolve main worktree root: %w", err)
	}
	wtMgr := worktree.NewManager(mainRoot)

	// Substrate addresses for stage env vars.
	nntpAddr := fmt.Sprintf("localhost:%d", cfg.NNTPPort)

	procMgr := process.NewManager()
	if logFile != nil {
		procMgr = procMgr.WithOutput(logFile)
	}
	// Select the ticket-tracker adapter based on cfg.Ticket.Backend.
	// pickTicketBackend returns nil for both fetcher and creator when
	// the configured backend's prerequisites aren't met — the broker
	// then runs without ticket-body re-fetch and the comment / check-
	// fix agents skip themselves the same way the legacy bd-only path
	// did, preserving fail-open boot semantics across backends.
	ticketFetcher, ticketCreator, ticketBackendDesc := pickTicketBackend(ctx, cfg)
	if ticketFetcher != nil {
		hclog.FromContext(ctx).InfoContext(ctx, "ticket backend wired",
			"backend", cfg.Ticket.Backend, "client", ticketBackendDesc)
	}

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
		WithStageKind(eng.StageKind(pc)).
		WithStageObservationEvent(eng.StageObservationEvent(pc)).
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
	if opener, observer, openerDesc := buildPRAutoOpener(ctx, cfg, store, fetcher, ticketFetcher, wtMgr, b.Emit, repo); opener != nil {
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

	// Shared per-RunID worktree lock. Both PRCommentsAgent and
	// PRCheckFixAgent acquire the same *KeyedLocker before invoking
	// their CodeFixer — without a shared lock, two agents running
	// in parallel against the same run's worktree would race
	// claudeCodeFixRunner's `git status --porcelain` invariant: one
	// agent's mid-flight edits would look like a dirty worktree to
	// the other and abort the second commit. Constructed here (not
	// inside either builder) so the same instance reaches both
	// agents — a per-builder lock would be functionally a no-op
	// because each agent would hold its own private mutex.
	worktreeLocker := broker.NewKeyedLocker()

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
	// APPLY verdicts from the GenkitTriager now flow through to
	// claudeCodeFixRunner end-to-end — the previous
	// DisableApplyTriager clamp has been lifted.
	triager := buildCommentTriager(ctx, cfg, genkitInstance, genkitModel, genkitTimeout, b.Emit)
	var prCommentsCancel context.CancelFunc
	var prCommentsDone chan struct{}
	if agent, observer, agentDesc := buildPRCommentsAgent(ctx, cfg, store, fetcher, wtMgr, repo, triager, worktreeLocker, ticketCreator, b.Emit); agent != nil {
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

	// Wire the PR Check-Fix Agent: terminal CI-failure events flow
	// into the same triage → fix → ticket pipeline as PR comments,
	// but the trigger is `pr_status_check` and the input is the
	// failed-job log payload (not a reviewer comment). Same
	// dependency posture as the comments agent: real RunStore,
	// detectable repo, beads on PATH for follow-up-ticket creation.
	// Shares worktreeLocker with the comments agent so the two
	// cannot interleave commits on the same run.
	var prCheckFixCancel context.CancelFunc
	var prCheckFixDone chan struct{}
	if agent, observer, agentDesc := buildPRCheckFixAgent(ctx, cfg, store, wtMgr, repo, triager, worktreeLocker, ticketCreator, b.Emit); agent != nil {
		b = b.WithObserver(observer)
		agentCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		prCheckFixCancel = cancel
		prCheckFixDone = make(chan struct{})
		go func() {
			defer close(prCheckFixDone)
			_ = agent.Run(agentCtx)
		}()
		hclog.FromContext(ctx).InfoContext(ctx, "pr check-fix agent enabled", "repo", agentDesc)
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

	// Wire the knowledge indexer + semantic searcher when the operator
	// has configured a knowledge.embedder_model in their config
	// cascade. The features are linked: the indexer populates the
	// store the searcher reads from, so disabling either disables the
	// other. A missing model leaves Broker.knowledgeSearcher nil and
	// the broker's prior-art path defaults to the recency-based fetch.
	var knowledgeIndexerCancel context.CancelFunc
	var knowledgeIndexerDone chan struct{}
	var knowledgeStore knowledge.VectorStore
	if indexer, observer, store, indexerDesc := buildKnowledgeIndexer(ctx, cfg, fetcher, b); indexer != nil {
		knowledgeStore = store
		b = b.WithObserver(observer)
		idxCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		knowledgeIndexerCancel = cancel
		knowledgeIndexerDone = make(chan struct{})
		go func() {
			defer close(knowledgeIndexerDone)
			_ = indexer.Run(idxCtx)
		}()
		hclog.FromContext(ctx).InfoContext(ctx, "knowledge indexer enabled", "config", indexerDesc)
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
		if prCheckFixCancel != nil {
			prCheckFixCancel()
			<-prCheckFixDone
		}
		if mergeCleanupCancel != nil {
			mergeCleanupCancel()
			<-mergeCleanupDone
		}
		if knowledgeIndexerCancel != nil {
			knowledgeIndexerCancel()
			<-knowledgeIndexerDone
		}

		// Terminal cleanup of the knowledge store. Closing the store
		// releases any resources (file handles, DB connections) used
		// for persistence. Sequenced after the indexer shutdown to
		// ensure no background Upsert is in flight. A Close failure
		// here typically indicates a stuck file handle or DB
		// connection — surface it on stderr so the operator can see
		// it; the structured logger may already be drained by the
		// time cleanup runs.
		if knowledgeStore != nil {
			if err := knowledgeStore.Close(); err != nil {
				fmt.Fprintf(os.Stderr, "warning: failed to close knowledge store: %v\n", err)
			}
		}
	}

	return &PipelineSetup{
		Broker:   b,
		Config:   pc,
		NNTPAddr: nntpAddr,
		Store:    store,
		WTMgr:    wtMgr,
		Repo:     repo,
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
func buildPRAutoOpener(ctx context.Context, cfg *config.Config, store broker.RunStore, fetcher broker.NNTPFetcher, ticketFetcher broker.TicketFetcher, wtMgr *worktree.Manager, emit func(broker.BrokerEvent), repoName string) (*broker.PRAutoOpener, *broker.Observer, string) {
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
		broker.WithPRAutoOpenerTicketFetcher(ticketFetcher),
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
// The CodeFixer wires claudeCodeFixRunner — a production
// CodeFixRunner that shells out to the `claude` CLI with `-p
// --dangerously-skip-permissions` and requires a clean worktree
// before spawning the subagent. See the runner's doc-comment for
// the clean-worktree invariant and how the scoped prompt is built
// from the PR comment's file/line context.
//
// APPLY verdicts from the GenkitTriager flow through to
// claudeCodeFixRunner end-to-end: the previous DisableApplyTriager
// clamp in buildCommentTriager has been removed, so an LLM
// proposing APPLY will actually modify the worktree via the
// runner. The clean-worktree invariant on claudeCodeFixRunner
// remains the last line of defence against accidental sweeps of
// unrelated dirty state into the auto-commit.
func buildPRCommentsAgent(ctx context.Context, cfg *config.Config, store broker.RunStore, fetcher broker.NNTPFetcher, wtMgr *worktree.Manager, repoName string, triager broker.Triager, locker *broker.KeyedLocker, tickets broker.TicketCreator, emit func(broker.BrokerEvent)) (*broker.PRCommentsAgent, *broker.Observer, string) {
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
	// handled comment, so a missing TicketCreator would fail every
	// dispatch and the same event would retry on every poller tick —
	// a steady stream of WARN lines with no reviewer reply. The
	// caller (SetupPipelineWithDeps) selects the configured backend
	// via pickTicketBackend; a nil tickets here means the backend's
	// prerequisites failed at boot (binary missing, repo undetectable
	// for github, etc.) and the agent must skip to preserve fail-
	// open semantics across backends.
	if tickets == nil {
		backend := "unknown"
		if cfg != nil {
			backend = cfg.Ticket.Backend
		}
		logger.InfoContext(ctx, "pr comments agent disabled: ticket backend unavailable", "backend", backend)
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

	// Resolve the gh CLI's authenticated user so the agent can drop
	// events authored by its own token (the self-author gate). A
	// failed lookup must not block boot — without filtering, the
	// agent burns triage budget on its own replies, but with no
	// filtering it still triages real reviewer comments correctly.
	// Log WARN so operators see the degraded mode and can fix the
	// gh auth without redeploying. Reuse a fresh timeout context: the
	// detect context above was already deferred-cancel.
	selfCtx, selfCancel := context.WithTimeout(ctx, 10*time.Second)
	defer selfCancel()
	selfLogin, err := github.GetSelf(selfCtx)
	if err != nil {
		logger.WarnContext(ctx, "pr comments agent: self identity lookup failed; self-author gate disabled",
			hclog.KeyError, err)
		selfLogin = ""
	}

	// Construct the code fixer with the production runner (see
	// claudeCodeFixRunner for the clean-worktree invariant and the
	// scoped-prompt format) and the default exec-based commit
	// runner. The previous DisableApplyTriager clamp in
	// buildCommentTriager has been lifted, so APPLY verdicts now
	// reach this fixer directly; the clean-worktree invariant on
	// the runner is the remaining safety net.
	fixer, err := broker.NewSubagentCodeFixer(wtMgr, claudeCodeFixRunner, broker.DefaultCommitRunner())
	if err != nil {
		logger.InfoContext(ctx, "pr comments agent disabled: fixer construction failed",
			hclog.KeyError, err)
		return nil, nil, ""
	}

	ghClient := github.NewClient(ghRepo)
	// Fall back to DeferTriager when the outer wiring didn't select
	// an LLM-backed triager (e.g. no coordinator model, or a test that
	// explicitly omits one). Keeps the constructor's nil-guard at bay
	// and matches the pre-LLM behaviour operators are already
	// deployed against.
	if triager == nil {
		triager = &broker.DeferTriager{}
	}

	observer := broker.NewObserver(64)
	// Pass selfLogin via the option chain so an empty value (from a
	// failed identity lookup) is a no-op and the agent simply runs
	// without the self-author gate. WithPRCommentsSelfLogin trims
	// whitespace internally; an empty / whitespace-only value
	// installs no gate.
	//
	// BaselineCutoffWindow comes from the resolved config cascade
	// (Go default → user TOML → repo TOML → env). The agent option
	// installs no gate when the value is <= 0, so an operator who
	// explicitly disables the gate via "0" gets the catch-up posture
	// without us having to special-case it here.
	agent, err := broker.NewPRCommentsAgent(
		observer,
		store,
		fetcher,
		triager,
		ghClient,
		tickets,
		fixer,
		emit,
		repoName,
		broker.WithPRCommentsSelfLogin(selfLogin),
		broker.WithPRCommentsBaselineCutoffWindow(cfg.PRComments.BaselineCutoffWindow),
		// Tick-boundary coalescing of APPLY verdicts. Pass 0 so the
		// option uses the package default (10 entries / batch); an
		// operator-tunable knob can be added on top of this when a
		// real workload demands it. Without this option enabled, the
		// agent dispatches every APPLY inline — a cluster of nits on
		// one PR would produce one commit + push per nit, multiplying
		// PR-thread noise and subagent startup cost.
		broker.WithPRCommentsApplyBatching(0),
		// Pass the shared worktree locker so PRCheckFixAgent's
		// CodeFixer.Fix calls cannot interleave with this agent's
		// — the two agents share a single *KeyedLocker constructed
		// in SetupPipelineWithDeps. A nil locker is a no-op so this
		// stays safe under tests that exercise the constructor
		// without the wiring layer.
		broker.WithPRCommentsLocker(locker),
	)
	if err != nil {
		logger.InfoContext(ctx, "pr comments agent disabled: construction failed",
			hclog.KeyError, err)
		return nil, nil, ""
	}
	if selfLogin != "" {
		logger.InfoContext(ctx, "pr comments agent: self-author gate enabled",
			"self_login", selfLogin)
	}
	return agent, observer, ghRepo
}

// buildPRCheckFixAgent assembles a broker.PRCheckFixAgent + companion
// Observer when the prerequisites are met. Returns (nil, nil, "")
// when the feature should be disabled — specifically when the
// RunStore is a NoopRunStore, the worktree manager is missing, or
// `gh` can't detect a repo for the current checkout.
//
// The agent shares the runtime posture of buildPRCommentsAgent: real
// RunStore (so CheckFixIterations persists across restarts),
// detectable GitHub repo (so gh can fetch failed-job logs), and `bd`
// on PATH (so DEFER verdicts can file a follow-up ticket). Disabled
// silently rather than refused to boot — the daemon stays up if any
// prerequisite is missing, and the operator sees a clear INFO line
// in the startup log.
//
// The third return is a human-readable repo descriptor for the
// startup log; callers should not use it for anything else.
//
// Triager: when the caller passes a non-nil commentTriager (the same
// LLM-backed Triager that drives the PR Comments Agent — Genkit,
// ClaudeCLI, or DeferTriager when no model is configured), the
// builder wraps it in an *AdaptedCheckFixTriager so APPLY / DEFER /
// DROP verdicts produced by the LLM flow through to the agent's
// dispatch layer. APPLY hands a fix prompt to claudeCodeFixRunner
// for an autonomous code fix; DEFER files a follow-up ticket; DROP
// records the failure as triaged with no further action. When no
// Triager is supplied (defensive nil case) the wiring falls back to
// the conservative DeferCheckFixTriager so every failure still files
// a ticket rather than being dropped on the floor.
//
// CodeFixer: reuses claudeCodeFixRunner end-to-end so APPLY verdicts
// flow through the same `git status --porcelain` invariant + `claude`
// CLI path as the comments agent. The shared *KeyedLocker
// (constructed in SetupPipelineWithDeps) prevents the two agents
// from interleaving commits on the same run's worktree.
func buildPRCheckFixAgent(ctx context.Context, cfg *config.Config, store broker.RunStore, wtMgr *worktree.Manager, repoName string, commentTriager broker.Triager, locker *broker.KeyedLocker, tickets broker.TicketCreator, emit func(broker.BrokerEvent)) (*broker.PRCheckFixAgent, *broker.Observer, string) {
	logger := hclog.FromContext(ctx)

	if _, noop := store.(*broker.NoopRunStore); noop || store == nil {
		logger.InfoContext(ctx, "pr check-fix agent disabled: no RunStore configured")
		return nil, nil, ""
	}
	if wtMgr == nil {
		logger.InfoContext(ctx, "pr check-fix agent disabled: no worktree manager configured")
		return nil, nil, ""
	}

	// DEFER verdicts file follow-up tickets via the configured ticket
	// backend; without a TicketCreator every dispatch would loop
	// indefinitely on retry. Same fail-open posture as the comments
	// agent — the caller selected the backend via pickTicketBackend
	// and a nil tickets here means its prerequisites failed at boot.
	if tickets == nil {
		backend := "unknown"
		if cfg != nil {
			backend = cfg.Ticket.Backend
		}
		logger.InfoContext(ctx, "pr check-fix agent disabled: ticket backend unavailable", "backend", backend)
		return nil, nil, ""
	}

	detectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ghRepo, err := github.DetectRepo(detectCtx)
	if err != nil {
		logger.InfoContext(ctx, "pr check-fix agent disabled: repo not detected",
			hclog.KeyError, err)
		return nil, nil, ""
	}

	// CodeFixer: same SubagentCodeFixer / claudeCodeFixRunner stack
	// the comments agent uses. Sharing the runner means the agent
	// inherits the same clean-worktree invariant + auth path; the
	// shared *KeyedLocker is what prevents the two agents from
	// running their runners concurrently on the same worktree.
	fixer, err := broker.NewSubagentCodeFixer(wtMgr, claudeCodeFixRunner, broker.DefaultCommitRunner())
	if err != nil {
		logger.InfoContext(ctx, "pr check-fix agent disabled: fixer construction failed",
			hclog.KeyError, err)
		return nil, nil, ""
	}

	ghClient := github.NewClient(ghRepo)

	// Wrap the comment-side Triager in an adapter so APPLY / DEFER /
	// DROP verdicts produced by the LLM apply to CI failures the same
	// way they apply to PR comments. When the caller passed nil
	// (defensive: should not happen in production wiring, where
	// buildCommentTriager always returns a non-nil Triager) fall back
	// to the conservative DeferCheckFixTriager so every failure still
	// files a follow-up ticket.
	var triager broker.CheckFixTriager
	if commentTriager != nil {
		triager = &broker.AdaptedCheckFixTriager{Inner: commentTriager}
		logger.InfoContext(ctx, "pr check-fix: using AdaptedCheckFixTriager",
			"inner_type", fmt.Sprintf("%T", commentTriager))
	} else {
		triager = broker.DeferCheckFixTriager{}
		logger.InfoContext(ctx, "pr check-fix: using DeferCheckFixTriager (no comment-side triager available)")
	}

	observer := broker.NewObserver(64)
	agent, err := broker.NewPRCheckFixAgent(
		observer,
		store,
		ghClient,
		triager,
		tickets,
		fixer,
		emit,
		repoName,
		broker.WithCheckFixLocker(locker),
	)
	if err != nil {
		logger.InfoContext(ctx, "pr check-fix agent disabled: construction failed",
			hclog.KeyError, err)
		return nil, nil, ""
	}
	_ = cfg // reserved: future per-repo overrides (e.g. max-iterations knob)
	return agent, observer, ghRepo
}

// triagerSelector* constants are the recognised values for
// cfg.PRComments.Triager. Centralised so tests and the wiring layer
// reference the same vocabulary, and a future selector value (e.g.
// "anthropic-api") only requires a one-line addition.
const (
	triagerSelectorGenkit    = "genkit"
	triagerSelectorClaudeCLI = "claude-cli"
	triagerSelectorDefer     = "defer"
)

// buildCommentTriager picks the Triager implementation for the PR
// Comments Agent based on the operator's cfg.PRComments.Triager
// selector and on whether the outer wiring produced a usable Genkit
// instance + model. Extracted so the selection is directly
// unit-testable without constructing a full pipeline.
//
// Selection rules:
//
//   - cfg.PRComments.Triager == "claude-cli" → ClaudeCLITriager.
//     Shells out to the operator's `claude` CLI for each batched
//     triage call (subscription-billed). Requires the `claude`
//     binary on PATH; if missing, the wiring logs a WARN and falls
//     through to the NEXT-BEST triager — that is, the same
//     genkit-or-defer selection an operator would get with no
//     selector set — rather than refusing to boot OR collapsing
//     straight to DeferTriager. Hosts that happen to lose the CLI
//     but still have a working Genkit configuration keep their
//     automated triage running on Genkit instead of silently
//     downgrading to DEFER. Also wires DeferTriager as the per-call
//     Fallback inside the CLI triager itself so any RUNTIME CLI
//     failure still produces a verdict.
//   - cfg.PRComments.Triager == "defer" → DeferTriager unconditionally.
//     Useful for dry-runs and for operators who want to disable LLM
//     triage without unwiring the Genkit layer.
//   - cfg.PRComments.Triager == "genkit" OR "" (default) →
//     GenkitTriager when g != nil AND model != ""; DeferTriager
//     otherwise. APPLY verdicts flow through to claudeCodeFixRunner
//     end-to-end. The prompt path points at
//     `<repo_root>/.honeycomb/prompts/pr-comment.md` when cfg.RepoRoot
//     is set; when it isn't (greenfield invocation, tests), the path
//     stays empty and the triager reads the embedded default.
//   - Unknown selector → WARN and fall back to the default selection
//     (genkit-or-defer). Operators get a visible signal in the
//     startup log without losing the daemon to a typo.
//
// The DisableApplyTriager wrapper has been removed from production
// wiring now that claudeCodeFixRunner is wired end-to-end and has been
// exercised against real PRs. The wrapper itself remains in the
// broker package for potential future uses (e.g., dry-run mode) and
// is covered by its own unit tests in
// internal/broker/comment_triager_test.go.
//
// The timeout arg is consumed as-is by GenkitTriager; ClaudeCLITriager
// uses its own larger default (defaultCLITriageTimeout) when the
// supplied timeout is zero, since CLI cold-starts are heavier than
// API calls and operators routinely run heavier models under their
// Claude Code subscription.
//
// emit is the broker's BrokerEvent emit hook (b.Emit). It is wired
// onto the LLM-backed triager so a fallback delegation surfaces as
// an EventTriagerFallback alongside stage and gate events. A nil
// emit is tolerated (tests that exercise the selection logic
// without a broker pass nil) — the triager falls back silently.
func buildCommentTriager(ctx context.Context, cfg *config.Config, g *genkit.Genkit, model string, timeout time.Duration, emit func(broker.BrokerEvent)) broker.Triager {
	logger := hclog.FromContext(ctx)
	selector := strings.ToLower(strings.TrimSpace(cfg.PRComments.Triager))
	switch selector {
	case triagerSelectorClaudeCLI:
		// Probe for the CLI; if present, return the configured
		// ClaudeCLITriager. If absent, log WARN and fall through
		// to the genkit-or-defer default — the operator selected
		// claude-cli but the host can't satisfy it, so the
		// next-best triager takes over rather than collapsing
		// straight to DeferTriager.
		if t, ok := buildClaudeCLITriager(ctx, cfg, timeout, emit); ok {
			return t
		}
	case triagerSelectorDefer:
		logger.InfoContext(ctx, "pr comments: using DeferTriager (operator selected 'defer')")
		return &broker.DeferTriager{}
	case triagerSelectorGenkit, "":
		// Fall through to the default genkit-or-defer selection below.
	default:
		logger.WarnContext(ctx,
			"pr comments: unknown triager selector; falling back to default",
			"selector", cfg.PRComments.Triager)
	}

	if g == nil || strings.TrimSpace(model) == "" {
		logger.InfoContext(ctx, "pr comments: using DeferTriager (no coordinator model configured)")
		return &broker.DeferTriager{}
	}
	var promptPath string
	if root := strings.TrimSpace(cfg.RepoRoot); root != "" {
		promptPath = filepath.Join(root, ".honeycomb", "prompts", "pr-comment.md")
	}
	logger.InfoContext(ctx, "pr comments: using GenkitTriager (APPLY enabled end-to-end)",
		"model", model, "prompt_override", promptPath)
	return &broker.GenkitTriager{
		Genkit:     g,
		Model:      model,
		Timeout:    timeout,
		PromptPath: promptPath,
		Fallback:   buildTriagerFallback(emit),
		Emit:       emit,
	}
}

// buildTriagerFallback assembles the conservative-but-noise-aware
// fallback chain wired into both LLM-backed triagers' Fallback
// fields. The chain is HeuristicDropTriager → DeferTriager: known
// non-actionable shapes (bot-authored review-level summaries) DROP
// without opening a ticket; everything else flows to the bare
// DeferTriager and gets a follow-up ticket the operator can close.
//
// Centralised so the two Fallback wirings (Genkit and Claude CLI)
// stay structurally identical — drift between them would mean the
// operator's noise level depends on which triager selector they
// chose, which is a foot-gun.
func buildTriagerFallback(emit func(broker.BrokerEvent)) broker.Triager {
	return &broker.HeuristicDropTriager{
		Inner: &broker.DeferTriager{},
		Emit:  emit,
	}
}

// buildClaudeCLITriager constructs the ClaudeCLITriager wiring,
// including the boot-time PATH probe for the `claude` binary.
// Extracted from buildCommentTriager so the selector switch stays
// readable and the binary-availability fallback is testable in
// isolation.
//
// Returns (triager, true) when the `claude` binary is on PATH and a
// CLI-backed triager has been wired. Returns (nil, false) when the
// binary is missing — the caller is expected to fall through to its
// next-best triager (genkit-or-defer) rather than refusing to boot
// OR collapsing straight to DeferTriager. The daemon stays up, the
// agent's idempotent event handling continues to mark comments as
// seen, and the operator sees a clear WARN in the startup log
// telling them to install `claude` (or change the selector).
// Refusing to boot would be a worse failure mode: the PR Comments
// Agent is one of many subsystems, and an unrelated CLI gap should
// not block the whole daemon.
//
// The PATH probe also lets us hand the test layer a clean
// substitution point: tests that exercise the selector without
// `claude` installed still get the configured triager (the seam is
// shimmed via runClaudeCLITriager in the broker package); only the
// boot-time probe is conditional on a real binary.
//
// Held as a package-level var so tests can substitute a fake that
// always reports "binary present" without bringing the real claude
// CLI into the test environment.
var buildClaudeCLITriager = realBuildClaudeCLITriager

func realBuildClaudeCLITriager(ctx context.Context, cfg *config.Config, timeout time.Duration, emit func(broker.BrokerEvent)) (broker.Triager, bool) {
	logger := hclog.FromContext(ctx)
	if _, err := exec.LookPath("claude"); err != nil {
		logger.WarnContext(ctx,
			"pr comments: 'claude' binary not on PATH; falling back to next-best triager (selector was 'claude-cli')",
			hclog.KeyError, err)
		return nil, false
	}
	var promptPath string
	if root := strings.TrimSpace(cfg.RepoRoot); root != "" {
		// PromptPath is the SINGLE-comment override path; the
		// ClaudeCLITriager derives the batch override by swapping
		// the filename, so a single config knob covers both prompts.
		promptPath = filepath.Join(root, ".honeycomb", "prompts", "pr-comment-cli.md")
	}
	logger.InfoContext(ctx, "pr comments: using ClaudeCLITriager (claude CLI, subscription-billed)",
		"prompt_override", promptPath, "timeout", timeout)
	return &broker.ClaudeCLITriager{
		Timeout:    timeout,
		PromptPath: promptPath,
		Fallback:   buildTriagerFallback(emit),
		Emit:       emit,
	}, true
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

// buildKnowledgeIndexer wires a broker.KnowledgeIndexer + companion
// Observer when the operator has configured semantic prior-art
// retrieval (cfg.Knowledge.EmbedderModel != ""). Held as a
// package-level var so tests can substitute a stub that returns a
// mock store to verify the lifecycle cleanup.
var buildKnowledgeIndexer = realBuildKnowledgeIndexer

// newMemoryStore is the indirection point for vector-store
// construction inside realBuildKnowledgeIndexer. Held as a
// package-level var so tests can swap in a mock store and exercise the
// failure-path cleanup (Close() on embedder/indexer construction
// failure) without depending on the production MemoryStore having a
// non-trivial Close() — today MemoryStore.Close is a no-op, but a
// future SQLite-VSS or persistent backend will rely on this cleanup.
var newMemoryStore = func(path string) (knowledge.VectorStore, error) {
	return knowledge.NewMemoryStore(path)
}

func realBuildKnowledgeIndexer(ctx context.Context, cfg *config.Config, fetcher broker.NNTPFetcher, b *broker.Broker) (*broker.KnowledgeIndexer, *broker.Observer, knowledge.VectorStore, string) {
	logger := hclog.FromContext(ctx)

	if strings.TrimSpace(cfg.Knowledge.EmbedderModel) == "" {
		logger.InfoContext(ctx, "knowledge indexer disabled: knowledge.embedder_model not set")
		return nil, nil, nil, ""
	}
	if fetcher == nil {
		logger.InfoContext(ctx, "knowledge indexer disabled: no NNTPFetcher configured")
		return nil, nil, nil, ""
	}

	storePath := cfg.Knowledge.StoreFile
	if storePath == "" {
		storePath = filepath.Join(cfg.DataDir, "knowledge", "vectors.json")
	}
	store, err := newMemoryStore(storePath)
	if err != nil {
		// Branch on ErrMalformedSidecar so corruption produces an
		// operator-actionable log line ("delete the file to re-index")
		// distinct from a generic open failure (permissions, missing
		// directory, disk full). Both paths still return nil and
		// disable the indexer — the pipeline boots with recency-based
		// prior art rather than refusing to start — but a malformed
		// sidecar is a one-shot recovery (rm vectors.json) while an
		// open failure needs the operator to investigate the
		// filesystem.
		if errors.Is(err, knowledge.ErrMalformedSidecar) {
			logger.WarnContext(ctx, "knowledge indexer disabled: vector store sidecar is malformed; delete the file and re-run compound to rebuild",
				"path", storePath, hclog.KeyError, err)
		} else {
			logger.WarnContext(ctx, "knowledge indexer disabled: open vector store failed",
				"path", storePath, hclog.KeyError, err)
		}
		return nil, nil, nil, ""
	}

	embedderEndpoint := resolveEmbedderEndpoint(cfg.Knowledge.EmbedderEndpoint)
	embOpts := []knowledge.OpenAICompatOption{
		knowledge.WithOpenAICompatModel(cfg.Knowledge.EmbedderModel),
		knowledge.WithOpenAICompatEndpoint(embedderEndpoint),
	}
	if cfg.Knowledge.EmbedderAPIKey != "" {
		embOpts = append(embOpts, knowledge.WithOpenAICompatAPIKey(cfg.Knowledge.EmbedderAPIKey))
	}
	if cfg.Knowledge.EmbedderAPIKeyHelper != "" {
		embOpts = append(embOpts, knowledge.WithOpenAICompatAPIKeyHelper(cfg.Knowledge.EmbedderAPIKeyHelper))
	}
	embedder, err := knowledge.NewOpenAICompatEmbedder(embOpts...)
	if err != nil {
		// Construction-time failure means a deployment prerequisite is
		// missing (helper exits non-zero, helper produces empty output,
		// endpoint or model is empty). Disable the indexer rather than
		// refuse to boot the pipeline: prior-art retrieval falls back
		// to the recency path, and the operator sees the wrapped error
		// in startup logs alongside the wiring line for the rest of
		// the substrate.
		logger.WarnContext(ctx, "knowledge indexer disabled: embedder construction failed",
			hclog.KeyError, err)
		// The store has been opened and indexed under storePath; close
		// it before bailing so a future persistent backend (SQLite-VSS,
		// etc.) doesn't leak the file handle / DB connection on every
		// misconfigured boot. MemoryStore.Close is a no-op today but
		// the contract is forward-looking — the indirection at the
		// VectorStore interface is what makes this matter.
		if cerr := store.Close(); cerr != nil {
			logger.WarnContext(ctx, "knowledge store close failed during embedder-construction cleanup",
				"path", storePath, hclog.KeyError, cerr)
		}
		return nil, nil, nil, ""
	}

	observer := broker.NewObserver(64)
	indexer, err := broker.NewKnowledgeIndexer(observer, fetcher, embedder, store)
	if err != nil {
		// NewKnowledgeIndexer only returns errors on nil deps, all of
		// which we've validated above; log defensively and bail.
		logger.WarnContext(ctx, "knowledge indexer disabled: construction failed",
			hclog.KeyError, err)
		// Mirror the embedder-failure branch: the store outlived
		// embedder construction but the indexer never took ownership,
		// so the cleanup obligation falls back here.
		if cerr := store.Close(); cerr != nil {
			logger.WarnContext(ctx, "knowledge store close failed during indexer-construction cleanup",
				"path", storePath, hclog.KeyError, cerr)
		}
		return nil, nil, nil, ""
	}

	searcher, err := knowledge.NewSearcher(embedder, store)
	if err == nil {
		b.WithKnowledgeSearcher(searcher)
	} else {
		// Same nil-dep guards apply; if construction fails the indexer
		// still works (operators get the populated store back the
		// next time they upgrade to a deployment that wires a
		// searcher), so don't refuse to start the indexer either.
		logger.WarnContext(ctx, "knowledge searcher construction failed; semantic retrieval disabled",
			hclog.KeyError, err)
	}

	desc := fmt.Sprintf("model=%s store=%s endpoint=%s", cfg.Knowledge.EmbedderModel, storePath, embedderEndpoint)
	return indexer, observer, store, desc
}

// resolveEmbedderEndpoint normalises the operator-supplied endpoint
// into the full URL the OpenAI-compatible embedder POSTs to. Four
// shapes are accepted:
//
//   - Empty: defaults to a local listener on the conventional Ollama
//     port (http://127.0.0.1:11434/v1/embeddings). Operators who set
//     a model but not an endpoint expect "talk to my local backend",
//     which on a Honeycomb workstation is Ollama in OpenAI-compat
//     mode.
//   - Host-only (e.g. "http://127.0.0.1:11434" or
//     "https://api.openai.com"): the standard "/v1/embeddings" path
//     is appended so operators don't have to memorise the suffix.
//   - Versioned base (e.g. "https://api.openai.com/v1"): only
//     "/embeddings" is appended. This is the canonical OpenAI base
//     URL shape — the `OPENAI_BASE_URL` env var most clients export
//     already includes "/v1" — and naively appending the standard
//     suffix would produce "/v1/v1/embeddings", which every
//     OpenAI-compatible host returns 404 for.
//   - Full path (anything containing "/embeddings"): used verbatim,
//     so operators behind a reverse proxy or a non-standard route
//     can encode the full URL once and have it honoured exactly.
//
// Trailing slashes are trimmed before composition so the
// concatenation never produces "//v1/embeddings" or "/v1/".
func resolveEmbedderEndpoint(endpoint string) string {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return "http://127.0.0.1:11434/v1/embeddings"
	}
	endpoint = strings.TrimRight(endpoint, "/")
	if strings.Contains(endpoint, "/embeddings") {
		return endpoint
	}
	// Detect the versioned-base shape ("…/v1") so we don't double up
	// the version segment. HasSuffix on "/v1" matches the canonical
	// OpenAI base URL while leaving host-only URLs (no "/v1" segment)
	// to fall through to the full-suffix branch below.
	if strings.HasSuffix(endpoint, "/v1") {
		return endpoint + "/embeddings"
	}
	return endpoint + "/v1/embeddings"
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

// githubIssueAdapter wraps *github.IssueClient and adapts it to all
// three broker ticket contracts (Fetcher, Closer, Creator). Lives at
// the wiring boundary because internal/ticket/github cannot import
// internal/broker — broker already imports github for PR types, so
// importing the other direction would close a cycle. The translation
// is symmetric to beadsTicketCreator's, kept in the same file so
// future backends follow the same shape.
type githubIssueAdapter struct {
	inner *github.IssueClient
}

func (a *githubIssueAdapter) Fetch(ctx context.Context, ticketID string) (broker.TicketContent, error) {
	d, err := a.inner.Fetch(ctx, ticketID)
	if err != nil {
		return broker.TicketContent{}, err
	}
	return broker.TicketContent{
		ID:          d.ID,
		Title:       d.Title,
		Description: d.Description,
		Labels:      d.Labels,
	}, nil
}

func (a *githubIssueAdapter) Close(ctx context.Context, ticketID string) error {
	return a.inner.Close(ctx, ticketID)
}

func (a *githubIssueAdapter) Create(ctx context.Context, req broker.TicketCreateRequest) (string, error) {
	return a.inner.Create(ctx, github.IssueCreateRequest{
		Title:    req.Title,
		Body:     req.Body,
		Labels:   req.Labels,
		ParentID: req.ParentID,
	})
}

// pickTicketBackend selects the ticket-tracker adapter based on
// cfg.Ticket.Backend. Returns (nil, nil, "") when the configured
// backend's prerequisites aren't met (binary missing on PATH,
// repo undetectable for github, etc.) so callers can disable
// ticket-touching agents silently rather than refusing to boot.
//
// The fetcher is also responsible for closing (every supported
// backend's fetcher implements broker.TicketCloser), and the
// creator carries the same backend so ticket IDs stay within one
// tracker — the regression pickTicketCloser already guards against,
// extended here so the agent builders no longer construct their
// own beads-only TicketCreator.
//
// The descriptor is a short type-string for the startup log;
// callers should not parse it for behaviour.
func pickTicketBackend(ctx context.Context, cfg *config.Config) (broker.TicketFetcher, broker.TicketCreator, string) {
	logger := hclog.FromContext(ctx)
	backend := cfg.Ticket.Backend
	if backend == "" {
		backend = config.TicketBackendBeads
	}
	switch backend {
	case config.TicketBackendBeads:
		if _, err := exec.LookPath("bd"); err != nil {
			logger.InfoContext(ctx, "ticket backend disabled: bd binary not found on PATH",
				"backend", backend, hclog.KeyError, err)
			return nil, nil, ""
		}
		c := beads.NewClient(nil)
		return c, &beadsTicketCreator{inner: c}, fmt.Sprintf("%T", c)
	case config.TicketBackendGitHub:
		if _, err := exec.LookPath("gh"); err != nil {
			logger.InfoContext(ctx, "ticket backend disabled: gh binary not found on PATH",
				"backend", backend, hclog.KeyError, err)
			return nil, nil, ""
		}
		detectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		repo, err := github.DetectRepo(detectCtx)
		if err != nil {
			logger.InfoContext(ctx, "ticket backend disabled: github repo not detected",
				"backend", backend, hclog.KeyError, err)
			return nil, nil, ""
		}
		adapter := &githubIssueAdapter{inner: github.NewIssueClient(repo)}
		return adapter, adapter, fmt.Sprintf("%T", adapter)
	default:
		// Resolve already validates the backend identifier, so reaching
		// this branch indicates a programming error (a new backend was
		// added to the validator without extending the wiring switch).
		// Fail loud rather than silently falling back to beads — the
		// operator's chosen backend should be honoured or refused.
		logger.ErrorContext(ctx, "ticket backend unsupported in wiring layer",
			"backend", backend)
		return nil, nil, ""
	}
}

// prCommentsGuards pin the production types to the consumer-side
// interfaces the agent and fixer depend on. A drift in any of these
// signatures breaks the build here instead of at pipeline startup.
var (
	_ broker.PRCommentReplier = (*github.Client)(nil)
	_ broker.CodeFixGitClient = (*worktree.Manager)(nil)
	_ broker.TicketCreator    = (*beadsTicketCreator)(nil)
)

// claudeCodeFixRunner is the production CodeFixRunner wired into
// PRCommentsAgent. It invokes the `claude` CLI against the run's
// worktree to apply an LLM-driven fix for a single PR comment.
//
// Before spawning the subagent the runner enforces a clean-worktree
// invariant: if `git status --porcelain` reports any pending changes
// in args.Dir, the runner aborts with an error. SubagentCodeFixer's
// post-run step is a blind `git add -A && git commit`, so any dirty
// state left behind by a stage retry, an earlier compound run, or a
// human poking at the branch would otherwise be swept into the fix
// commit and pushed under the subagent's name — attributing
// unrelated edits to a PR reply is both surprising and incorrect.
//
// The subagent is invoked non-interactively via `-p` (print mode)
// with `--dangerously-skip-permissions` (required for headless use
// inside the pipeline, where there is no operator to click through
// permission prompts). The flag set deliberately mirrors the stage
// agents (see buildAgentCommand) so the runner shares the same
// keychain-OAuth auth path: `--bare` is NOT used because it
// explicitly skips keychain reads and forces ANTHROPIC_API_KEY /
// apiKeyHelper auth, which the daemon's environment does not carry.
//
// The prompt is scoped to the comment's file + line when available
// so the subagent does not have to search the repo for the edit
// site — see buildClaudeFixPrompt for the format.
//
// A non-zero exit from the claude binary, a timeout, or a missing
// binary on PATH are each surfaced as wrapped errors so
// SubagentCodeFixer's caller (PRCommentsAgent.handleApply) skips
// the commit+push sequence and leaves the event un-processed for
// the next poller tick to retry.
func claudeCodeFixRunner(ctx context.Context, args broker.CodeFixRunnerArgs) error {
	logger := hclog.FromContext(ctx).With(
		hclog.KeyRunID, args.RunID,
		hclog.KeyTicketID, args.TicketID,
		"branch", args.Branch,
	)

	if strings.TrimSpace(args.Dir) == "" {
		return fmt.Errorf("claude code fix runner: dir is required")
	}
	if len(args.Fixes) == 0 {
		return fmt.Errorf("claude code fix runner: at least one fix is required")
	}

	// Invariant check MUST come before any edit attempt. Otherwise the
	// blind `git add -A` in DefaultCommitRunner sweeps pre-existing
	// dirty files into the auto-commit — see the doc-comment above.
	if err := requireCleanWorktree(ctx, args.Dir); err != nil {
		return err
	}

	prompt := buildClaudeFixPrompt(args)
	// INFO log carries metadata only — count + first anchor — never
	// the prompt body. Comments can carry reviewer-supplied snippets
	// operators haven't chosen to publish; keep bodies at DEBUG.
	first := args.Fixes[0]
	logger.InfoContext(ctx, "claude code fix runner: invoking subagent",
		"dir", args.Dir,
		"fixes", len(args.Fixes),
		"first_path", first.CommentPath,
		"first_line", first.CommentLine,
	)
	logger.DebugContext(ctx, "claude code fix runner: prompt body",
		"scoped_prompt", prompt,
	)

	if err := runClaudeFix(ctx, args.Dir, prompt); err != nil {
		return fmt.Errorf("claude code fix runner: %w", err)
	}
	return nil
}

// buildClaudeFixPrompt composes the prompt passed to the `claude`
// CLI. A one-fix batch keeps the original phrasing so single-comment
// behaviour is unchanged. A multi-fix batch produces a numbered list
// — one item per FixContext — under a "Apply the following fixes"
// header so the LLM sees every instruction in a single session and
// produces one coherent edit. Each item names the file + line when
// the originating comment carried an anchor, falling back to the
// prompt body alone when it didn't.
func buildClaudeFixPrompt(args broker.CodeFixRunnerArgs) string {
	if len(args.Fixes) == 0 {
		return ""
	}
	if len(args.Fixes) == 1 {
		return buildClaudeFixPromptSingle(args.Fixes[0])
	}
	var sb strings.Builder
	sb.WriteString("Apply the following fixes:\n\n")
	for i, f := range args.Fixes {
		body := strings.TrimSpace(f.FixPrompt)
		path := strings.TrimSpace(f.CommentPath)
		fmt.Fprintf(&sb, "%d. ", i+1)
		switch {
		case path != "" && f.CommentLine > 0:
			fmt.Fprintf(&sb, "In %s at line %d: %s", path, f.CommentLine, body)
		case path != "":
			fmt.Fprintf(&sb, "In %s: %s", path, body)
		default:
			sb.WriteString(body)
		}
		sb.WriteString("\n")
	}
	return sb.String()
}

// buildClaudeFixPromptSingle keeps the historical single-comment
// phrasing — "Fix the issue in <path> at line <line>: <body>" — so
// existing fixtures and operator expectations stay intact when the
// agent dispatches a one-element batch.
func buildClaudeFixPromptSingle(f broker.FixContext) string {
	body := strings.TrimSpace(f.FixPrompt)
	path := strings.TrimSpace(f.CommentPath)
	switch {
	case path != "" && f.CommentLine > 0:
		return fmt.Sprintf("Fix the issue in %s at line %d: %s", path, f.CommentLine, body)
	case path != "":
		return fmt.Sprintf("Fix the issue in %s: %s", path, body)
	default:
		return body
	}
}

// porcelainStdoutTailLimit bounds the trailing slice of git status
// --porcelain output we retain. A repo with thousands of pending
// entries can produce a multi-megabyte payload — buffering the full
// body into bytes.Buffer (the implicit cmd.Output() behaviour)
// pressured the broker's memory and the eventual error string the
// same way an unbounded subagent transcript would. 4 KiB of porcelain
// is ~50–400 entries depending on path length, which is enough to
// identify some of the dirty files; the writer's TotalLines counter
// preserves the full count for the summary.
const porcelainStdoutTailLimit = 4 * 1024

// requireCleanWorktree runs `git -C <dir> status --porcelain` and
// returns an error if the output is non-empty. Extracted so the
// clean-worktree invariant is directly unit-testable against a real
// temporary git repo without spinning up the full pipeline wiring.
//
// A 10s ceiling guards against a wedged git process blocking the
// whole Fix budget on the pre-check alone.
//
// Stdout is captured via a TailWriter ring buffer rather than
// cmd.Output() so a worktree with thousands of pending entries
// can't pressure the broker's memory. summarizePorcelain operates
// on the retained tail plus the writer's full-payload TotalLines
// count so the emitted error still reports total scale even when
// most of the porcelain was evicted.
func requireCleanWorktree(ctx context.Context, dir string) error {
	statusCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(statusCtx, "git", "-C", dir, "status", "--porcelain")
	stdoutTail := broker.NewTailWriter(porcelainStdoutTailLimit)
	cmd.Stdout = stdoutTail
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		// On exec failure (missing dir, git not on PATH, broken
		// repository) surface stderr AND the captured stdout_tail.
		// git diagnostics sometimes land on stdout (e.g. "fatal:"
		// from `git -C` against a non-repo path), so dropping
		// stdout here would hide the cause the same way the
		// pre-TailWriter claude runner did.
		return fmt.Errorf("claude code fix runner: git status: %w: stderr=%q stdout_tail=%q",
			err,
			strings.TrimSpace(stderr.String()),
			strings.TrimSpace(stdoutTail.String()),
		)
	}
	if stdoutTail.TotalBytes() > 0 && len(bytes.TrimSpace(stdoutTail.Bytes())) > 0 {
		return fmt.Errorf("claude code fix runner: worktree %s has uncommitted changes; refusing to invoke subagent:\n%s",
			dir, summarizePorcelain(stdoutTail.Bytes(), stdoutTail.TotalLines(), stdoutTail.Truncated()))
	}
	return nil
}

// summarizePorcelain bounds the dirty-worktree report attached to
// the runner's error. `tail` is the (possibly-truncated) trailing
// slice of `git status --porcelain` output captured by the
// TailWriter; `totalLines` is the writer's cumulative newline count
// across the full payload, including evicted bytes; `truncated` is
// true when the writer evicted any bytes.
//
// When the tail holds the full payload (truncated == false), the
// summary keeps the historical "showing first N" wording so existing
// log readers don't have to relearn the format. When the writer
// evicted bytes, the wording shifts to "showing N from tail" so
// operators understand the visible lines are the trailing slice
// (somewhere in the middle of git's enumeration order, not the
// start). In both cases the entry count comes from the writer's
// full-payload counter so the "X more" arithmetic is accurate even
// when most of the original output is gone.
func summarizePorcelain(tail []byte, totalLines int, truncated bool) string {
	const maxPorcelainLines = 20
	trimmed := strings.TrimRight(string(tail), "\n")
	// Defensive: the caller guards against a clean worktree before
	// invoking us, so an empty tail with totalLines > 0 only
	// happens if every byte was evicted — rare with a 4 KiB ring
	// against newline-terminated porcelain, but we still want a
	// well-formed string instead of an empty body.
	if trimmed == "" {
		return fmt.Sprintf("(%d entries)", totalLines)
	}
	lines := strings.Split(trimmed, "\n")
	visible := min(len(lines), maxPorcelainLines)
	shown := strings.Join(lines[:visible], "\n")

	// Fast path: nothing was evicted AND every line fits under the
	// display ceiling. Return the full tail without any "showing"
	// qualifier so short, clean reports stay terse.
	if !truncated && visible == len(lines) {
		return fmt.Sprintf("(%d entries)\n%s", totalLines, trimmed)
	}

	hidden := totalLines - visible
	qualifier := "first"
	if truncated {
		// The visible lines are the leading portion of the
		// retained tail, which is itself the trailing slice of
		// git's full output. "from tail" disambiguates from the
		// non-truncated case where "first" really does mean the
		// start of git's enumeration.
		qualifier = "from tail"
	}
	return fmt.Sprintf("(%d entries, showing %s %d)\n%s\n... %d more",
		totalLines, qualifier, visible, shown, hidden)
}

// runClaudeFix shells out to the real `claude` binary. Held as a
// package-level var so tests can substitute a stub that asserts the
// arguments without spawning the real subagent — the exec layer is
// the only piece of claudeCodeFixRunner that cannot be exercised in
// a unit test against a hermetic git repo.
var runClaudeFix = defaultRunClaudeFix

// claudeStdoutTailLimit bounds the trailing slice of subagent stdout
// retained for failure diagnostics. 4 KiB is large enough to surface
// the typical "auth required" / "rate limited" / panic backtrace tail
// that the claude CLI prints just before exiting, but small enough
// that even a runaway transcript leaves the broker's memory bounded.
// Stays a const (not a config knob) because the value lives at the
// failure-handling boundary — operators tuning logging verbosity have
// no need to reach in here, and a deployment-wide override would
// re-introduce the unbounded-memory risk the ring buffer fixes.
const claudeStdoutTailLimit = 4 * 1024

// defaultRunClaudeFix is the production implementation of
// runClaudeFix. Probes PATH for the claude binary up-front so a
// missing deployment prerequisite surfaces as a named error rather
// than the opaque `exec: "claude": executable file not found` that
// exec.CommandContext would otherwise return.
//
// On a non-zero exit the returned error embeds both stderr and the
// trailing slice of stdout. The claude CLI sometimes prints the
// failure cause to stdout (auth prompts, rate-limit notices, panic
// traces) rather than stderr, so dropping stdout entirely — as the
// previous io.Discard sink did — left operators staring at empty
// error strings. The stdout tail is captured through a TailWriter
// ring buffer so the runner's memory footprint stays bounded
// regardless of transcript volume.
func defaultRunClaudeFix(ctx context.Context, dir, prompt string) error {
	if _, err := exec.LookPath("claude"); err != nil {
		return fmt.Errorf("claude binary not on PATH: %w", err)
	}
	cmd := exec.CommandContext(ctx, "claude",
		"-p",
		"--dangerously-skip-permissions",
		prompt,
	)
	cmd.Dir = dir
	// Capture only the trailing slice of stdout via a TailWriter ring
	// buffer. Subagent transcripts can stream tens of kilobytes per
	// invocation; buffering the full body just to surface it on
	// failure would pressure the broker's memory for no gain. The
	// ring's constant footprint preserves the diagnostic without
	// re-introducing the unbounded-memory risk that motivated the
	// original io.Discard.
	stdoutTail := broker.NewTailWriter(claudeStdoutTailLimit)
	cmd.Stdout = stdoutTail
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		// Surface stderr AND stdout_tail so failures whose cause was
		// printed to either stream remain diagnosable from logs.
		// %q on the captured strings escapes embedded newlines and
		// control characters so a multi-line transcript stays on a
		// single log line — the Events Log and the TUI both pass
		// these errors through unchanged.
		return fmt.Errorf("claude: %w: stderr=%q stdout_tail=%q",
			err,
			strings.TrimSpace(stderr.String()),
			strings.TrimSpace(stdoutTail.String()),
		)
	}
	return nil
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
// knowledge group, the daemon-control group, the cleanup observability group,
// and an additional verbose group for every stage that opts into verbose
// capture. Leafnode refuses POSTs to unprovisioned groups, so any stage with
// verbose=true whose verbose newsgroup is missing from this list will
// silently fail to persist its deliberation artifact.
//
// The control group (protocol.ControlNewsgroup) is provisioned unconditionally
// so `hc run` (thin client) can post RUN_REQUEST articles without racing the
// daemon's startup sequence — the group must exist before the first client
// POST, and the daemon's EnsureNewsgroups runs once at startup.
//
// The cleanup group (protocol.Newsgroup(repo, protocol.StageCleanup)) is also
// provisioned unconditionally because the MergeCleanupAgent emits a per-phase
// observability article there for every PR-merge it reaps. StageCleanup is
// not in pc.Order — it's a sentinel stage on the cleanup-report side only —
// so the stage loop above never registers it, and a missing provisioning
// here would cause every cleanup-report POST on a real substrate to fail.
//
// verboseFor resolves the verbose flag for a stage; it is typically the
// result of engine.StageVerbose(pc) but is parameterised so tests can
// exercise this function without constructing an Engine.
func pipelineNewsgroups(repo string, stages []protocol.Stage, verboseFor func(protocol.Stage) bool) []string {
	// Worst case: every stage emits both a primary and a verbose group,
	// plus the knowledge, control, and cleanup observability groups.
	groups := make([]string, 0, 2*len(stages)+3)
	for _, stage := range stages {
		groups = append(groups, protocol.Newsgroup(repo, stage))
		if verboseFor != nil && verboseFor(stage) {
			groups = append(groups, protocol.VerboseNewsgroup(repo, stage))
		}
	}
	groups = append(groups, protocol.KnowledgeNewsgroup(repo))
	groups = append(groups, protocol.ControlNewsgroup(repo))
	groups = append(groups, protocol.Newsgroup(repo, protocol.StageCleanup))
	return groups
}
