package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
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

	cleanup := func() {
		// Stop the auto-opener goroutine cleanly so its log "stopped"
		// line fires in order and no stray events remain in flight.
		if prAutoCancel != nil {
			prAutoCancel()
			<-prAutoDone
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

// prAutoOpenerGuard is a compile-time assertion that *worktree.Manager
// satisfies the narrow Push contract broker.PRAutoOpener depends on.
// If the worktree API ever diverges, the build breaks here instead of
// at pipeline startup.
var _ broker.PRAutoOpenerGitClient = (*worktree.Manager)(nil)

// prAutoOpenerGuardGH mirrors the guard above for the gh side: the
// production github.Client must expose ListPRs and CreatePR with the
// exact shape broker.PRAutoOpenerGithubClient declares.
var _ broker.PRAutoOpenerGithubClient = (*github.Client)(nil)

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
