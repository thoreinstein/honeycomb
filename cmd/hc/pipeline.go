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
	"github.com/theappiary/honeycomb/internal/worktree"
)

// PipelineSetup holds a fully wired broker ready for Submit + Run.
type PipelineSetup struct {
	Broker   *broker.Broker
	Config   *engine.PipelineConfig
	NNTPAddr string
	Cleanup  func() // closes Dolt DB connection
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
	ircAddr := fmt.Sprintf("localhost:%d", cfg.IRCPort)

	procMgr := process.NewManager()
	if logFile != nil {
		procMgr = procMgr.WithOutput(logFile)
	}
	ticketFetcher := beads.NewClient(nil)
	b := broker.NewBroker(procMgr, pc.Order).
		WithEntry(pc.Entry).
		WithSuccessors(eng.Successors(pc)).
		WithRunStore(store).
		WithTicketFetcher(ticketFetcher).
		WithStageCommand(eng.StageCommand(pc)).
		WithRouteEvaluator(eng.RouteEvaluator(pc)).
		WithGateCommand(eng.GateCommand(pc)).
		WithWorktreeStages(eng.WorktreeStages(pc)).
		WithWorktreeManager(wtMgr).
		WithSubstrateAddrs(nntpAddr, ircAddr, protocol.IRCChannel, repo).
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
		WithWorktreeTTL(eng.WorktreeTTL(pc))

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

	cleanup := func() {
		// Nothing to clean up in this variant; store/fetcher owned by caller.
	}

	return &PipelineSetup{
		Broker:   b,
		Config:   pc,
		NNTPAddr: nntpAddr,
		Cleanup:  cleanup,
	}, nil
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
