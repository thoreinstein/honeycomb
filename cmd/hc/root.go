package main

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	tea "charm.land/bubbletea/v2"
	"github.com/firebase/genkit/go/ai"
	"github.com/firebase/genkit/go/genkit"
	oai "github.com/firebase/genkit/go/plugins/compat_oai/openai"
	"github.com/openai/openai-go/option"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/coordinator"
	"github.com/theappiary/honeycomb/internal/coordinator/tools"
	"github.com/theappiary/honeycomb/internal/engine"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/tui"
	"github.com/theappiary/honeycomb/internal/worktree"
)

var (
	jsonFlag bool
	verbose  bool
)

var rootCmd = &cobra.Command{
	Use:           "hc",
	Short:         "Honeycomb — AI development pipeline",
	SilenceUsage:  true,
	SilenceErrors: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		if !isTerminal() {
			return fmt.Errorf("TUI requires an interactive terminal; run `hc --help` for CLI usage")
		}
		return cmdTUI(contextFromFlags(cmd.Context()))
	},
}

func init() {
	rootCmd.PersistentFlags().BoolVar(&jsonFlag, "json", false, "Output structured logs as JSON")
	rootCmd.PersistentFlags().BoolVarP(&verbose, "verbose", "v", false, "Verbose logging (debug level)")
}

// contextFromFlags builds an slog logger from the persistent flags and returns
// a context with the logger stored via the internal/log package.
func contextFromFlags(ctx context.Context) context.Context {
	level := slog.LevelInfo
	if verbose {
		level = slog.LevelDebug
	}
	logger := hclog.New(os.Stderr, hclog.Options{
		JSON:  jsonFlag,
		Level: level,
	})
	slog.SetDefault(logger)
	return hclog.NewContext(ctx, logger)
}

// isTerminal reports whether stdin is connected to a terminal.
func isTerminal() bool {
	fi, err := os.Stdin.Stat()
	if err != nil {
		return false
	}
	return fi.Mode()&os.ModeCharDevice != 0
}

// cmdTUI starts the substrate (if not already running), then launches
// the interactive Bubbletea TUI. Tears down the substrate on exit if
// we started it.
func cmdTUI(ctx context.Context) error {
	cfg, err := config.Resolve()
	if err != nil {
		return err
	}

	if err := cfg.EnsureDataDirs(); err != nil {
		return err
	}

	// Redirect stdout/stderr to a log file so substrate child processes
	// (leafnode, dolt) don't bleed into the TUI. The substrate
	// code assigns os.Stdout/os.Stderr to cmd.Stdout/cmd.Stderr at
	// spawn time, so we must swap the Go-level variables before starting
	// the substrate and restore them before launching bubbletea.
	logPath := filepath.Join(cfg.DataDir, "tui.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return fmt.Errorf("open TUI log file: %w", err)
	}
	defer logFile.Close() //nolint:errcheck

	restoreIO, err := redirectIO(logFile)
	if err != nil {
		return err
	}

	// Re-point slog at the log file, preserving --verbose and --json flags.
	// Wrap the handler in a RingHandler so the TUI log overlay can read
	// recent entries without touching the log file.
	logOpts := hclog.Options{Level: slog.LevelInfo, JSON: jsonFlag}
	if verbose {
		logOpts.Level = slog.LevelDebug
	}
	baseLogger := hclog.New(logFile, logOpts)
	ring := hclog.NewRingHandler(baseLogger.Handler(), 1000)
	logger := slog.New(ring)
	slog.SetDefault(logger)
	ctx = hclog.NewContext(ctx, logger)

	// Wire signal handling so SIGTERM from `hc down` triggers graceful
	// shutdown (runs deferred mgr.Down) instead of immediate process death.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	mgr := substrate.NewManager(cfg).WithLogOutput(logFile)
	weStarted := false

	// Start substrate if it's not already running.
	if !isSubstrateRunning(cfg) {
		lockFile, err := acquireLock(cfg)
		if err != nil {
			restoreIO()
			return err
		}
		defer lockFile.Close() //nolint:errcheck

		if err := mgr.Up(ctx); err != nil {
			restoreIO()
			return fmt.Errorf("substrate up: %w", err)
		}
		weStarted = true
		defer func() {
			if err := mgr.Down(ctx); err != nil {
				slog.Error("substrate down", "error", err)
			}
		}()
	}

	// Restore stdout/stderr for bubbletea — it needs the real terminal.
	// Child processes already spawned still hold the log file fd.
	restoreIO()

	// Initialize chat coordinator if configured.
	var chatter coordinator.Chatter
	var toolSet *coordinator.ToolSet

	// Connect to Dolt for pipeline state persistence. If either Open or Ping
	// fails, fall back to the no-op store and make sure any partially-opened
	// handle is closed — otherwise it would leak for the life of the TUI.
	// Log the underlying error in both branches so "tools return empty /
	// no persistence" is diagnosable instead of a silent fallback.
	var store broker.RunStore = &broker.NoopRunStore{}
	dbConn, err := sql.Open("mysql", mgr.DoltDSN())
	if err == nil {
		if pingErr := dbConn.PingContext(ctx); pingErr == nil {
			store = broker.NewDoltStore(dbConn)
			defer dbConn.Close() //nolint:errcheck
		} else {
			dbConn.Close() //nolint:errcheck
			logger.WarnContext(ctx, "Dolt unavailable, using in-memory store",
				hclog.KeyError, pingErr)
		}
	} else {
		logger.WarnContext(ctx, "Dolt sql.Open failed, using in-memory store",
			hclog.KeyError, err)
	}

	nntpAddr := fmt.Sprintf("localhost:%d", cfg.NNTPPort)
	poster := &brokerPoster{addr: nntpAddr}

	// Resolve the worktree manager + the per-stage worktree map up front
	// so the coordinator's get_run tool can compute the resurrectable
	// flag against the SAME inputs the broker's AdoptRunByID will use at
	// retry time. Both are stable for the TUI's lifetime: the worktree
	// base directory is derived from the invocation cwd, and the
	// pipeline config is read from .honeycomb/pipeline.toml once.
	//
	// Failures here are non-fatal: a working directory we can't read is
	// already a deeper problem the substrate boot would have surfaced,
	// and a missing or malformed pipeline config falls back to nil maps
	// — the resurrectable helper conservatively reports failed runs as
	// resurrectable when the stage map is unknown, mirroring the broker
	// short-circuit.
	var (
		wtMgr          *worktree.Manager
		worktreeStages map[protocol.Stage]bool
	)
	workDir, wdErr := os.Getwd()
	if wdErr != nil {
		logger.WarnContext(ctx, "could not determine working directory; resurrectable flag will be unconditionally true",
			hclog.KeyError, wdErr)
	} else {
		wtMgr = worktree.NewManager(workDir)
		eng := engine.New(cfg)
		if pc, resolveErr := eng.Resolve(workDir); resolveErr != nil {
			logger.WarnContext(ctx, "could not resolve pipeline config for tools.Register; resurrectable flag will be unconditionally true",
				hclog.KeyError, resolveErr)
		} else {
			worktreeStages = eng.WorktreeStages(pc)
		}
	}

	if cfg.Coordinator.Model != "" {
		apiKey := cfg.Coordinator.APIKey
		if apiKey == "" && cfg.Coordinator.Endpoint != "" {
			// Local OpenAI-compat endpoints (Ollama, etc.) don't check the
			// key, but Genkit's plugin requires a non-empty value.
			apiKey = "unused"
		}
		if apiKey == "" {
			return fmt.Errorf("coordinator model %q requires HONEYCOMB_COORDINATOR_API_KEY (or set endpoint for local models)", cfg.Coordinator.Model)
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
		// MaxToolRounds and ToolCallTimeoutSeconds come pre-validated from
		// config.Resolve (see CoordinatorConfig bounds), so we trust the
		// values here without re-clamping. The chatter records them on
		// construction and never reads process-global state, which keeps
		// this constructor's semantics testable in isolation.
		toolCallTimeout := time.Duration(cfg.Coordinator.ToolCallTimeoutSeconds) * time.Second
		chatter = coordinator.NewGenkitChatter(
			g,
			modelName,
			timeout,
			cfg.Coordinator.ChatPromptPath,
			cfg.Coordinator.MaxToolRounds,
			toolCallTimeout,
		)

		// Register observability tools for the coordinator.
		// These tools provide read-only visibility into runs, history, outputs, and logs.
		toolSet = tools.Register(g, store, poster, ring, wtMgr, worktreeStages)

		logger.InfoContext(ctx, "chat coordinator enabled", "model", cfg.Coordinator.Model)
	}

	setupFunc := func(ctx context.Context, ticketID string) (*tui.PipelineRun, error) {
		setup, err := SetupPipelineWithDeps(ctx, cfg, mgr, logFile, store, poster, poster)
		if err != nil {
			return nil, err
		}
		obs := broker.NewObserver(64)
		setup.Broker = setup.Broker.WithObserver(obs)
		taskID, err := setup.Broker.Submit(ctx, ticketID)
		if err != nil {
			setup.Cleanup()
			return nil, err
		}
		return &tui.PipelineRun{
			Config:   *setup.Config,
			Observer: obs,
			TaskID:   taskID,
			TicketID: ticketID,
			NNTPAddr: setup.NNTPAddr,
			RunFunc:  func(ctx context.Context) error { return setup.Broker.Run(ctx) },
			Cleanup:  setup.Cleanup,
			RetryFunc: func(ctx context.Context, stage string) error {
				return setup.Broker.RetryStage(ctx, taskID, protocol.Stage(stage))
			},
			RerouteFunc: func(ctx context.Context, targetStage string) error {
				return setup.Broker.RerouteTask(ctx, taskID, protocol.Stage(targetStage))
			},
			ApproveFunc: func(ctx context.Context, rationale string) error {
				return setup.Broker.ApproveGate(ctx, taskID, rationale)
			},
			RejectFunc: func(ctx context.Context) error {
				return setup.Broker.RejectGate(ctx, taskID)
			},
			RequestChangesFunc: func(ctx context.Context) error {
				return setup.Broker.RequestChanges(ctx, taskID)
			},
		}, nil
	}

	// Thread the NNTP addr into the TUI so the diagnostic run viewer
	// can fetch historical stage articles. The viewer degrades to a
	// RunStore-only rendering when the addr is unset, which keeps
	// unit tests (that construct the TUI without wiring a substrate)
	// working without further changes.
	//
	// The header bar's session section takes repo name and branch.
	// resolveRepoName(cfg) prefers cfg.RepoRoot's basename and otherwise
	// falls back to filepath.Base(os.Getwd()), so repoName is typically
	// non-empty even outside a repository. branchName, in contrast, may
	// be empty when git can't resolve a branch — the component collapses
	// the section on its own when a field is missing, so a greenfield
	// invocation still renders a clean header.
	repoName := resolveRepoName(cfg)
	branchName := detectBranch(ctx, nil, cfg.RepoRoot)
	p := tea.NewProgram(
		tui.NewWithDeps(ring, mgr, setupFunc, chatter, toolSet, cfg.Coordinator.Model, store).
			WithNNTPAddr(nntpAddr).
			WithRepoInfo(repoName, branchName),
	)

	// Translate SIGTERM into a graceful bubbletea quit so deferred
	// cleanup (mgr.Down) runs.
	go func() {
		select {
		case <-sigCh:
			p.Quit()
		case <-ctx.Done():
		}
	}()

	_, err = p.Run()

	_ = weStarted // will be used for status display in later tickets
	return err
}

// redirectIO saves stdout/stderr (both Go variables and fd 1/2), redirects
// them to dest, and returns a restore function that puts everything back.
// The restore function is safe to call multiple times.
func redirectIO(dest *os.File) (restore func(), err error) {
	savedOut, err := syscall.Dup(1)
	if err != nil {
		return nil, fmt.Errorf("save stdout fd: %w", err)
	}
	syscall.CloseOnExec(savedOut)

	savedErr, err := syscall.Dup(2)
	if err != nil {
		syscall.Close(savedOut) //nolint:errcheck
		return nil, fmt.Errorf("save stderr fd: %w", err)
	}
	syscall.CloseOnExec(savedErr)

	origStdout, origStderr := os.Stdout, os.Stderr
	destFd := int(dest.Fd())

	if err := syscall.Dup2(destFd, 1); err != nil {
		syscall.Close(savedOut) //nolint:errcheck
		syscall.Close(savedErr) //nolint:errcheck
		return nil, fmt.Errorf("redirect stdout fd: %w", err)
	}
	if err := syscall.Dup2(destFd, 2); err != nil {
		syscall.Dup2(savedOut, 1) //nolint:errcheck
		syscall.Close(savedOut)   //nolint:errcheck
		syscall.Close(savedErr)   //nolint:errcheck
		return nil, fmt.Errorf("redirect stderr fd: %w", err)
	}

	os.Stdout = dest
	os.Stderr = dest

	restored := false
	return func() {
		if restored {
			return
		}
		restored = true
		syscall.Dup2(savedOut, 1) //nolint:errcheck
		syscall.Dup2(savedErr, 2) //nolint:errcheck
		os.Stdout = origStdout
		os.Stderr = origStderr
		syscall.Close(savedOut) //nolint:errcheck
		syscall.Close(savedErr) //nolint:errcheck
	}, nil
}
