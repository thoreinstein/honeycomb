package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/firebase/genkit/go/genkit"
	oai "github.com/firebase/genkit/go/plugins/compat_oai/openai"
	_ "github.com/go-sql-driver/mysql"
	"github.com/openai/openai-go/option"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/coordinator"
	"github.com/theappiary/honeycomb/internal/engine"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/worktree"
)

func usage() {
	fmt.Fprintf(os.Stderr, "Usage: hc [--json] [-v] <command>\n\nCommands:\n  up      Start the substrate services (foreground)\n  down    Stop the substrate services\n  status  Show substrate service status\n  run     Run a ticket through the pipeline\n\nFlags:\n  --json     Output structured logs as JSON\n  -v         Verbose logging (debug level)\n")
}

func parseFlags(args []string) (jsonFlag bool, verbose bool, remaining []string) {
	if len(args) == 0 {
		return
	}
	remaining = append(remaining, args[0]) // program name
	for i := 1; i < len(args); i++ {
		switch args[i] {
		case "--json":
			jsonFlag = true
		case "-v", "--verbose":
			verbose = true
		default:
			remaining = append(remaining, args[i:]...)
			return
		}
	}
	return
}

func main() {
	jsonFlag, verbose, args := parseFlags(os.Args)
	if len(args) < 2 {
		usage()
		os.Exit(1)
	}

	level := slog.LevelInfo
	if verbose {
		level = slog.LevelDebug
	}
	logger := hclog.New(os.Stderr, hclog.Options{
		JSON:  jsonFlag,
		Level: level,
	})
	slog.SetDefault(logger)
	ctx := hclog.NewContext(context.Background(), logger)

	switch args[1] {
	case "up":
		if err := cmdUp(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "hc up: %v\n", err)
			os.Exit(1)
		}
	case "down":
		if err := cmdDown(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "hc down: %v\n", err)
			os.Exit(1)
		}
	case "status":
		if err := cmdStatus(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "hc status: %v\n", err)
			os.Exit(1)
		}
	case "run":
		if len(args) < 3 {
			fmt.Fprintf(os.Stderr, "Usage: hc run <ticket-id>\n")
			os.Exit(1)
		}
		if err := cmdRun(ctx, args[2]); err != nil {
			fmt.Fprintf(os.Stderr, "hc run: %v\n", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", args[1])
		usage()
		os.Exit(1)
	}
}

// lockPath returns the path to the flock file used to prove PID ownership.
func lockPath(cfg *config.Config) string {
	return filepath.Join(cfg.DataDir, "honeycomb.lock")
}

// acquireLock takes an exclusive flock on honeycomb.lock and returns the
// open file. The lock is held for the lifetime of the file descriptor —
// closing it (or process exit) releases it automatically.
func acquireLock(cfg *config.Config) (*os.File, error) {
	path := lockPath(cfg)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open lock file: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close() //nolint:errcheck
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("substrate is already running (lock held)")
		}
		return nil, fmt.Errorf("flock lock file: %w", err)
	}
	return f, nil
}

// isSubstrateRunning tries a non-blocking flock. If it succeeds, nothing
// holds the lock (substrate is not running). If it fails with EWOULDBLOCK,
// the substrate process is alive and holds the lock.
func isSubstrateRunning(cfg *config.Config) bool {
	f, err := os.OpenFile(lockPath(cfg), os.O_RDWR, 0600)
	if err != nil {
		return false
	}
	defer f.Close() //nolint:errcheck
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
		return true // lock is held — substrate is running
	}
	if err != nil {
		// Unexpected flock error — treat as not running to be safe.
		fmt.Fprintf(os.Stderr, "warning: flock check failed: %v\n", err)
		return false
	}
	// We got the lock, so nobody held it. Release immediately.
	syscall.Flock(int(f.Fd()), syscall.LOCK_UN) //nolint:errcheck
	return false
}

func cmdUp(ctx context.Context) error {
	cfg, err := config.Resolve()
	if err != nil {
		return err
	}

	if err := cfg.EnsureDataDirs(); err != nil {
		return err
	}

	// Acquire the lock before starting services. This proves ownership
	// of the PID file to hc down. The lock is released when this process
	// exits (including crashes and kill -9).
	lockFile, err := acquireLock(cfg)
	if err != nil {
		return err
	}
	defer lockFile.Close() //nolint:errcheck

	// Wire signal handling before starting services so Ctrl-C during
	// startup cancels cleanly instead of being ignored.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	go func() {
		select {
		case sig := <-sigCh:
			fmt.Fprintf(os.Stderr, "\nreceived %s, shutting down...\n", sig)
			cancel()
		case <-ctx.Done():
		}
	}()

	mgr := substrate.NewManager(cfg)
	if err := mgr.Up(ctx); err != nil {
		return err
	}

	fmt.Println("substrate up — Ctrl-C to stop")

	// Block until context is canceled (via signal).
	<-ctx.Done()

	if err := mgr.Down(ctx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}

	fmt.Println("substrate down")
	return nil
}

func cmdDown(ctx context.Context) error {
	cfg, err := config.Resolve()
	if err != nil {
		return err
	}

	pidPath := filepath.Join(cfg.DataDir, "honeycomb.pid")
	data, err := os.ReadFile(pidPath)
	if err != nil {
		if os.IsNotExist(err) {
			fmt.Println("substrate is not running")
			return nil
		}
		return fmt.Errorf("read PID file %s: %w", pidPath, err)
	}

	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		return fmt.Errorf("invalid PID in %s: %w", pidPath, err)
	}
	if pid <= 0 {
		return fmt.Errorf("invalid PID %d in %s: must be positive", pid, pidPath)
	}

	// The lock file proves the PID file owner is still alive. If we can
	// acquire the lock, the substrate process has exited and the PID file
	// is stale — clean it up instead of signaling a random process.
	//
	// Known limitation: there is a narrow TOCTOU race between the lock
	// check and the signal. If the substrate exits and the PID is recycled
	// in that microsecond window, we could signal the wrong process. The
	// only way to fully close this is pidfd_send_signal (Linux 5.1+),
	// which isn't portable. The flock narrows the window enough for
	// practical safety.
	if !isSubstrateRunning(cfg) {
		os.Remove(pidPath) //nolint:errcheck
		fmt.Println("substrate is not running (cleaned stale PID file)")
		return nil
	}

	proc, _ := os.FindProcess(pid)
	if err := proc.Signal(syscall.SIGTERM); err != nil {
		return fmt.Errorf("send SIGTERM to %d: %w", pid, err)
	}

	fmt.Printf("sent SIGTERM to hc (PID %d)\n", pid)
	return nil
}

type brokerPoster struct {
	addr string
}

func (p *brokerPoster) Post(_ context.Context, article string) (string, error) {
	nc, err := nntp.Dial(p.addr)
	if err != nil {
		return "", err
	}
	defer nc.Close() //nolint:errcheck

	msgID := extractMessageID(article)
	if msgID == "" {
		return "", fmt.Errorf("article missing Message-ID header")
	}
	if err := nc.Post(article); err != nil {
		return "", err
	}
	return msgID, nil
}

func extractMessageID(article string) string {
	for _, line := range strings.Split(article, "\r\n") {
		if strings.HasPrefix(strings.ToLower(line), "message-id:") {
			return strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
		}
	}
	return ""
}

func cmdStatus(ctx context.Context) error {
	cfg, err := config.Resolve()
	if err != nil {
		return err
	}

	mgr := substrate.NewManager(cfg)
	statuses := mgr.Status()

	fmt.Println("Substrate:")
	allHealthy := true
	for _, s := range statuses {
		icon := "✓"
		detail := "healthy"
		if !s.Healthy {
			icon = "✗"
			detail = s.Error
			allHealthy = false
		}
		fmt.Printf("  %s %-10s %s\n", icon, s.Name, detail)
	}

	// Pipeline state from Dolt.
	fmt.Println("\nPipeline:")
	dsn := mgr.DoltDSN()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		fmt.Println("  (unable to connect to Dolt)")
		if !allHealthy {
			return fmt.Errorf("substrate unhealthy")
		}
		return nil
	}
	defer db.Close() //nolint:errcheck

	if err := db.PingContext(ctx); err != nil {
		fmt.Println("  (Dolt not available)")
		if !allHealthy {
			return fmt.Errorf("substrate unhealthy")
		}
		return nil
	}

	store := broker.NewDoltStore(db)
	active, err := store.Active(ctx)
	if err != nil {
		fmt.Println("  (unable to query pipeline state)")
		if !allHealthy {
			return fmt.Errorf("substrate unhealthy")
		}
		return nil
	}

	if len(active) == 0 {
		fmt.Println("  no active runs")
	} else {
		for _, r := range active {
			ago := time.Since(r.UpdatedAt).Truncate(time.Second)
			fmt.Printf("  %-12s %-12s %-12s %-10s (%d retries)  %s ago\n",
				r.RunID, r.TicketID, r.Stage, r.State, r.RetryCount, ago)
		}
	}

	if !allHealthy {
		return fmt.Errorf("substrate unhealthy")
	}
	return nil
}

func cmdRun(ctx context.Context, ticketID string) error {
	cfg, err := config.Resolve()
	if err != nil {
		return err
	}

	if err := cfg.EnsureDataDirs(); err != nil {
		return err
	}

	// Acquire the substrate lock — same as cmdUp. Prevents concurrent
	// starts and lets hc down find and signal this process.
	lockFile, err := acquireLock(cfg)
	if err != nil {
		return err
	}
	defer lockFile.Close() //nolint:errcheck

	// Wire signal handling.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	go func() {
		select {
		case sig := <-sigCh:
			fmt.Fprintf(os.Stderr, "\nreceived %s, shutting down...\n", sig)
			cancel()
		case <-ctx.Done():
		}
	}()

	// Start substrate.
	mgr := substrate.NewManager(cfg)
	if err := mgr.Up(ctx); err != nil {
		return fmt.Errorf("substrate up: %w", err)
	}
	defer func() {
		if err := mgr.Down(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "substrate down: %v\n", err)
		} else {
			fmt.Println("substrate down")
		}
	}()
	fmt.Println("substrate up")

	// Connect to Dolt for pipeline state persistence.
	var store broker.RunStore = &broker.NoopRunStore{}
	db, err := sql.Open("mysql", mgr.DoltDSN())
	if err == nil {
		defer db.Close() //nolint:errcheck
		store = broker.NewDoltStore(db)
	}

	// Resolve pipeline from .honeycomb/pipeline.toml or embedded default.
	eng := engine.New(cfg)
	workDir, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("get working directory: %w", err)
	}
	pc, err := eng.Resolve(workDir)
	if err != nil {
		return fmt.Errorf("resolve pipeline: %w", err)
	}

	hclog.FromContext(ctx).InfoContext(ctx, "pipeline loaded",
		"name", pc.Name,
		"stages", len(pc.Stages),
		"entry", string(pc.Entry),
	)

	repo := filepath.Base(workDir)
	if err := validateRepoName(repo); err != nil {
		return err
	}

	// Ensure NNTP newsgroups exist for every pipeline stage + knowledge.
	var groups []string
	for _, stage := range pc.Order {
		groups = append(groups, protocol.Newsgroup(repo, stage))
	}
	groups = append(groups, protocol.KnowledgeNewsgroup(repo))
	if err := mgr.EnsureNewsgroups(groups); err != nil {
		return fmt.Errorf("ensure newsgroups: %w", err)
	}

	wtMgr := worktree.NewManager(workDir)

	// Substrate addresses for stage env vars.
	nntpAddr := fmt.Sprintf("localhost:%d", cfg.NNTPPort)
	ircAddr := fmt.Sprintf("localhost:%d", cfg.IRCPort)

	procMgr := process.NewManager()
	b := broker.NewBroker(procMgr, pc.Order).
		WithEntry(pc.Entry).
		WithSuccessors(eng.Successors(pc)).
		WithRunStore(store).
		WithStageCommand(eng.StageCommand(pc)).
		WithRouteEvaluator(eng.RouteEvaluator(pc)).
		WithGateCommand(eng.GateCommand(pc)).
		WithWorktreeStages(eng.WorktreeStages(pc)).
		WithWorktreeManager(wtMgr).
		WithSubstrateAddrs(nntpAddr, ircAddr, protocol.IRCChannel, repo).
		WithNNTPPoster(&brokerPoster{addr: nntpAddr}).
		WithMaxRetries(eng.MaxRetries(pc)).
		WithStageRunner(eng.StageRunner(pc)).
		WithStagePrompt(eng.StagePrompt(pc)).
		WithGatePrompt(eng.GatePrompt(pc))

	// Initialize coordinator if configured.
	if cfg.Coordinator.Model != "" {
		plugin := &oai.OpenAI{APIKey: cfg.Coordinator.APIKey}
		if cfg.Coordinator.Endpoint != "" {
			plugin.Opts = []option.RequestOption{option.WithBaseURL(cfg.Coordinator.Endpoint)}
		}

		g := genkit.Init(ctx,
			genkit.WithDefaultModel(cfg.Coordinator.Model),
			genkit.WithPlugins(plugin),
		)

		timeoutSec := cfg.Coordinator.TimeoutSeconds
		if timeoutSec <= 0 {
			timeoutSec = 30
		}
		timeout := time.Duration(timeoutSec) * time.Second
		coord := coordinator.NewGenkitCoordinator(g, cfg.Coordinator.Model, timeout, cfg.Coordinator.SystemPromptPath)
		b = b.WithCoordinator(coord)

		hclog.FromContext(ctx).InfoContext(ctx, "coordinator enabled",
			"model", cfg.Coordinator.Model)
	}

	taskID, err := b.Submit(ctx, ticketID)
	if err != nil {
		return fmt.Errorf("submit: %w", err)
	}
	fmt.Printf("pipeline started: %s (ticket: %s)\n", taskID, ticketID)

	// Run the event loop — returns when the task completes or fails.
	runErr := b.Run(ctx)

	// Check cancellation first — Ctrl-C means the user aborted,
	// not that the pipeline completed.
	if ctx.Err() != nil {
		return fmt.Errorf("pipeline canceled: %w", ctx.Err())
	}
	if runErr != nil {
		return fmt.Errorf("pipeline failed: %w", runErr)
	}

	fmt.Printf("pipeline complete for %s\n", ticketID)
	return nil
}

// validateRepoName checks that the directory basename is safe for use
// in NNTP newsgroup names (no control chars, tabs, or whitespace).
func validateRepoName(name string) error {
	if name == "" || name == "." || name == "/" {
		return fmt.Errorf("invalid repo name: %q", name)
	}
	for _, c := range name {
		if c < 0x20 || c == '\t' || c == ' ' {
			return fmt.Errorf("repo name %q contains invalid character %q", name, c)
		}
	}
	return nil
}
