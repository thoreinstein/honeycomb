package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/substrate"
)

func main() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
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

// cmdDown doesn't need the context — SIGTERM delivery is synchronous —
// but the signature is fixed by the command dispatcher. Rename to `_` so
// `revive`'s unused-parameter check stays quiet.
func cmdDown(_ context.Context) error {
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

// FetchRecentKnowledge is the brokerPoster's knowledge-retrieval
// scaffold. Phase 3 replaces the body with the real GROUP / XHDR /
// ARTICLE walk; keeping the stub here lets Phase 2 restore buildability
// across every consumer of broker.NNTPFetcher without committing a
// half-wired implementation.
func (p *brokerPoster) FetchRecentKnowledge(_ context.Context, _ string, _ int, _ string) ([]protocol.Article, error) {
	return nil, nil
}

func (p *brokerPoster) Fetch(ctx context.Context, msgID string) (protocol.Article, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(30 * time.Second)
	}
	timeout := time.Until(deadline)
	if timeout <= 0 {
		return protocol.Article{}, ctx.Err()
	}

	conn, err := net.DialTimeout("tcp", p.addr, timeout)
	if err != nil {
		return protocol.Article{}, fmt.Errorf("nntp dial: %w", err)
	}
	conn.SetDeadline(deadline) //nolint:errcheck

	nc, err := nntp.NewClient(conn)
	if err != nil {
		conn.Close() //nolint:errcheck
		return protocol.Article{}, err
	}
	defer nc.Close() //nolint:errcheck

	body, err := nc.ArticleByID(msgID)
	if err != nil {
		return protocol.Article{}, err
	}
	return protocol.ParseArticle(body)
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

	setup, err := SetupPipeline(ctx, cfg, mgr, nil)
	if err != nil {
		return err
	}
	defer setup.Cleanup()

	taskID, err := setup.Broker.Submit(ctx, ticketID)
	if err != nil {
		return fmt.Errorf("submit: %w", err)
	}
	fmt.Printf("pipeline started: %s (ticket: %s)\n", taskID, ticketID)

	// Run the event loop — returns when the task completes or fails.
	runErr := setup.Broker.Run(ctx)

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
