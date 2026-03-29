package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/substrate"
)

func usage() {
	fmt.Fprintf(os.Stderr, "Usage: hc <command>\n\nCommands:\n  up      Start the substrate services (foreground)\n  down    Stop the substrate services\n  status  Show substrate service status\n  run     Run a ticket through the pipeline\n")
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "up":
		if err := cmdUp(); err != nil {
			fmt.Fprintf(os.Stderr, "hc up: %v\n", err)
			os.Exit(1)
		}
	case "down":
		if err := cmdDown(); err != nil {
			fmt.Fprintf(os.Stderr, "hc down: %v\n", err)
			os.Exit(1)
		}
	case "status":
		cmdStatus()
	case "run":
		if len(os.Args) < 3 {
			fmt.Fprintf(os.Stderr, "Usage: hc run <ticket-id>\n")
			os.Exit(1)
		}
		if err := cmdRun(os.Args[2]); err != nil {
			fmt.Fprintf(os.Stderr, "hc run: %v\n", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", os.Args[1])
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

func cmdUp() error {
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

	ctx, cancel := context.WithCancel(context.Background())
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

func cmdDown() error {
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

func cmdStatus() {
	cfg, err := config.Resolve()
	if err != nil {
		fmt.Fprintf(os.Stderr, "hc status: %v\n", err)
		os.Exit(1)
	}

	mgr := substrate.NewManager(cfg)
	statuses := mgr.Status()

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

	if !allHealthy {
		os.Exit(1)
	}
}

func cmdRun(ticketID string) error {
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

	ctx, cancel := context.WithCancel(context.Background())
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

	// Create broker with stage command that prints status.
	stages := []protocol.Stage{
		protocol.StageRefine,
		protocol.StageAnalyze,
		protocol.StageImplement,
		protocol.StageReview,
		protocol.StageCompound,
	}

	procMgr := process.NewManager()
	b := broker.NewBroker(procMgr, stages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			fmt.Printf("  [%-10s] RUNNING   %s\n", stage, taskID)
			return "echo", []string{fmt.Sprintf("[%-10s] COMPLETED %s", stage, taskID)}
		})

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
