package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/theappiary/honeycomb/internal/substrate"
)

// isHCProcess checks whether the given PID belongs to an hc process
// by inspecting the process command via ps. Portable across *nix.
func isHCProcess(pid int) bool {
	out, err := exec.Command("ps", "-p", strconv.Itoa(pid), "-o", "command=").Output()
	if err != nil {
		return false
	}
	cmd := strings.TrimSpace(string(out))
	return strings.Contains(cmd, "hc") || strings.Contains(cmd, "honeycomb")
}

func usage() {
	fmt.Fprintf(os.Stderr, "Usage: hc <command>\n\nCommands:\n  up      Start the substrate services (foreground)\n  down    Stop the substrate services\n  status  Show substrate service status\n")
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
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", os.Args[1])
		usage()
		os.Exit(1)
	}
}

func cmdUp() error {
	cfg, err := substrate.DefaultConfig()
	if err != nil {
		return err
	}

	mgr := substrate.NewManager(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Up(ctx); err != nil {
		return err
	}

	fmt.Println("substrate up — Ctrl-C to stop")

	// Block on signal. Goroutine owned by main, exits on signal.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	fmt.Fprintf(os.Stderr, "\nreceived %s, shutting down...\n", sig)

	cancel()
	if err := mgr.Down(); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}

	fmt.Println("substrate down")
	return nil
}

func cmdDown() error {
	cfg, err := substrate.DefaultConfig()
	if err != nil {
		return err
	}

	pidPath := cfg.DataDir + "/honeycomb.pid"
	data, err := os.ReadFile(pidPath)
	if err != nil {
		return fmt.Errorf("read PID file %s: %w (is the substrate running?)", pidPath, err)
	}

	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		return fmt.Errorf("invalid PID in %s: %w", pidPath, err)
	}

	// Verify the PID belongs to an hc process before signaling. A stale
	// PID file after a crash could point at an unrelated process.
	proc, _ := os.FindProcess(pid)
	if err := proc.Signal(syscall.Signal(0)); err != nil {
		os.Remove(pidPath)
		return fmt.Errorf("process %d is not running (removed stale PID file)", pid)
	}
	if !isHCProcess(pid) {
		os.Remove(pidPath)
		return fmt.Errorf("PID %d is not an hc process (removed stale PID file)", pid)
	}

	if err := proc.Signal(syscall.SIGTERM); err != nil {
		return fmt.Errorf("send SIGTERM to %d: %w", pid, err)
	}

	fmt.Printf("sent SIGTERM to hc (PID %d)\n", pid)
	return nil
}

func cmdStatus() {
	cfg, err := substrate.DefaultConfig()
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
