package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"

	"github.com/spf13/cobra"

	tea "charm.land/bubbletea/v2"
	"github.com/theappiary/honeycomb/internal/config"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/tui"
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
	// (ngircd, leafnode, dolt) don't bleed into the TUI. The substrate
	// code assigns os.Stdout/os.Stderr to cmd.Stdout/cmd.Stderr at
	// spawn time, so we must swap the Go-level variables before starting
	// the substrate and restore them before launching bubbletea.
	logPath := filepath.Join(cfg.DataDir, "tui.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return fmt.Errorf("open TUI log file: %w", err)
	}
	defer logFile.Close() //nolint:errcheck

	// Save original fd 1 and 2 before overwriting them.
	savedStdoutFd, err := syscall.Dup(1)
	if err != nil {
		return fmt.Errorf("save stdout fd: %w", err)
	}
	savedStderrFd, err := syscall.Dup(2)
	if err != nil {
		syscall.Close(savedStdoutFd) //nolint:errcheck
		return fmt.Errorf("save stderr fd: %w", err)
	}

	// Swap Go-level variables and file descriptors to log file.
	origStdout, origStderr := os.Stdout, os.Stderr
	os.Stdout = logFile
	os.Stderr = logFile
	syscall.Dup2(int(logFile.Fd()), 1) //nolint:errcheck
	syscall.Dup2(int(logFile.Fd()), 2) //nolint:errcheck

	// Re-point slog at the log file.
	logger := hclog.New(logFile, hclog.Options{Level: slog.LevelInfo})
	slog.SetDefault(logger)
	ctx = hclog.NewContext(ctx, logger)

	mgr := substrate.NewManager(cfg)
	weStarted := false

	// Start substrate if it's not already running.
	if !isSubstrateRunning(cfg) {
		lockFile, err := acquireLock(cfg)
		if err != nil {
			os.Stdout, os.Stderr = origStdout, origStderr
			return err
		}
		defer lockFile.Close() //nolint:errcheck

		if err := mgr.Up(ctx); err != nil {
			os.Stdout, os.Stderr = origStdout, origStderr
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
	os.Stdout = origStdout
	os.Stderr = origStderr
	syscall.Dup2(savedStdoutFd, 1) //nolint:errcheck
	syscall.Dup2(savedStderrFd, 2) //nolint:errcheck
	syscall.Close(savedStdoutFd)   //nolint:errcheck
	syscall.Close(savedStderrFd)   //nolint:errcheck

	p := tea.NewProgram(tui.New())
	_, err = p.Run()

	_ = weStarted // will be used for status display in later tickets
	return err
}
