package process

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

// Event reports a process exit to the broker.
type Event struct {
	Name     string // process name
	ExitCode int    // exit code, -1 if killed by signal
	Err      error  // non-nil if process exited non-zero (*exec.ExitError) or wait failed
}

// ProcessStatus describes the state of a managed process.
type ProcessStatus struct {
	Name    string
	Running bool
	PID     int
}

type managedProcess struct {
	name string
	cmd  *exec.Cmd
	done chan struct{}
}

// ErrNotFound is returned when a process name is not in the manager.
var ErrNotFound = errors.New("process not found")

// Manager spawns and tracks named subprocesses, reporting exits on a channel.
type Manager struct {
	mu     sync.RWMutex
	procs  map[string]*managedProcess
	events chan Event
	output *os.File // if set, child stdout/stderr go here instead of os.Stdout/os.Stderr
}

// NewManager creates a process manager with a buffered events channel.
func NewManager() *Manager {
	return &Manager{
		procs:  make(map[string]*managedProcess),
		events: make(chan Event, 16),
	}
}

// WithOutput sets a file for child process stdout/stderr. Without this,
// children inherit os.Stdout/os.Stderr which may be the terminal.
// This is needed when the TUI has restored terminal I/O but child
// processes should still write to a log file. Must be called before Start.
func (m *Manager) WithOutput(f *os.File) *Manager {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.output = f
	return m
}

// Events returns the read-only channel of process exit events.
// The caller MUST consume this channel — exit goroutines block on send.
// If the channel fills (buffer 16), exit goroutines will block and leak,
// but the process has already been removed from the manager and marked done.
func (m *Manager) Events() <-chan Event {
	return m.events
}

// Start spawns a named subprocess. Returns error if the name is already
// in use, dir is empty, or the process fails to start. The subprocess
// inherits the broker's stdout/stderr.
//
// dir is required (non-empty): every managed process must launch in an
// explicit, intended working directory. Permitting "" would silently
// default to the broker's cwd, which is how stages have historically
// corrupted the user's workspace. Callers pass a per-task worktree
// path, the repo root, or "." — never "".
//
// Context cancellation triggers a graceful Stop (SIGTERM), matching the
// substrate pattern. The child is NOT started via CommandContext (which
// would SIGKILL on cancel) — instead a goroutine watches ctx.Done().
func (m *Manager) Start(ctx context.Context, name string, env []string, dir string, cmd string, args ...string) error {
	if dir == "" {
		return fmt.Errorf("start process %q: dir is required", name)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.procs[name]; exists {
		return fmt.Errorf("process %q already running", name)
	}

	// Plain exec.Command (not CommandContext) so the caller's context
	// doesn't kill long-lived children. Stop() handles graceful shutdown.
	c := exec.Command(cmd, args...)
	if m.output != nil {
		c.Stdout = m.output
		c.Stderr = m.output
	} else {
		c.Stdout = os.Stdout
		c.Stderr = os.Stderr
	}
	c.Dir = dir
	if len(env) > 0 {
		c.Env = append(os.Environ(), env...)
	}

	if err := c.Start(); err != nil {
		return fmt.Errorf("start process %q: %w", name, err)
	}

	mp := &managedProcess{
		name: name,
		cmd:  c,
		done: make(chan struct{}),
	}
	m.procs[name] = mp

	// Wire context cancellation to graceful SIGTERM + SIGKILL, matching
	// the substrate pattern. Check pointer identity before signaling to
	// avoid killing a later process that reuses the same name.
	done := mp.done
	go func(mp *managedProcess) {
		select {
		case <-ctx.Done():
			m.mu.RLock()
			current := m.procs[name]
			m.mu.RUnlock()
			if current != mp || mp.cmd.Process == nil {
				return
			}
			mp.cmd.Process.Signal(syscall.SIGTERM) //nolint:errcheck

			// Wait for graceful exit or escalate to SIGKILL.
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				m.mu.RLock()
				current = m.procs[name]
				m.mu.RUnlock()
				if current == mp && mp.cmd.Process != nil {
					mp.cmd.Process.Kill() //nolint:errcheck
				}
			}
		case <-done:
		}
	}(mp)

	// Goroutine waits for process exit and sends event.
	// Owned by Start, cleaned up when process exits.
	go func() {
		err := c.Wait()

		exitCode := 0
		if err != nil {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				exitCode = exitErr.ExitCode()
			} else {
				exitCode = -1
			}
		}

		// Remove from map BEFORE closing done so Stop callers see
		// consistent state — Running()/Status() won't report a stopped
		// process, and re-Start with the same name won't fail.
		m.mu.Lock()
		delete(m.procs, name)
		m.mu.Unlock()

		close(mp.done)

		m.events <- Event{
			Name:     name,
			ExitCode: exitCode,
			Err:      err,
		}
	}()

	return nil
}

// Stop sends SIGTERM to the named process and waits up to 5 seconds
// before SIGKILL. Returns error if process not found.
func (m *Manager) Stop(name string) error {
	m.mu.RLock()
	mp, exists := m.procs[name]
	m.mu.RUnlock()

	if !exists {
		return fmt.Errorf("process %q: %w", name, ErrNotFound)
	}

	if mp.cmd.Process == nil {
		return nil
	}

	if err := mp.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) || errors.Is(err, os.ErrProcessDone) {
			<-mp.done
			return nil
		}
		return fmt.Errorf("signal process %q: %w", name, err)
	}

	select {
	case <-mp.done:
	case <-time.After(5 * time.Second):
		if err := mp.cmd.Process.Kill(); err != nil {
			if errors.Is(err, os.ErrProcessDone) {
				<-mp.done
				return nil
			}
			return fmt.Errorf("kill process %q: %w", name, err)
		}
		<-mp.done
	}

	return nil
}

// StopAll stops all running processes in parallel so shutdown latency
// is bounded by the slowest process, not the sum. Returns the first
// real error. Processes that exit on their own are treated as success.
func (m *Manager) StopAll() error {
	m.mu.RLock()
	names := make([]string, 0, len(m.procs))
	for name := range m.procs {
		names = append(names, name)
	}
	m.mu.RUnlock()

	var (
		firstErr error
		errMu    sync.Mutex
		wg       sync.WaitGroup
	)

	for _, name := range names {
		wg.Add(1)
		go func(n string) {
			defer wg.Done()
			if err := m.Stop(n); err != nil {
				if errors.Is(err, ErrNotFound) {
					return
				}
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
			}
		}(name)
	}

	wg.Wait()
	return firstErr
}

// Status returns the status of a named process.
func (m *Manager) Status(name string) (ProcessStatus, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	mp, exists := m.procs[name]
	if !exists {
		return ProcessStatus{}, fmt.Errorf("process %q: %w", name, ErrNotFound)
	}

	pid := 0
	if mp.cmd.Process != nil {
		pid = mp.cmd.Process.Pid
	}

	return ProcessStatus{
		Name:    name,
		Running: true,
		PID:     pid,
	}, nil
}

// Running returns the names of all currently running processes.
func (m *Manager) Running() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	names := make([]string, 0, len(m.procs))
	for name := range m.procs {
		names = append(names, name)
	}
	return names
}
