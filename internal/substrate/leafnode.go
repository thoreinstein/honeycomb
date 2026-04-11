package substrate

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/theappiary/honeycomb/internal/config"
)

// Leafnode manages a TCP listener that spawns per-connection leafnode
// processes, passing the accepted socket fd as stdin/stdout. This is
// the inetd-style daemon wrapper required because leafnode calls
// getpeername() on its stdin — which fails with pipes but works with
// real TCP sockets. This is standard POSIX and portable across *nix.
type Leafnode struct {
	cfg       *config.Config
	listener  net.Listener
	logOutput *os.File // if set, child stderr goes here instead of os.Stderr

	mu       sync.Mutex  // guards procs and stopping flag
	procs    []*exec.Cmd // tracked child processes
	stopping bool        // set by Stop before wg.Wait
	done     chan struct{}
	wg       sync.WaitGroup // tracks in-flight connection handlers
	stopOnce sync.Once
}

func (l *Leafnode) spoolDir() string {
	return filepath.Join(l.cfg.DataDir, "leafnode", "spool")
}

func (l *Leafnode) generateConfig() (string, error) {
	// Note: spooldir is set via -d flag, not in the config file.
	// run_as_user avoids chown permission errors in non-root environments.
	content := fmt.Sprintf(`## Honeycomb leafnode configuration — generated, do not edit

hostname = honeycomb.local
expire = 365
create_all_links = 1
run_as_user = %s
`, l.cfg.User)
	return content, nil
}

func (l *Leafnode) writeConfig() (string, error) {
	content, err := l.generateConfig()
	if err != nil {
		return "", err
	}
	path := filepath.Join(l.cfg.DataDir, "leafnode", "config")
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		return "", fmt.Errorf("write leafnode config: %w", err)
	}
	return path, nil
}

// Start writes the config, opens a TCP listener, and runs an accept
// loop that spawns leafnode for each connection. The accept loop runs
// in a goroutine owned by Start and stopped by Stop.
func (l *Leafnode) Start(ctx context.Context) error {
	if l.cfg.LeafnodeBin == "" {
		return fmt.Errorf("leafnode start: binary not found (set HONEYCOMB_LEAFNODE_BIN or add leafnode to PATH)")
	}

	confPath, err := l.writeConfig()
	if err != nil {
		return fmt.Errorf("leafnode start: %w", err)
	}

	addr := fmt.Sprintf("127.0.0.1:%d", l.cfg.NNTPPort)
	l.listener, err = net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("leafnode start: listen %s: %w", addr, err)
	}

	// Reset lifecycle state for a clean start (supports Up/Down/Up cycles).
	l.done = make(chan struct{})
	l.stopOnce = sync.Once{}
	l.mu.Lock()
	l.procs = nil
	l.stopping = false
	l.mu.Unlock()

	// Accept loop goroutine — owned by Leafnode.Start, stopped by Leafnode.Stop.
	// Capture listener and done by value so a concurrent Stop/Start cycle
	// doesn't cause the old goroutine to read the new struct fields.
	go l.acceptLoop(l.listener, l.done, confPath)

	// Wire context cancellation to Stop, matching ngircd/dolt behavior.
	// Capture done locally to avoid racing with Stop/Start field replacement.
	done := l.done
	go func() {
		select {
		case <-ctx.Done():
			l.Stop() //nolint:errcheck
		case <-done:
		}
	}()

	return nil
}

func (l *Leafnode) acceptLoop(ln net.Listener, done <-chan struct{}, confPath string) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-done:
				return // listener closed by Stop
			default:
				slog.Error("leafnode accept error", "error", err)
				continue
			}
		}

		// Hold mu while checking stopping + wg.Add to prevent Add
		// concurrent with wg.Wait (which panics).
		l.mu.Lock()
		if l.stopping {
			l.mu.Unlock()
			conn.Close() //nolint:errcheck
			return
		}
		l.wg.Add(1)
		l.mu.Unlock()

		go l.handleConnection(conn, confPath)
	}
}

func (l *Leafnode) handleConnection(conn net.Conn, confPath string) {
	defer l.wg.Done()

	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		conn.Close() //nolint:errcheck
		slog.Error("leafnode: unexpected connection type", "type", fmt.Sprintf("%T", conn))
		return
	}

	// Get the underlying file descriptor from the TCP connection.
	// File() dups the fd, so close the original immediately to avoid
	// double-ownership. This matches the proven séance daemon pattern.
	file, err := tcpConn.File()
	conn.Close() //nolint:errcheck
	if err != nil {
		slog.Error("leafnode: get fd failed", "error", err)
		return
	}
	defer file.Close() //nolint:errcheck

	// -e = log to stderr (not syslog)
	// -d = spool directory (must be a flag, not a config option)
	// -F = alternative config file
	cmd := exec.Command(l.cfg.LeafnodeBin, "-e", "-d", l.spoolDir(), "-F", confPath)
	cmd.Stdin = file
	cmd.Stdout = file
	if l.logOutput != nil {
		cmd.Stderr = l.logOutput
	} else {
		cmd.Stderr = os.Stderr
	}
	// LEAFNODE_CONF_DIR prevents leafnode 2.x from defaulting to its
	// read-only nix store path for config lookups.
	cmd.Env = append(os.Environ(), "LEAFNODE_CONF_DIR="+filepath.Dir(confPath))

	l.mu.Lock()
	l.procs = append(l.procs, cmd)
	l.mu.Unlock()

	if err := cmd.Run(); err != nil {
		if cmd.ProcessState == nil || !cmd.ProcessState.Exited() {
			slog.Warn("leafnode process exited", "error", err)
		}
	}

	// Remove from tracked procs now that the process has exited.
	// Prevents unbounded growth and avoids killing recycled PIDs in Stop.
	l.mu.Lock()
	for i, c := range l.procs {
		if c == cmd {
			l.procs[i] = l.procs[len(l.procs)-1]
			l.procs = l.procs[:len(l.procs)-1]
			break
		}
	}
	l.mu.Unlock()
}

// Stop closes the TCP listener and waits for in-flight leafnode
// processes to finish (up to 5 seconds). Safe to call multiple times.
func (l *Leafnode) Stop() error {
	if l.listener == nil {
		return nil
	}

	l.stopOnce.Do(func() {
		// Set stopping under lock before closing listener so acceptLoop
		// won't call wg.Add after we start wg.Wait.
		l.mu.Lock()
		l.stopping = true
		l.mu.Unlock()

		close(l.done)
		l.listener.Close() //nolint:errcheck
	})

	finished := make(chan struct{})
	go func() {
		l.wg.Wait()
		close(finished)
	}()

	select {
	case <-finished:
		return nil
	case <-time.After(5 * time.Second):
		l.mu.Lock()
		for _, cmd := range l.procs {
			if cmd.Process != nil {
				cmd.Process.Kill() //nolint:errcheck
			}
		}
		l.mu.Unlock()
		<-finished
		return nil
	}
}

// EnsureNewsgroups writes the leafnode groupinfo file and creates spool
// directories so leafnode accepts POSTs to the given groups.
//
// Leafnode 2.x groupinfo format (TAB-separated):
//
//	#A <count>
//	name\tstatus\tlast\tfirst\tage\tdescription
func (l *Leafnode) EnsureNewsgroups(groups []string) error {
	groupinfoDir := filepath.Join(l.spoolDir(), "leaf.node")
	if err := os.MkdirAll(groupinfoDir, 0770); err != nil {
		return fmt.Errorf("create leaf.node dir: %w", err)
	}

	var buf []byte
	buf = append(buf, []byte(fmt.Sprintf("#A %d\n", len(groups)))...)
	for _, g := range groups {
		// status=y (posting allowed), last=0, first=1, age=0, desc
		buf = append(buf, []byte(fmt.Sprintf("%s\ty\t0\t1\t0\t-x-\n", g))...)
	}

	// Atomic write: leafnode mmap's groupinfo, so truncating an open
	// file could cause SIGBUS. Write to a temp file and rename.
	tmp, err := os.CreateTemp(groupinfoDir, "groupinfo.*")
	if err != nil {
		return fmt.Errorf("create temp groupinfo: %w", err)
	}
	tmpPath := tmp.Name()

	if _, err := tmp.Write(buf); err != nil {
		tmp.Close()        //nolint:errcheck
		os.Remove(tmpPath) //nolint:errcheck
		return fmt.Errorf("write temp groupinfo: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath) //nolint:errcheck
		return fmt.Errorf("close temp groupinfo: %w", err)
	}

	groupinfoPath := filepath.Join(groupinfoDir, "groupinfo")
	if err := os.Rename(tmpPath, groupinfoPath); err != nil {
		os.Remove(tmpPath) //nolint:errcheck
		return fmt.Errorf("rename groupinfo: %w", err)
	}

	// Create spool directories — leafnode expects a directory per group
	// component (dots become path separators).
	for _, g := range groups {
		dir := filepath.Join(l.spoolDir(), filepath.FromSlash(dotToSlash(g)))
		if err := os.MkdirAll(dir, 0770); err != nil {
			return fmt.Errorf("create spool dir for %s: %w", g, err)
		}
	}
	return nil
}

// dotToSlash converts dotted newsgroup names to slash-separated paths.
func dotToSlash(group string) string {
	result := make([]byte, len(group))
	for i := range group {
		if group[i] == '.' {
			result[i] = '/'
		} else {
			result[i] = group[i]
		}
	}
	return string(result)
}

// HealthCheck connects to the NNTP port and verifies the greeting.
func (l *Leafnode) HealthCheck(ctx context.Context) error {
	addr := fmt.Sprintf("127.0.0.1:%d", l.cfg.NNTPPort)
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return fmt.Errorf("leafnode health: dial %s: %w", addr, err)
	}
	defer conn.Close() //nolint:errcheck

	if deadline, ok := ctx.Deadline(); ok {
		conn.SetDeadline(deadline) //nolint:errcheck
	} else {
		conn.SetDeadline(time.Now().Add(2 * time.Second)) //nolint:errcheck
	}

	buf := make([]byte, 512)
	n, err := conn.Read(buf)
	if err != nil {
		return fmt.Errorf("leafnode health: read greeting: %w", err)
	}

	greeting := string(buf[:n])
	if len(greeting) < 3 || (greeting[:3] != "200" && greeting[:3] != "201") {
		return fmt.Errorf("leafnode health: unexpected greeting: %s", greeting)
	}

	fmt.Fprintf(conn, "QUIT\r\n") //nolint:errcheck
	return nil
}
