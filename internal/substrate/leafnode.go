package substrate

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"
)

// Leafnode manages a TCP listener that spawns per-connection leafnode
// processes, passing the accepted socket fd as stdin/stdout. This is
// the inetd-style daemon wrapper required because leafnode calls
// getpeername() on its stdin — which fails with pipes but works with
// real TCP sockets. This is standard POSIX and portable across *nix.
type Leafnode struct {
	cfg      Config
	listener net.Listener

	mu    sync.Mutex
	procs []*exec.Cmd // tracked child processes
	done  chan struct{}
	wg    sync.WaitGroup // tracks in-flight connection handlers
}

func (l *Leafnode) generateConfig() (string, error) {
	spoolDir := filepath.Join(l.cfg.DataDir, "leafnode", "spool")

	content := fmt.Sprintf(`## Honeycomb leafnode configuration — generated, do not edit

hostname = honeycomb.local
expire = 365
spooldir = %s
`, spoolDir)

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

	l.done = make(chan struct{})

	// Accept loop goroutine — owned by Leafnode.Start, stopped by Leafnode.Stop.
	go l.acceptLoop(confPath)

	return nil
}

func (l *Leafnode) acceptLoop(confPath string) {
	for {
		conn, err := l.listener.Accept()
		if err != nil {
			select {
			case <-l.done:
				return // listener closed by Stop
			default:
				fmt.Fprintf(os.Stderr, "leafnode accept: %v\n", err)
				continue
			}
		}

		l.wg.Add(1)
		go l.handleConnection(conn, confPath)
	}
}

func (l *Leafnode) handleConnection(conn net.Conn, confPath string) {
	defer l.wg.Done()
	defer conn.Close() //nolint:errcheck

	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		fmt.Fprintf(os.Stderr, "leafnode: expected TCP connection, got %T\n", conn)
		return
	}

	// Get the underlying file descriptor from the TCP connection.
	// This is the POSIX fd-passing trick that makes getpeername() work.
	file, err := tcpConn.File()
	if err != nil {
		fmt.Fprintf(os.Stderr, "leafnode: get fd: %v\n", err)
		return
	}
	defer file.Close() //nolint:errcheck

	cmd := exec.Command(l.cfg.LeafnodeBin, "-F", confPath)
	cmd.Stdin = file
	cmd.Stdout = file
	cmd.Stderr = os.Stderr

	l.mu.Lock()
	l.procs = append(l.procs, cmd)
	l.mu.Unlock()

	if err := cmd.Run(); err != nil {
		if cmd.ProcessState == nil || !cmd.ProcessState.Exited() {
			fmt.Fprintf(os.Stderr, "leafnode process: %v\n", err)
		}
	}
}

// Stop closes the TCP listener and waits for in-flight leafnode
// processes to finish (up to 5 seconds). Safe to call multiple times.
func (l *Leafnode) Stop() error {
	if l.listener == nil {
		return nil
	}

	close(l.done)
	l.listener.Close() //nolint:errcheck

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
