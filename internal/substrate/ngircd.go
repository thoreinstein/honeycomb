package substrate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"text/template"
	"time"
)

var ngircdConfigTmpl = template.Must(template.New("ngircd.conf").Parse(`
[Global]
	Name = honeycomb.local
	Listen = 127.0.0.1
	Ports = {{ .IRCPort }}
	ServerUID = {{ .User }}
	ServerGID = {{ .Group }}
	PidFile = {{ .PidFile }}
	MotdPhrase = "Honeycomb substrate"

[Options]
	PAM = no
	DNS = no

[Channel]
	Name = #honeycomb
	Modes = +P
	Topic = Honeycomb agent coordination
`))

// NGIRCd manages the lifecycle of an ngircd IRC server process.
type NGIRCd struct {
	cfg  Config
	cmd  *exec.Cmd
	done chan error // receives the result of cmd.Wait
}

type ngircdTemplateData struct {
	IRCPort int
	User    string
	Group   string
	PidFile string
}

func (n *NGIRCd) generateConfig() (string, error) {
	data := ngircdTemplateData{
		IRCPort: n.cfg.IRCPort,
		User:    n.cfg.User,
		Group:   n.cfg.Group,
		PidFile: filepath.Join(n.cfg.DataDir, "ngircd.pid"),
	}
	var buf bytes.Buffer
	if err := ngircdConfigTmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("ngircd config template: %w", err)
	}
	return buf.String(), nil
}

func (n *NGIRCd) writeConfig() (string, error) {
	content, err := n.generateConfig()
	if err != nil {
		return "", err
	}
	path := filepath.Join(n.cfg.DataDir, "ngircd.conf")
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		return "", fmt.Errorf("write ngircd.conf: %w", err)
	}
	return path, nil
}

// Start writes the config and launches ngircd in foreground mode.
func (n *NGIRCd) Start(ctx context.Context) error {
	if n.cfg.NGIRCdBin == "" {
		return fmt.Errorf("ngircd start: binary not found (set HONEYCOMB_NGIRCD_BIN or add ngircd to PATH)")
	}

	confPath, err := n.writeConfig()
	if err != nil {
		return fmt.Errorf("ngircd start: %w", err)
	}

	// -n = foreground (no daemonization)
	n.cmd = exec.CommandContext(ctx, n.cfg.NGIRCdBin, "-n", "-f", confPath)
	n.cmd.Stdout = os.Stdout
	n.cmd.Stderr = os.Stderr

	if err := n.cmd.Start(); err != nil {
		return fmt.Errorf("ngircd start: %w", err)
	}

	// Goroutine owned by NGIRCd.Start, collected by NGIRCd.Stop.
	n.done = make(chan error, 1)
	go func() {
		n.done <- n.cmd.Wait()
	}()

	return nil
}

// Stop sends SIGTERM to ngircd and waits up to 5 seconds before SIGKILL.
// Safe to call multiple times.
func (n *NGIRCd) Stop() error {
	if n.cmd == nil || n.cmd.Process == nil {
		return nil
	}

	defer func() {
		n.cmd = nil
		n.done = nil
	}()

	if err := n.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) || errors.Is(err, os.ErrProcessDone) {
			<-n.done
			return nil
		}
		return fmt.Errorf("ngircd signal: %w", err)
	}

	select {
	case <-n.done:
		return nil
	case <-time.After(5 * time.Second):
		if err := n.cmd.Process.Kill(); err != nil {
			return fmt.Errorf("ngircd kill: %w", err)
		}
		<-n.done
		return nil
	}
}

// HealthCheck connects to the IRC port and verifies ngircd responds to PING.
func (n *NGIRCd) HealthCheck(ctx context.Context) error {
	addr := fmt.Sprintf("127.0.0.1:%d", n.cfg.IRCPort)
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return fmt.Errorf("ngircd health: dial %s: %w", addr, err)
	}
	defer conn.Close() //nolint:errcheck

	if deadline, ok := ctx.Deadline(); ok {
		conn.SetDeadline(deadline) //nolint:errcheck
	} else {
		conn.SetDeadline(time.Now().Add(2 * time.Second)) //nolint:errcheck
	}

	_, err = fmt.Fprintf(conn, "PING :%s\r\n", sanitize("honeycomb"))
	if err != nil {
		return fmt.Errorf("ngircd health: send PING: %w", err)
	}

	buf := make([]byte, 512)
	_, err = conn.Read(buf)
	if err != nil {
		return fmt.Errorf("ngircd health: read response: %w", err)
	}

	return nil
}
