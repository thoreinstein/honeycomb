package substrate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/theappiary/honeycomb/internal/config"
)

// DoltServer manages the lifecycle of a Dolt SQL server process.
type DoltServer struct {
	cfg      *config.Config
	cmd      *exec.Cmd
	done     chan struct{} // closed when process exits
	stopOnce sync.Once
}

func (d *DoltServer) generateConfig() (string, error) {
	content := fmt.Sprintf(`log_level: info
listener:
    host: 127.0.0.1
    port: %d
    max_connections: 100
`, d.cfg.DoltPort)

	return content, nil
}

func (d *DoltServer) writeConfig() (string, error) {
	content, err := d.generateConfig()
	if err != nil {
		return "", err
	}
	configDir := filepath.Join(d.cfg.DataDir, "dolt")
	path := filepath.Join(configDir, "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		return "", fmt.Errorf("write dolt config: %w", err)
	}
	return path, nil
}

func (d *DoltServer) dataDir() string {
	return filepath.Join(d.cfg.DataDir, "dolt", "data")
}

func (d *DoltServer) needsInit() bool {
	_, err := os.Stat(filepath.Join(d.dataDir(), ".dolt"))
	return os.IsNotExist(err)
}

func (d *DoltServer) initRepo(ctx context.Context) error {
	cmd := exec.CommandContext(ctx, d.cfg.DoltBin, "init")
	cmd.Dir = d.dataDir()
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("dolt init: %w", err)
	}
	return nil
}

// Start initializes the Dolt data directory if needed, writes the config,
// and launches dolt sql-server.
func (d *DoltServer) Start(ctx context.Context) error {
	if d.cfg.DoltBin == "" {
		return fmt.Errorf("dolt start: binary not found (set HONEYCOMB_DOLT_BIN or add dolt to PATH)")
	}

	if d.needsInit() {
		if err := d.initRepo(ctx); err != nil {
			return fmt.Errorf("dolt start: %w", err)
		}
	}

	confPath, err := d.writeConfig()
	if err != nil {
		return fmt.Errorf("dolt start: %w", err)
	}

	// Plain exec.Command (not CommandContext) so context cancellation
	// doesn't SIGKILL the process — we want graceful SIGTERM via Stop().
	d.cmd = exec.Command(d.cfg.DoltBin, "sql-server", "--config", confPath)
	d.cmd.Dir = d.dataDir()
	d.cmd.Stdout = os.Stdout
	d.cmd.Stderr = os.Stderr

	if err := d.cmd.Start(); err != nil {
		return fmt.Errorf("dolt start: %w", err)
	}

	// Reset stop guard for clean lifecycle (supports Up/Down/Up cycles).
	d.done = make(chan struct{})
	d.stopOnce = sync.Once{}

	// Capture locally so goroutines don't race with Stop.
	done := d.done

	go func() {
		d.cmd.Wait() //nolint:errcheck // exit status not needed; done signals completion
		close(done)
	}()

	// Wire context cancellation to graceful Stop.
	go func() {
		select {
		case <-ctx.Done():
			d.Stop() //nolint:errcheck
		case <-done:
		}
	}()

	return nil
}

// Stop sends SIGTERM to the Dolt server and waits up to 5 seconds
// before SIGKILL. Concurrency-safe and idempotent.
func (d *DoltServer) Stop() error {
	if d.cmd == nil || d.cmd.Process == nil {
		return nil
	}

	var stopErr error
	d.stopOnce.Do(func() {
		cmd := d.cmd
		done := d.done

		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			if errors.Is(err, syscall.ESRCH) || errors.Is(err, os.ErrProcessDone) {
				<-done
				return
			}
			stopErr = fmt.Errorf("dolt signal: %w", err)
			return
		}

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			if err := cmd.Process.Kill(); err != nil {
				stopErr = fmt.Errorf("dolt kill: %w", err)
				return
			}
			<-done
		}
	})
	return stopErr
}

// HealthCheck connects to the Dolt SQL server and runs SELECT 1.
func (d *DoltServer) HealthCheck(ctx context.Context) error {
	dsn := fmt.Sprintf("root@tcp(127.0.0.1:%d)/?timeout=5s&readTimeout=5s&writeTimeout=5s", d.cfg.DoltPort)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("dolt health: open: %w", err)
	}
	defer db.Close() //nolint:errcheck

	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("dolt health: ping: %w", err)
	}
	return nil
}

// createDatabase creates the honeycomb database if it doesn't exist.
// Called by the Manager after Dolt is healthy.
func (d *DoltServer) createDatabase(ctx context.Context) error {
	dsn := fmt.Sprintf("root@tcp(127.0.0.1:%d)/?timeout=5s&readTimeout=5s&writeTimeout=5s", d.cfg.DoltPort)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("dolt create database: open: %w", err)
	}
	defer db.Close() //nolint:errcheck

	_, err = db.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS honeycomb")
	if err != nil {
		return fmt.Errorf("dolt create database: %w", err)
	}
	return nil
}

// createPipelineRunsTable creates the pipeline_runs table in the honeycomb
// database if it doesn't already exist. Called by the Manager after
// createDatabase succeeds.
func (d *DoltServer) createPipelineRunsTable(ctx context.Context) error {
	dsn := fmt.Sprintf("root@tcp(127.0.0.1:%d)/honeycomb?timeout=5s&readTimeout=5s&writeTimeout=5s&parseTime=true", d.cfg.DoltPort)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("dolt create pipeline_runs: open: %w", err)
	}
	defer db.Close() //nolint:errcheck

	_, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS pipeline_runs (
		run_id      VARCHAR(36) PRIMARY KEY,
		ticket_id   VARCHAR(255) NOT NULL,
		state       VARCHAR(20) NOT NULL,
		stage       VARCHAR(50) NOT NULL,
		gate_index  INT NOT NULL DEFAULT 0,
		retry_count INT NOT NULL DEFAULT 0,
		created_at  TIMESTAMP NOT NULL,
		updated_at  TIMESTAMP NOT NULL
	)`)
	if err != nil {
		return fmt.Errorf("dolt create pipeline_runs: %w", err)
	}
	return nil
}
