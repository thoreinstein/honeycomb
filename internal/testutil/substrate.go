package testutil

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/theappiary/honeycomb/internal/config"
)

// binAvailable returns true if the binary is on PATH or the env var
// override points to an existing file.
func binAvailable(name, envVar string) bool {
	if v := os.Getenv(envVar); v != "" {
		_, err := os.Stat(v)
		return err == nil
	}
	_, err := exec.LookPath(name)
	return err == nil
}

// RequireSubstrate skips the test if any substrate binary (ngircd,
// leafnode, dolt) is unavailable. Checks both PATH and HONEYCOMB_*_BIN
// env var overrides. Call at the top of integration tests that need
// all three services.
func RequireSubstrate(t *testing.T) {
	t.Helper()
	RequireDolt(t)
	RequireNGIRCd(t)
	RequireLeafnode(t)
}

// RequireDolt skips the test if the dolt binary is unavailable.
func RequireDolt(t *testing.T) {
	t.Helper()
	if !binAvailable("dolt", "HONEYCOMB_DOLT_BIN") {
		t.Skipf("dolt not available; set HONEYCOMB_DOLT_BIN or run inside nix develop")
	}
}

// RequireNGIRCd skips the test if the ngircd binary is unavailable.
func RequireNGIRCd(t *testing.T) {
	t.Helper()
	if !binAvailable("ngircd", "HONEYCOMB_NGIRCD_BIN") {
		t.Skipf("ngircd not available; set HONEYCOMB_NGIRCD_BIN or run inside nix develop")
	}
}

// RequireLeafnode skips the test if the leafnode binary is unavailable.
func RequireLeafnode(t *testing.T) {
	t.Helper()
	if !binAvailable("leafnode", "HONEYCOMB_LEAFNODE_BIN") {
		t.Skipf("leafnode not available; set HONEYCOMB_LEAFNODE_BIN or run inside nix develop")
	}
}

// DoltDB starts a temporary Dolt SQL server, creates the honeycomb
// database and pipeline_runs table, and returns a connected *sql.DB.
// The server is stopped and temp dirs cleaned up when the test ends.
// Calls RequireDolt internally — skips if dolt binary is unavailable.
func DoltDB(t *testing.T) *sql.DB {
	t.Helper()
	RequireDolt(t)

	noEnv := func(string) string { return "" }
	cfg, err := config.Resolve(
		config.WithHomeDir(t.TempDir()),
		config.WithWorkDir(t.TempDir()),
		config.WithEnvFunc(noEnv),
	)
	if err != nil {
		t.Fatalf("DoltDB: resolve config: %v", err)
	}
	cfg.DataDir = t.TempDir()
	cfg.DoltPort = 13307

	if err := cfg.EnsureDataDirs(); err != nil {
		t.Fatalf("DoltDB: ensure dirs: %v", err)
	}

	// Init dolt repo.
	dataDir := fmt.Sprintf("%s/dolt/data", cfg.DataDir)
	initCmd := exec.Command(cfg.DoltBin, "init")
	initCmd.Dir = dataDir
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("DoltDB: dolt init: %v\n%s", err, out)
	}

	// Write minimal config.
	confPath := fmt.Sprintf("%s/dolt/config.yaml", cfg.DataDir)
	confContent := fmt.Sprintf("log_level: info\nlistener:\n    host: 127.0.0.1\n    port: %d\n    max_connections: 100\n", cfg.DoltPort)
	if err := os.WriteFile(confPath, []byte(confContent), 0600); err != nil {
		t.Fatalf("DoltDB: write config: %v", err)
	}

	// Start dolt sql-server.
	serverCmd := exec.Command(cfg.DoltBin, "sql-server", "--config", confPath)
	serverCmd.Dir = dataDir
	if err := serverCmd.Start(); err != nil {
		t.Fatalf("DoltDB: start server: %v", err)
	}
	t.Cleanup(func() {
		if serverCmd.Process != nil {
			serverCmd.Process.Kill() //nolint:errcheck
			serverCmd.Wait()         //nolint:errcheck
		}
	})

	// Wait for server to be healthy.
	dsn := fmt.Sprintf("root@tcp(127.0.0.1:%d)/?timeout=5s&readTimeout=5s&writeTimeout=5s&parseTime=true", cfg.DoltPort)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var db *sql.DB
	for {
		db, err = sql.Open("mysql", dsn)
		if err == nil {
			if err = db.PingContext(ctx); err == nil {
				break
			}
			db.Close() //nolint:errcheck
		}
		select {
		case <-ctx.Done():
			t.Fatalf("DoltDB: server did not become healthy within 15s")
		case <-time.After(200 * time.Millisecond):
		}
	}
	db.Close() //nolint:errcheck

	// Create database and pipeline_runs table.
	db, err = sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("DoltDB: open for setup: %v", err)
	}
	if _, err := db.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS honeycomb"); err != nil {
		db.Close() //nolint:errcheck
		t.Fatalf("DoltDB: create database: %v", err)
	}
	if _, err := db.ExecContext(ctx, "USE honeycomb"); err != nil {
		db.Close() //nolint:errcheck
		t.Fatalf("DoltDB: use honeycomb: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS pipeline_runs (
		run_id      VARCHAR(36) PRIMARY KEY,
		ticket_id   VARCHAR(255) NOT NULL,
		state       VARCHAR(20) NOT NULL,
		stage       VARCHAR(50) NOT NULL,
		gate_index  INT NOT NULL DEFAULT 0,
		retry_count INT NOT NULL DEFAULT 0,
		created_at  TIMESTAMP NOT NULL,
		updated_at  TIMESTAMP NOT NULL
	)`); err != nil {
		db.Close() //nolint:errcheck
		t.Fatalf("DoltDB: create table: %v", err)
	}
	db.Close() //nolint:errcheck

	// Return a connection to the honeycomb database.
	hcDSN := fmt.Sprintf("root@tcp(127.0.0.1:%d)/honeycomb?timeout=5s&readTimeout=5s&writeTimeout=5s&parseTime=true", cfg.DoltPort)
	db, err = sql.Open("mysql", hcDSN)
	if err != nil {
		t.Fatalf("DoltDB: open honeycomb db: %v", err)
	}
	t.Cleanup(func() { db.Close() }) //nolint:errcheck

	return db
}
