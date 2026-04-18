// Package dolttest spins up a temporary Dolt SQL server for tests
// and wires it through the production migration path.
//
// It lives in its own subpackage (rather than internal/testutil) so
// the substrate package's own integration tests can use the lighter
// RequireDolt helpers from internal/testutil without creating an
// import cycle with substrate.ApplyMigrations.
package dolttest

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/testutil"
)

// freePort returns a TCP port that appeared free at the moment of the
// listen-then-close dance. There is a small race window between the
// close and the subsequent bind in Dolt's sql-server, but it is good
// enough to decouple parallel tests from colliding on a fixed port.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freePort: listen: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		t.Fatalf("freePort: close: %v", err)
	}
	return port
}

// DoltDB starts a temporary Dolt SQL server, creates the honeycomb
// database, applies the embedded migrations, and returns a connected
// *sql.DB. The server is stopped and temp dirs cleaned up when the
// test ends. Calls testutil.RequireDolt internally — skips if the
// dolt binary is unavailable.
func DoltDB(t *testing.T) *sql.DB {
	t.Helper()
	db := DoltDBBare(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := substrate.ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("DoltDB: apply migrations: %v", err)
	}
	return db
}

// DoltDBBare starts a temporary Dolt SQL server, creates the honeycomb
// database, and returns a connected *sql.DB without running migrations.
// Intended for tests that need to manipulate the schema themselves
// (e.g., drift-repair scenarios). Most callers want DoltDB.
func DoltDBBare(t *testing.T) *sql.DB {
	t.Helper()
	testutil.RequireDolt(t)

	noEnv := func(string) string { return "" }
	cfg, err := config.Resolve(
		config.WithHomeDir(t.TempDir()),
		config.WithWorkDir(t.TempDir()),
		config.WithEnvFunc(noEnv),
	)
	if err != nil {
		t.Fatalf("DoltDBBare: resolve config: %v", err)
	}
	cfg.DataDir = t.TempDir()
	// Pick a free ephemeral port so parallel package tests and
	// developer-local Dolt instances don't collide on a fixed value.
	cfg.DoltPort = freePort(t)

	if err := cfg.EnsureDataDirs(); err != nil {
		t.Fatalf("DoltDBBare: ensure dirs: %v", err)
	}

	// Init dolt repo.
	dataDir := fmt.Sprintf("%s/dolt/data", cfg.DataDir)
	initCmd := exec.Command(cfg.DoltBin, "init")
	initCmd.Dir = dataDir
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("DoltDBBare: dolt init: %v\n%s", err, out)
	}

	// Write minimal config.
	confPath := fmt.Sprintf("%s/dolt/config.yaml", cfg.DataDir)
	confContent := fmt.Sprintf("log_level: info\nlistener:\n    host: 127.0.0.1\n    port: %d\n    max_connections: 100\n", cfg.DoltPort)
	if err := os.WriteFile(confPath, []byte(confContent), 0600); err != nil {
		t.Fatalf("DoltDBBare: write config: %v", err)
	}

	// Start dolt sql-server.
	serverCmd := exec.Command(cfg.DoltBin, "sql-server", "--config", confPath)
	serverCmd.Dir = dataDir
	if err := serverCmd.Start(); err != nil {
		t.Fatalf("DoltDBBare: start server: %v", err)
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
			t.Fatalf("DoltDBBare: server did not become healthy within 15s")
		case <-time.After(200 * time.Millisecond):
		}
	}
	db.Close() //nolint:errcheck

	// Create the honeycomb database so callers can apply migrations
	// themselves or inject bespoke schema.
	db, err = sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("DoltDBBare: open for setup: %v", err)
	}
	if _, err := db.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS honeycomb"); err != nil {
		db.Close() //nolint:errcheck
		t.Fatalf("DoltDBBare: create database: %v", err)
	}
	db.Close() //nolint:errcheck

	// Return a connection to the honeycomb database.
	hcDSN := fmt.Sprintf("root@tcp(127.0.0.1:%d)/honeycomb?timeout=5s&readTimeout=5s&writeTimeout=5s&parseTime=true", cfg.DoltPort)
	db, err = sql.Open("mysql", hcDSN)
	if err != nil {
		t.Fatalf("DoltDBBare: open honeycomb db: %v", err)
	}
	t.Cleanup(func() { db.Close() }) //nolint:errcheck

	return db
}
