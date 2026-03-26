package substrate

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func integrationConfig(t *testing.T) Config {
	t.Helper()
	cfg, err := DefaultConfig()
	require.NoError(t, err)

	// Use temp dir to avoid polluting ~/.honeycomb during tests.
	cfg.DataDir = t.TempDir()

	// Use non-standard ports to avoid conflicts with a running substrate.
	cfg.IRCPort = 16667
	cfg.NNTPPort = 11119
	cfg.DoltPort = 13307

	return cfg
}

func TestIntegration_NGIRCd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	cfg := integrationConfig(t)
	if cfg.NGIRCdBin == "" {
		t.Skip("ngircd binary not found — skipping")
	}
	require.NoError(t, cfg.EnsureDataDirs())

	n := &NGIRCd{cfg: cfg}
	ctx := context.Background()

	// Start
	err := n.Start(ctx)
	require.NoError(t, err)

	// Health check with retries
	err = waitForHealthy(ctx, "ngircd", n.HealthCheck, 10*time.Second)
	assert.NoError(t, err)

	// Stop
	err = n.Stop()
	assert.NoError(t, err)
}

func TestIntegration_Leafnode(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	cfg := integrationConfig(t)
	if cfg.LeafnodeBin == "" {
		t.Skip("leafnode binary not found — skipping")
	}
	require.NoError(t, cfg.EnsureDataDirs())

	l := &Leafnode{cfg: cfg}
	ctx := context.Background()

	// Start
	err := l.Start(ctx)
	require.NoError(t, err)

	// Health check with retries
	err = waitForHealthy(ctx, "leafnode", l.HealthCheck, 10*time.Second)
	assert.NoError(t, err)

	// Stop
	err = l.Stop()
	assert.NoError(t, err)
}

func TestIntegration_DoltServer(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	cfg := integrationConfig(t)
	if cfg.DoltBin == "" {
		t.Skip("dolt binary not found — skipping")
	}
	require.NoError(t, cfg.EnsureDataDirs())

	d := &DoltServer{cfg: cfg}
	ctx := context.Background()

	// Start
	err := d.Start(ctx)
	require.NoError(t, err)

	// Health check with retries
	err = waitForHealthy(ctx, "dolt", d.HealthCheck, 15*time.Second)
	assert.NoError(t, err)

	// Create database
	err = d.createDatabase(ctx)
	assert.NoError(t, err)

	// Stop
	err = d.Stop()
	assert.NoError(t, err)
}

func TestIntegration_ManagerUpDown(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	cfg := integrationConfig(t)
	if cfg.NGIRCdBin == "" || cfg.LeafnodeBin == "" || cfg.DoltBin == "" {
		t.Skip("one or more substrate binaries not found — skipping")
	}
	mgr := NewManager(cfg)
	ctx := context.Background()

	// Up
	err := mgr.Up(ctx)
	require.NoError(t, err)

	// All services should be healthy
	statuses := mgr.Status()
	for _, s := range statuses {
		assert.True(t, s.Healthy, "%s should be healthy: %s", s.Name, s.Error)
	}

	// Down
	err = mgr.Down()
	assert.NoError(t, err)

	// Services should no longer be healthy
	statuses = mgr.Status()
	for _, s := range statuses {
		assert.False(t, s.Healthy, "%s should be stopped", s.Name)
	}
}

func TestIntegration_ManagerUpDownUpDown(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	cfg := integrationConfig(t)
	if cfg.NGIRCdBin == "" || cfg.LeafnodeBin == "" || cfg.DoltBin == "" {
		t.Skip("one or more substrate binaries not found — skipping")
	}
	mgr := NewManager(cfg)
	ctx := context.Background()

	// First cycle
	require.NoError(t, mgr.Up(ctx))
	for _, s := range mgr.Status() {
		require.True(t, s.Healthy, "cycle 1: %s should be healthy: %s", s.Name, s.Error)
	}
	require.NoError(t, mgr.Down())

	// Second cycle — verifies leafnode stopOnce reset and port re-bind.
	require.NoError(t, mgr.Up(ctx))
	for _, s := range mgr.Status() {
		assert.True(t, s.Healthy, "cycle 2: %s should be healthy: %s", s.Name, s.Error)
	}
	require.NoError(t, mgr.Down())

	// Everything should be stopped.
	for _, s := range mgr.Status() {
		assert.False(t, s.Healthy, "%s should be stopped after cycle 2", s.Name)
	}
}
