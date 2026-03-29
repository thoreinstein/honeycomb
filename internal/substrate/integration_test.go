//go:build integration

package substrate

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/testutil"
)

func testConfig(t *testing.T) *config.Config {
	t.Helper()

	// Use isolated home/workdir/env so local developer config
	// doesn't affect test results.
	noEnv := func(string) string { return "" }
	cfg, err := config.Resolve(
		config.WithHomeDir(t.TempDir()),
		config.WithWorkDir(t.TempDir()),
		config.WithEnvFunc(noEnv),
	)
	require.NoError(t, err)

	cfg.DataDir = t.TempDir()
	cfg.IRCPort = 16667
	cfg.NNTPPort = 11119
	cfg.DoltPort = 13307

	return cfg
}

func TestIntegration_DoltServer_Lifecycle(t *testing.T) {
	cfg := testConfig(t)
	testutil.RequireDolt(t)
	require.NoError(t, cfg.EnsureDataDirs())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	d := &DoltServer{cfg: cfg}

	// Start
	require.NoError(t, d.Start(ctx))

	// Health check
	err := waitForHealthy(ctx, "dolt", d.HealthCheck, 10*time.Second)
	require.NoError(t, err)

	// Create database (exercises createDatabase path)
	dbCtx, dbCancel := context.WithTimeout(ctx, 10*time.Second)
	defer dbCancel()
	require.NoError(t, d.createDatabase(dbCtx))

	// Stop
	require.NoError(t, d.Stop())

	// After stop, health check should fail
	assert.Error(t, d.HealthCheck(ctx))
}

func TestIntegration_NGIRCd_Lifecycle(t *testing.T) {
	cfg := testConfig(t)
	testutil.RequireNGIRCd(t)
	require.NoError(t, cfg.EnsureDataDirs())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	n := &NGIRCd{cfg: cfg}

	require.NoError(t, n.Start(ctx))

	err := waitForHealthy(ctx, "ngircd", n.HealthCheck, 10*time.Second)
	require.NoError(t, err)

	require.NoError(t, n.Stop())

	// After stop, health check should fail
	assert.Error(t, n.HealthCheck(ctx))
}

func TestIntegration_Leafnode_Lifecycle(t *testing.T) {
	cfg := testConfig(t)
	testutil.RequireLeafnode(t)
	require.NoError(t, cfg.EnsureDataDirs())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	l := &Leafnode{cfg: cfg}

	require.NoError(t, l.Start(ctx))

	err := waitForHealthy(ctx, "leafnode", l.HealthCheck, 10*time.Second)
	require.NoError(t, err)

	require.NoError(t, l.Stop())

	// After stop, health check should fail
	assert.Error(t, l.HealthCheck(ctx))
}

func TestIntegration_Manager_UpDown(t *testing.T) {
	cfg := testConfig(t)
	testutil.RequireSubstrate(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	mgr := NewManager(cfg)

	// Up
	require.NoError(t, mgr.Up(ctx))

	// Status — all healthy
	statuses := mgr.Status()
	for _, s := range statuses {
		assert.True(t, s.Healthy, "%s should be healthy", s.Name)
	}

	// Down
	require.NoError(t, mgr.Down(ctx))

	// After down, services should be unhealthy
	statuses = mgr.Status()
	for _, s := range statuses {
		assert.False(t, s.Healthy, "%s should be unhealthy after Down", s.Name)
	}
}

func TestIntegration_Manager_Restart(t *testing.T) {
	cfg := testConfig(t)
	testutil.RequireSubstrate(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	mgr := NewManager(cfg)

	// First cycle
	require.NoError(t, mgr.Up(ctx))
	require.NoError(t, mgr.Down(ctx))

	// After down, services should be unhealthy
	statuses := mgr.Status()
	for _, s := range statuses {
		assert.False(t, s.Healthy, "%s should be unhealthy after first Down", s.Name)
	}

	// Second cycle — verifies idempotent restart
	require.NoError(t, mgr.Up(ctx))
	statuses = mgr.Status()
	for _, s := range statuses {
		assert.True(t, s.Healthy, "%s should be healthy after restart", s.Name)
	}
	require.NoError(t, mgr.Down(ctx))
}

func TestIntegration_Manager_ContextCancellation(t *testing.T) {
	cfg := testConfig(t)
	testutil.RequireSubstrate(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	mgr := NewManager(cfg)
	require.NoError(t, mgr.Up(ctx))

	// Cancel context — each service's goroutine calls its own Stop() via ctx.Done()
	cancel()

	// Wait for services to actually stop (health checks fail).
	// This verifies the ctx.Done() → Stop() wiring in each service,
	// not just that Manager.Down() works.
	checkCtx, checkCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer checkCancel()

	require.Eventually(t, func() bool {
		statuses := mgr.Status()
		for _, s := range statuses {
			if s.Healthy {
				return false
			}
		}
		return true
	}, 10*time.Second, 500*time.Millisecond, "services should become unhealthy after context cancellation")

	_ = checkCtx // used for timeout framing

	// Down should still be safe to call (idempotent cleanup)
	assert.NoError(t, mgr.Down(ctx))
}
