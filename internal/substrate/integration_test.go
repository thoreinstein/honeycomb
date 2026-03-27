//go:build integration

package substrate

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/testutil"
)

func testConfig(t *testing.T) Config {
	t.Helper()
	testutil.RequireSubstrate(t)

	cfg, err := DefaultConfig()
	require.NoError(t, err)

	// Use temp dir and unique ports to avoid collisions.
	cfg.DataDir = t.TempDir()
	cfg.IRCPort = 16667
	cfg.NNTPPort = 11119
	cfg.DoltPort = 13307

	return cfg
}

func TestIntegration_DoltServer_Lifecycle(t *testing.T) {
	cfg := testConfig(t)
	require.NoError(t, cfg.EnsureDataDirs())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	d := &DoltServer{cfg: cfg}

	// Start
	require.NoError(t, d.Start(ctx))

	// Health check
	err := waitForHealthy(ctx, "dolt", d.HealthCheck, 10*time.Second)
	require.NoError(t, err)

	// Stop
	require.NoError(t, d.Stop())
}

func TestIntegration_NGIRCd_Lifecycle(t *testing.T) {
	cfg := testConfig(t)
	require.NoError(t, cfg.EnsureDataDirs())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	n := &NGIRCd{cfg: cfg}

	require.NoError(t, n.Start(ctx))

	err := waitForHealthy(ctx, "ngircd", n.HealthCheck, 10*time.Second)
	require.NoError(t, err)

	require.NoError(t, n.Stop())
}

func TestIntegration_Leafnode_Lifecycle(t *testing.T) {
	cfg := testConfig(t)
	require.NoError(t, cfg.EnsureDataDirs())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	l := &Leafnode{cfg: cfg}

	require.NoError(t, l.Start(ctx))

	err := waitForHealthy(ctx, "leafnode", l.HealthCheck, 10*time.Second)
	require.NoError(t, err)

	require.NoError(t, l.Stop())
}

func TestIntegration_Manager_UpDown(t *testing.T) {
	cfg := testConfig(t)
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
	require.NoError(t, mgr.Down())
}

func TestIntegration_Manager_Restart(t *testing.T) {
	cfg := testConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	mgr := NewManager(cfg)

	// First cycle
	require.NoError(t, mgr.Up(ctx))
	require.NoError(t, mgr.Down())

	// Second cycle — verifies idempotent restart
	require.NoError(t, mgr.Up(ctx))
	statuses := mgr.Status()
	for _, s := range statuses {
		assert.True(t, s.Healthy, "%s should be healthy after restart", s.Name)
	}
	require.NoError(t, mgr.Down())
}

func TestIntegration_Manager_ContextCancellation(t *testing.T) {
	cfg := testConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	mgr := NewManager(cfg)
	require.NoError(t, mgr.Up(ctx))

	// Cancel context — should trigger graceful shutdown
	cancel()

	// Give services time to shut down
	time.Sleep(2 * time.Second)

	// Manager should report not running (Down is safe to call again)
	assert.NoError(t, mgr.Down())
}
