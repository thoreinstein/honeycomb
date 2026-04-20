package substrate

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/theappiary/honeycomb/internal/config"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/nntp/server"
)

// Manager orchestrates the lifecycle of all substrate services.
// Up starts services in order (Dolt → nntp).
// Down stops them in reverse order.
type Manager struct {
	cfg  *config.Config
	nntp *server.Server
	dolt *DoltServer

	mu      sync.RWMutex
	running bool
}

// nntpSpoolDir returns the on-disk spool root. We keep the "leafnode"
// path for backwards compatibility with existing data directories;
// the embedded server walks that layout on startup.
func nntpSpoolDir(cfg *config.Config) string {
	return filepath.Join(cfg.DataDir, "leafnode", "spool")
}

// NewManager creates a Manager with all service structs initialized
// but not started.
func NewManager(cfg *config.Config) *Manager {
	addr := fmt.Sprintf("127.0.0.1:%d", cfg.NNTPPort)
	return &Manager{
		cfg: cfg,
		nntp: server.New(server.Options{
			Addr:      addr,
			SpoolRoot: nntpSpoolDir(cfg),
		}),
		dolt: &DoltServer{cfg: cfg},
	}
}

// WithLogOutput is retained for API compatibility with the previous
// Leafnode implementation. The embedded NNTP server logs through slog,
// so this option is now a no-op; it panics if called after Up so
// callers still see a loud failure during the transition.
func (m *Manager) WithLogOutput(_ *os.File) *Manager {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.running {
		panic("substrate: WithLogOutput must be called before Up")
	}
	return m
}

// Up starts all substrate services in order: Dolt → nntp.
// Each service is health-checked after starting. If any service fails,
// already-started services are rolled back (stopped in reverse order).
func (m *Manager) Up(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.running {
		return fmt.Errorf("substrate already running")
	}

	if err := m.cfg.EnsureDataDirs(); err != nil {
		return fmt.Errorf("substrate up: %w", err)
	}

	type service struct {
		name  string
		start func(context.Context) error
		stop  func() error
		check func(context.Context) error
	}

	services := []service{
		{"dolt", m.dolt.Start, m.dolt.Stop, m.dolt.HealthCheck},
		{"nntp", m.nntp.Start, m.nntp.Stop, m.nntp.HealthCheck},
	}

	logger := hclog.FromContext(ctx)

	var started []service
	for _, svc := range services {
		logger.InfoContext(ctx, "starting service", hclog.KeyService, svc.name)
		if err := svc.start(ctx); err != nil {
			logger.ErrorContext(ctx, "service failed to start",
				hclog.KeyService, svc.name,
				hclog.KeyError, err,
			)
			for i := len(started) - 1; i >= 0; i-- {
				started[i].stop() //nolint:errcheck
			}
			return fmt.Errorf("substrate up: %w", err)
		}
		started = append(started, svc)

		if err := waitForHealthy(ctx, svc.name, svc.check, 10*time.Second); err != nil {
			logger.ErrorContext(ctx, "service health check failed",
				hclog.KeyService, svc.name,
				hclog.KeyError, err,
			)
			for i := len(started) - 1; i >= 0; i-- {
				started[i].stop() //nolint:errcheck
			}
			return fmt.Errorf("substrate up: %w", err)
		}
		logger.InfoContext(ctx, "service healthy", hclog.KeyService, svc.name)
	}

	// Create the honeycomb database after Dolt is healthy.
	dbCtx, dbCancel := context.WithTimeout(ctx, 10*time.Second)
	defer dbCancel()
	if err := m.dolt.createDatabase(dbCtx); err != nil {
		for i := len(started) - 1; i >= 0; i-- {
			started[i].stop() //nolint:errcheck
		}
		return fmt.Errorf("substrate up: %w", err)
	}

	if err := m.dolt.Migrate(dbCtx); err != nil {
		for i := len(started) - 1; i >= 0; i-- {
			started[i].stop() //nolint:errcheck
		}
		return fmt.Errorf("substrate up: %w", err)
	}

	// Write PID file for honeycomb down. Failure is a startup error —
	// services must not run without external manageability.
	pidPath := filepath.Join(m.cfg.DataDir, "honeycomb.pid")
	pidContent := strconv.Itoa(os.Getpid())
	if err := os.WriteFile(pidPath, []byte(pidContent), 0600); err != nil {
		for i := len(started) - 1; i >= 0; i-- {
			started[i].stop() //nolint:errcheck
		}
		return fmt.Errorf("substrate up: write PID file: %w", err)
	}

	m.running = true
	return nil
}

// Down stops all substrate services in reverse order: nntp → Dolt.
// Safe to call multiple times.
func (m *Manager) Down(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.running {
		return nil
	}

	logger := hclog.FromContext(ctx)

	var firstErr error
	for _, svc := range []struct {
		name string
		stop func() error
	}{
		{"nntp", m.nntp.Stop},
		{"dolt", m.dolt.Stop},
	} {
		logger.InfoContext(ctx, "stopping service", hclog.KeyService, svc.name)
		if err := svc.stop(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("%s stop: %w", svc.name, err)
			logger.ErrorContext(ctx, "service stop failed",
				hclog.KeyService, svc.name,
				hclog.KeyError, err,
			)
		}
	}

	pidPath := filepath.Join(m.cfg.DataDir, "honeycomb.pid")
	os.Remove(pidPath) //nolint:errcheck

	m.running = false
	return firstErr
}

// ServiceStatus represents the health state of a single service.
type ServiceStatus struct {
	Name    string
	Healthy bool
	Error   string
}

// Status checks the health of all substrate services in parallel.
func (m *Manager) Status() []ServiceStatus {
	m.mu.RLock()
	defer m.mu.RUnlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	services := []struct {
		name  string
		check func(context.Context) error
	}{
		{"dolt", m.dolt.HealthCheck},
		{"nntp", m.nntp.HealthCheck},
	}

	statuses := make([]ServiceStatus, len(services))
	var wg sync.WaitGroup
	for i, svc := range services {
		wg.Add(1)
		go func(i int, name string, check func(context.Context) error) {
			defer wg.Done()
			s := ServiceStatus{Name: name, Healthy: true}
			if err := check(ctx); err != nil {
				s.Healthy = false
				s.Error = err.Error()
			}
			statuses[i] = s
		}(i, svc.name, svc.check)
	}
	wg.Wait()

	return statuses
}

// EnsureNewsgroups registers newsgroups with the embedded NNTP server
// so POSTs to them are accepted. Safe to call multiple times.
func (m *Manager) EnsureNewsgroups(groups []string) error {
	return m.nntp.EnsureNewsgroups(groups)
}

// DoltDSN returns the DSN for connecting to the honeycomb database on the
// local Dolt SQL server. Suitable for sql.Open("mysql", ...).
func (m *Manager) DoltDSN() string {
	return fmt.Sprintf("root@tcp(127.0.0.1:%d)/honeycomb?timeout=5s&readTimeout=5s&writeTimeout=5s&parseTime=true", m.cfg.DoltPort)
}
