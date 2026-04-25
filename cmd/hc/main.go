package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/config"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/ticket/github"
)

func main() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(1)
	}
}

// lockPath returns the path to the flock file used to prove PID ownership.
func lockPath(cfg *config.Config) string {
	return filepath.Join(cfg.DataDir, "honeycomb.lock")
}

// readyPath returns the path to the daemon-ready indicator file. The
// daemon writes this AFTER the control poller has seeded its
// high-water mark — by that point a client posting a RUN_REQUEST is
// guaranteed to land at a higher article number than the seed and
// will be picked up by the next tick. Existence of the file plus a
// held lock is the contract clients use to decide whether to post.
//
// The lock alone is insufficient: cmdUp acquires it before the
// substrate is even up, so a client that races on the lock during
// boot would see "daemon is running" and post into a control group
// the poller is about to seed past, silently losing the request.
func readyPath(cfg *config.Config) string {
	return filepath.Join(cfg.DataDir, "honeycomb.ready")
}

// markDaemonReady writes the ready indicator. Called from cmdUp after
// SeedHighWater succeeds so a client checking isDaemonReady gets a
// truthful answer — the daemon will see anything posted after this
// returns. The file is created empty; presence is the signal.
//
// A pre-existing file from a prior crashed daemon is overwritten
// (O_TRUNC) rather than left in place — when the daemon process
// crashed, isDaemonReady would have been wrong because the lock
// would have released. The defensive overwrite is mostly belt-and-
// braces; the lock check is what gates the answer.
func markDaemonReady(cfg *config.Config) error {
	path := readyPath(cfg)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return fmt.Errorf("open ready file %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close ready file %s: %w", path, err)
	}
	return nil
}

// clearDaemonReady removes the ready indicator. Called from cmdUp's
// shutdown sequence so a subsequent isDaemonReady call (e.g. an `hc
// run` invocation moments after `hc down`) reports the daemon as not
// ready even before the lock release propagates. Best-effort: a
// missing file is fine, any other error is logged but not fatal.
func clearDaemonReady(cfg *config.Config) {
	path := readyPath(cfg)
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		fmt.Fprintf(os.Stderr, "warning: failed to remove %s: %v\n", path, err)
	}
}

// controlPollerSeeder is the slice of ControlPoller the boot path
// uses to establish the high-water baseline. Defined consumer-side so
// the seed-then-mark-ready sequence is unit-testable with a fake.
type controlPollerSeeder interface {
	SeedHighWater(ctx context.Context) error
}

// bootControlPoller seeds the poller, adopts in-flight runs from the
// persistent store, then marks the daemon ready, in that order,
// atomically with respect to the lock-and-ready contract: any failure
// in the seed or adoption phase is FATAL and refuses readiness, so a
// client cannot post into a control group whose poller has no baseline
// — or against a daemon whose in-memory cohort is missing the runs the
// previous daemon (or a foreground invocation) left behind.
//
// adopt is the callback that walks the persisted RunStore and rebuilds
// the broker's in-memory task map for runs whose PR is still active
// (see adoptActiveRuns). It runs AFTER the seed (so adoption failures
// don't cause stale-article replay through a half-seeded poller) but
// BEFORE markDaemonReady (so a client racing on isDaemonReady cannot
// observe ready=true while the cohort is still being rebuilt). adopt
// may be nil — useful for tests that exercise only the seed-and-ready
// contract — and a nil callback is treated as a successful no-op.
//
// phaseTimeout bounds EACH boot phase independently — seed and adopt
// each get their own derived context with this budget. A wedged Dolt
// query in RunsWithOpenPR or a stuck ticket re-fetch in AdoptRun must
// not be allowed to hang `hc up` past the documented boot budget; the
// previous shape (parent ctx for adopt) silently negated the timeout
// the caller supplied. Contexts are derived from ctx so an outer
// cancellation (SIGINT during boot) still preempts both phases.
//
// A failed seed or adoption is FATAL — see the documentation in cmdUp
// for why "mark ready then recover" is unsafe (the boot-window race
// causes silent article loss; an unsynchronised cohort drops PR
// signals for runs the persistent store still considers active).
//
// Extracted for testability. The caller (cmdUp) is responsible for
// substrate teardown when this returns an error; this helper does not
// touch the substrate.
func bootControlPoller(ctx context.Context, cfg *config.Config, seeder controlPollerSeeder, adopt func(context.Context) error, phaseTimeout time.Duration) error {
	seedCtx, cancelSeed := context.WithTimeout(ctx, phaseTimeout)
	defer cancelSeed()
	if err := seeder.SeedHighWater(seedCtx); err != nil {
		return fmt.Errorf("control poller seed: %w", err)
	}
	if adopt != nil {
		// Bound adopt with its own derived context so a wedged Dolt
		// query (RunsWithOpenPR) or stuck ticket re-fetch (AdoptRun's
		// optional ticket fetcher) cannot hang boot beyond phaseTimeout.
		// The seed timeout already fired and was cleaned up above; this
		// context is freshly derived from ctx so the operator's SIGINT
		// (which cancels ctx) still preempts adopt promptly.
		adoptCtx, cancelAdopt := context.WithTimeout(ctx, phaseTimeout)
		defer cancelAdopt()
		if err := adopt(adoptCtx); err != nil {
			return fmt.Errorf("adopt active runs: %w", err)
		}
	}
	if err := markDaemonReady(cfg); err != nil {
		return fmt.Errorf("mark ready: %w", err)
	}
	return nil
}

// isDaemonReady reports whether the daemon is fully booted and
// accepting RUN_REQUESTs. Both halves matter:
//   - lock held: a daemon process exists at all (vs. crashed).
//   - ready file present: the daemon has finished its boot sequence,
//     including SeedHighWater. Without this gate, a client racing
//     against `hc up` could post a RUN_REQUEST into the control group
//     BEFORE the poller seeded, and the seed would advance past it.
//
// cmdDown intentionally does NOT use this — it wants to know whether
// any process holds the lock so it can signal SIGTERM, even when the
// daemon is mid-boot.
func isDaemonReady(cfg *config.Config) bool {
	if !isSubstrateRunning(cfg) {
		return false
	}
	_, err := os.Stat(readyPath(cfg))
	return err == nil
}

// acquireLock takes an exclusive flock on honeycomb.lock and returns the
// open file. The lock is held for the lifetime of the file descriptor —
// closing it (or process exit) releases it automatically.
func acquireLock(cfg *config.Config) (*os.File, error) {
	path := lockPath(cfg)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open lock file: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close() //nolint:errcheck
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("substrate is already running (lock held)")
		}
		return nil, fmt.Errorf("flock lock file: %w", err)
	}
	return f, nil
}

// isSubstrateRunning tries a non-blocking flock. If it succeeds, nothing
// holds the lock (substrate is not running). If it fails with EWOULDBLOCK,
// the substrate process is alive and holds the lock.
func isSubstrateRunning(cfg *config.Config) bool {
	f, err := os.OpenFile(lockPath(cfg), os.O_RDWR, 0600)
	if err != nil {
		return false
	}
	defer f.Close() //nolint:errcheck
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
		return true // lock is held — substrate is running
	}
	if err != nil {
		// Unexpected flock error — treat as not running to be safe.
		fmt.Fprintf(os.Stderr, "warning: flock check failed: %v\n", err)
		return false
	}
	// We got the lock, so nobody held it. Release immediately.
	syscall.Flock(int(f.Fd()), syscall.LOCK_UN) //nolint:errcheck
	return false
}

func cmdUp(ctx context.Context) error {
	cfg, err := config.Resolve()
	if err != nil {
		return err
	}

	if err := cfg.EnsureDataDirs(); err != nil {
		return err
	}

	// Acquire the lock before starting services. This proves ownership
	// of the PID file to hc down. The lock is released when this process
	// exits (including crashes and kill -9).
	lockFile, err := acquireLock(cfg)
	if err != nil {
		return err
	}
	defer lockFile.Close() //nolint:errcheck

	// Clear any stale ready marker BEFORE we proceed any further. A
	// previous daemon that crashed without running its defer chain
	// could have left honeycomb.ready behind; if it did, isDaemonReady
	// would observe (lock held by us + ready file from prior daemon) =
	// "ready" during the startup window between here and SeedHighWater,
	// re-opening the boot-window race a client could exploit to post a
	// RUN_REQUEST that gets walked past by the seed. The lock we just
	// acquired is exclusive, so any ready file we see now is provably
	// stale — the prior holder is gone — and clearing it is safe.
	clearDaemonReady(cfg)

	// Wire signal handling before starting services so Ctrl-C during
	// startup cancels cleanly instead of being ignored.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	go func() {
		select {
		case sig := <-sigCh:
			fmt.Fprintf(os.Stderr, "\nreceived %s, shutting down...\n", sig)
			cancel()
		case <-ctx.Done():
		}
	}()

	mgr := substrate.NewManager(cfg)
	if err := mgr.Up(ctx); err != nil {
		return err
	}

	// Set up the full pipeline wiring inside the daemon: Dolt store,
	// NNTP poster/fetcher, Broker with all background agents. The
	// broker is flipped into daemon mode so Run() does not exit when
	// the task map empties — the ControlPoller feeds it fresh RUN_REQUEST
	// articles over time. If any of this wiring fails, tear the
	// substrate back down before returning so the operator isn't left
	// with a half-up state.
	setup, err := SetupPipeline(ctx, cfg, mgr, nil)
	if err != nil {
		downErr := mgr.Down(ctx)
		if downErr != nil {
			return fmt.Errorf("pipeline setup: %w (substrate shutdown also failed: %v)", err, downErr)
		}
		return fmt.Errorf("pipeline setup: %w", err)
	}
	setup.Broker = setup.Broker.WithDaemonMode()

	// Build the control poller. It watches honeycomb.<repo>.control
	// and forwards every RUN_REQUEST to Broker.Submit. The poller is
	// constructed and *seeded* before we mark the daemon ready so a
	// client cannot post into the control group during the boot
	// window between lock acquisition and seed completion.
	//
	// MUST use setup.Repo so the slug matches the one SetupPipeline
	// passed to EnsureNewsgroups when provisioning. Re-deriving from
	// cfg.RepoRoot or os.Getwd() here can disagree with that slug
	// when `hc up` is invoked from a subdirectory of the repo, leaving
	// the poller pointing at a control group that was never provisioned
	// (411 GROUP failures on the first tick) and bypassing the
	// validateRepoName gate SetupPipeline already ran.
	repoName := setup.Repo

	nntpAddr := fmt.Sprintf("localhost:%d", cfg.NNTPPort)
	controlDialer := broker.NewNNTPControlDialer(nntpAddr)
	ctrlPoller, err := broker.NewControlPoller(setup.Broker, controlDialer, repoName)
	if err != nil {
		setup.Cleanup()
		downErr := mgr.Down(ctx)
		if downErr != nil {
			return fmt.Errorf("control poller setup: %w (substrate shutdown also failed: %v)", err, downErr)
		}
		return fmt.Errorf("control poller setup: %w", err)
	}

	// Seed the control poller's high-water mark, adopt in-flight runs
	// from the persistent store, then mark the daemon ready — in that
	// order — atomic with respect to the lock-and-ready contract clients
	// rely on.
	//
	// A failed seed is FATAL: without a known baseline the poller's
	// first tick would clamp to first-1 and replay every pre-existing
	// article in the control group, resurrecting stale RUN_REQUESTs
	// from prior daemon lifetimes. The boot-window race also makes
	// "mark ready then recover via tick" unsafe because a client
	// posting in the gap would have its article silently skipped.
	// Tearing the substrate down here forces the operator to see the
	// failure rather than producing a daemon that quietly mis-processes
	// work.
	//
	// Adoption failures are FATAL for the same systemic-integrity
	// reason: a daemon that boots without rebuilding its in-memory task
	// cohort will silently drop PR comments / gate verdicts / cleanup
	// signals for runs the persistent store still considers active.
	// The adoption pass runs strictly between seed and ready so a client
	// cannot post a fresh RUN_REQUEST against a daemon whose cohort is
	// still mid-rebuild.
	adopt := func(adoptCtx context.Context) error {
		return adoptActiveRuns(adoptCtx, setup)
	}
	if err := bootControlPoller(ctx, cfg, ctrlPoller, adopt, 30*time.Second); err != nil {
		setup.Cleanup()
		downErr := mgr.Down(ctx)
		if downErr != nil {
			return fmt.Errorf("%w (substrate shutdown also failed: %v)", err, downErr)
		}
		return err
	}
	defer clearDaemonReady(cfg)

	pollerCtx, cancelPoller := context.WithCancel(context.WithoutCancel(ctx))
	pollerDone := make(chan struct{})
	go func() {
		defer close(pollerDone)
		_ = ctrlPoller.Run(pollerCtx)
	}()

	// Boot-time PR-state rehydration: catch PRs that merged while the
	// daemon was offline so the MergeCleanupAgent's retry loop can
	// advance them. This is advisory — the cleanup agent's own ticker
	// will eventually catch the same merges if rehydration is skipped or
	// fails. We deliberately do NOT block daemon readiness on this:
	// `gh` and the GitHub API can be slow or flaky, and the bounded
	// 2-minute timeout in rehydrateDaemon would otherwise stall every
	// `hc run` waiting for `isDaemonReady` to flip true. Run it as a
	// background goroutine alongside the broker; the shutdown sequence
	// waits for it to drain so we don't leak `gh` subprocesses.
	rehydrateCtx, cancelRehydrate := context.WithCancel(context.WithoutCancel(ctx))
	rehydrateDone := make(chan struct{})
	go func() {
		defer close(rehydrateDone)
		rehydrateDaemon(rehydrateCtx, cfg, setup)
	}()

	// Drive the broker's event loop in a goroutine so the main
	// goroutine can pivot to lifecycle management (signal, shutdown).
	// The broker is in daemon mode — Run blocks until ctx cancels.
	runDone := make(chan error, 1)
	go func() {
		runDone <- setup.Broker.Run(ctx)
	}()

	fmt.Println("substrate up — Ctrl-C to stop")
	fmt.Printf("daemon listening on control group %s\n", protocol.ControlNewsgroup(repoName))

	// Block until context is canceled (via signal).
	<-ctx.Done()

	// Graceful shutdown sequence:
	//   1. Clear the ready marker so any client checking isDaemonReady
	//      backs off promptly — even before the lock releases.
	//   2. Stop the control poller so no new RUN_REQUESTs land.
	//   3. Cancel and drain the rehydration goroutine so an in-flight
	//      `gh` invocation gets its context cancelled and we don't leak
	//      the subprocess past daemon exit.
	//   4. Wait for the broker's Run goroutine to return (its own
	//      ctx.Done handler drains stage processes and cancelled
	//      tasks).
	//   5. Call setup.Cleanup to stop the background agents.
	//   6. Tear down the substrate.
	clearDaemonReady(cfg)
	cancelPoller()
	<-pollerDone
	cancelRehydrate()
	<-rehydrateDone
	runErr := <-runDone
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		fmt.Fprintf(os.Stderr, "broker run error: %v\n", runErr)
	}
	setup.Cleanup()

	// Substrate shutdown runs on a fresh context so a cancelled parent
	// context doesn't force an immediate SIGKILL — the shutdown is
	// allowed to take its normal drain time.
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelShutdown()
	if err := mgr.Down(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}

	fmt.Println("substrate down")
	return nil
}

// adoptActiveRuns rebuilds the broker's in-memory task cohort from
// the persistent store at daemon startup. Walks every RunRecord whose
// PR is still active (non-zero PRNumber, LastState in {open, closed})
// and calls Broker.AdoptRun for each — restoring the task state
// machine, stage/gate result-message slot ids, worktree association,
// and (when wired) the ticket body.
//
// Returns nil immediately when no real RunStore is configured: a
// NoopRunStore deployment has nothing persisted to adopt, and a nil
// store is the cold-start shape SetupPipeline produces when Dolt is
// unreachable. Failure modes — RunStore read errors, AdoptRun
// rejections from a stage that no longer exists in the pipeline —
// are returned to the caller; bootControlPoller treats that as fatal
// because a daemon running with a partial cohort silently drops PR
// signals for the runs it didn't manage to adopt.
//
// The adoption pass is bounded by the caller: bootControlPoller
// derives a phase-timeout context (currently the same budget as the
// seed phase) before invoking this function, so a wedged
// RunsWithOpenPR query or a stuck ticket re-fetch inside AdoptRun
// cannot hang boot past the documented budget. AdoptRun itself is
// in-memory only (no network, no subprocess) so the pass completes in
// a single SQL round trip plus a per-run map insert; the timeout is a
// systemic guard, not the expected runtime.
func adoptActiveRuns(ctx context.Context, setup *PipelineSetup) error {
	logger := hclog.FromContext(ctx)
	if setup == nil {
		// Defensive — cmdUp always passes a non-nil setup, but an
		// untyped nil here would NPE on the field reads below.
		return nil
	}
	store := setup.Store
	if store == nil {
		logger.InfoContext(ctx, "daemon adoption skipped: no run store")
		return nil
	}
	if _, noop := store.(*broker.NoopRunStore); noop {
		logger.InfoContext(ctx, "daemon adoption skipped: noop run store")
		return nil
	}

	records, err := store.RunsWithOpenPR(ctx)
	if err != nil {
		return fmt.Errorf("query runs with open pr: %w", err)
	}
	if len(records) == 0 {
		logger.InfoContext(ctx, "daemon adoption: no active open-PR runs to adopt")
		return nil
	}

	for _, r := range records {
		if err := setup.Broker.AdoptRun(ctx, r); err != nil {
			// A failed adoption is fatal: most failure modes (stage
			// no longer in pipeline) signal a config drift the
			// operator must reconcile before the daemon can run
			// safely. Surface the run id so the cause is grep-able.
			return fmt.Errorf("adopt run %s: %w", r.RunID, err)
		}
	}
	logger.InfoContext(ctx, "daemon adoption complete",
		"adopted", len(records))
	return nil
}

// rehydrateDaemon runs a single-pass PR-state rehydration at daemon
// startup so runs whose PRs merged while the daemon was offline are
// discoverable by the MergeCleanupAgent's retry ticker. The viewer
// comes from `gh` when a GitHub repo is detectable; a non-GitHub
// deployment (or a repo without gh on PATH) silently skips. Errors
// from the rehydration itself are logged and swallowed — the daemon
// must boot either way.
func rehydrateDaemon(ctx context.Context, cfg *config.Config, setup *PipelineSetup) {
	logger := hclog.FromContext(ctx)

	store := setup.Store
	if store == nil {
		logger.InfoContext(ctx, "daemon rehydration skipped: no run store")
		return
	}
	if _, noop := store.(*broker.NoopRunStore); noop {
		logger.InfoContext(ctx, "daemon rehydration skipped: noop run store")
		return
	}

	detectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ghRepo, err := github.DetectRepo(detectCtx)
	if err != nil {
		logger.InfoContext(ctx, "daemon rehydration skipped: repo not detected",
			hclog.KeyError, err)
		return
	}

	client := github.NewClient(ghRepo)
	// Use setup.Repo for the same reason cmdUp does: SetupPipeline
	// provisions newsgroups under this exact slug, and any consumer
	// that needs to reach those groups must read it from PipelineSetup
	// rather than re-deriving from cfg.RepoRoot or os.Getwd().
	repoName := setup.Repo

	rehydrateCtx, rhCancel := context.WithTimeout(ctx, 2*time.Minute)
	defer rhCancel()
	res, err := broker.Rehydrate(rehydrateCtx, broker.RehydrateOptions{
		Repo:   repoName,
		Store:  store,
		Viewer: client,
	})
	if err != nil {
		logger.WarnContext(ctx, "daemon rehydration failed; continuing boot", hclog.KeyError, err)
		return
	}
	logger.InfoContext(ctx, "daemon rehydration complete",
		"inspected", res.Inspected,
		"promoted", res.Promoted,
		"errored", res.Errored)
}

// cmdDown doesn't need the context — SIGTERM delivery is synchronous —
// but the signature is fixed by the command dispatcher. Rename to `_` so
// `revive`'s unused-parameter check stays quiet.
func cmdDown(_ context.Context) error {
	cfg, err := config.Resolve()
	if err != nil {
		return err
	}

	pidPath := filepath.Join(cfg.DataDir, "honeycomb.pid")
	data, err := os.ReadFile(pidPath)
	if err != nil {
		if os.IsNotExist(err) {
			fmt.Println("substrate is not running")
			return nil
		}
		return fmt.Errorf("read PID file %s: %w", pidPath, err)
	}

	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		return fmt.Errorf("invalid PID in %s: %w", pidPath, err)
	}
	if pid <= 0 {
		return fmt.Errorf("invalid PID %d in %s: must be positive", pid, pidPath)
	}

	// The lock file proves the PID file owner is still alive. If we can
	// acquire the lock, the substrate process has exited and the PID file
	// is stale — clean it up instead of signaling a random process.
	//
	// Known limitation: there is a narrow TOCTOU race between the lock
	// check and the signal. If the substrate exits and the PID is recycled
	// in that microsecond window, we could signal the wrong process. The
	// only way to fully close this is pidfd_send_signal (Linux 5.1+),
	// which isn't portable. The flock narrows the window enough for
	// practical safety.
	if !isSubstrateRunning(cfg) {
		os.Remove(pidPath) //nolint:errcheck
		fmt.Println("substrate is not running (cleaned stale PID file)")
		return nil
	}

	proc, _ := os.FindProcess(pid)
	if err := proc.Signal(syscall.SIGTERM); err != nil {
		return fmt.Errorf("send SIGTERM to %d: %w", pid, err)
	}
	fmt.Printf("sent SIGTERM to hc (PID %d)\n", pid)

	// Wait for the daemon to actually exit so operators get a
	// deterministic prompt return rather than a "sent SIGTERM" that
	// leaves them guessing whether the next `hc up` will trip the
	// lock. The daemon's orderly shutdown now includes draining the
	// broker (all stages, gates, observers) and the background
	// agents before releasing the flock — waiting for the lock to
	// clear is the least-intrusive completion signal and works for
	// any daemon revision.
	//
	// The ceiling matches the substrate shutdown budget in cmdUp
	// (30s). If the lock is still held after that, surface a warning
	// so the operator knows the daemon hasn't finished its drain —
	// possible causes include a long-running stage subprocess or a
	// wedged Dolt write.
	const daemonShutdownWaitCap = 30 * time.Second
	if !waitForSubstrateExit(cfg, daemonShutdownWaitCap) {
		fmt.Fprintf(os.Stderr,
			"warning: daemon still running after %s; it may be mid-shutdown (check logs at %s/tui.log)\n",
			daemonShutdownWaitCap, cfg.DataDir)
		return nil
	}
	fmt.Println("hc daemon stopped")
	return nil
}

// waitForSubstrateExit polls isSubstrateRunning until the lock
// releases or the budget elapses. Returns true if the daemon exited
// cleanly within the budget. 100ms is a deliberate middle-ground
// cadence: fast enough that a 1-second drain feels instant, slow
// enough that a 30-second max doesn't hammer the filesystem.
func waitForSubstrateExit(cfg *config.Config, budget time.Duration) bool {
	deadline := time.Now().Add(budget)
	const pollInterval = 100 * time.Millisecond
	for {
		if !isSubstrateRunning(cfg) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(pollInterval)
	}
}

type brokerPoster struct {
	addr string
	// dialKnowledge is an optional test hook used by FetchRecentKnowledge.
	// When non-nil, it replaces the default nntp.DialContext so tests can
	// back the client with net.Pipe rather than binding a real TCP socket
	// — the review runner's sandbox forbids localhost binds, so pure
	// unit tests must stay off the network entirely. Nil in production.
	dialKnowledge func(ctx context.Context, addr string) (*nntp.Client, error)
}

func (p *brokerPoster) Post(_ context.Context, article string) (string, error) {
	nc, err := nntp.Dial(p.addr)
	if err != nil {
		return "", err
	}
	defer nc.Close() //nolint:errcheck

	msgID := extractMessageID(article)
	if msgID == "" {
		return "", fmt.Errorf("article missing Message-ID header")
	}
	if err := nc.Post(article); err != nil {
		return "", err
	}
	return msgID, nil
}

// knowledgeScanWindow caps the XHDR sweep so we don't rescan an entire
// knowledge group on every fetch. 200 articles is generous for the
// compound stage's current volume (a handful of articles per run) while
// keeping the XHDR round trip bounded. If/when the knowledge base grows
// past this, callers that want older articles can page with a larger
// limit — FetchRecentKnowledge already walks up to `limit` matches and
// XHDR is paged on the server side.
const knowledgeScanWindow = 200

// FetchRecentKnowledge reads up to `limit` recent articles from the
// repo's compound-knowledge newsgroup in reverse-chronological order,
// optionally filtered to a union of knowledge types.
//
// Wire flow:
//  1. GROUP honeycomb.<repo>.knowledge → high-water mark `last`.
//  2. XHDR X-Honeycomb-Knowledge-Type <lo>-<last> → recent type tags.
//  3. If typeFilters is non-empty, also XHDR Subject <lo>-<last> to
//     cover legacy articles that pre-date the type header and classify
//     by Subject prefix ("Pattern: …", "Trap: …", "ArchitecturalTruth: …").
//  4. Walk the merged result newest→oldest, fetching full bodies with
//     ArticleByNumber until we accumulate `limit` matches or exhaust
//     the scan window. An article matches when its classification
//     equals ANY entry in typeFilters (empty typeFilters matches every
//     article).
//
// A 411 from GROUP (group absent) or an empty group returns (nil, nil)
// rather than an error — the fetcher is advisory. Parse failures on
// individual articles are skipped, and we return whatever parsed
// successfully so a single malformed article can't blind the whole
// fetch. If every candidate is malformed, this returns (nil, nil) —
// callers should treat an empty result as "no usable prior art"
// regardless of whether the cause was an empty group or unparseable
// bodies.
//
// The limit is applied across all requested types rather than per-type:
// if the caller asks for the 5 most recent articles across Pattern and
// Trap, they get 5 articles, not 5 of each. This matches how callers
// use the prior-art block in practice (bounded context, one union
// slice) and avoids an unbounded fan-out when many types are requested.
func (p *brokerPoster) FetchRecentKnowledge(ctx context.Context, repo string, limit int, typeFilters []string) ([]protocol.Article, error) {
	if limit <= 0 {
		return nil, nil
	}

	// Normalise inputs. repo goes on the wire via the GROUP command, so
	// validateRepoName rejects any name whose bytes could smuggle a
	// second NNTP command onto the connection (CRLF, control chars,
	// non-group-name bytes). typeFilters stay off the wire — they're
	// only used for local classification — but a CRLF-bearing filter
	// is almost certainly a bug on the caller's side, and rejecting it
	// here beats propagating a malformed value through classification.
	// Each filter is additionally constrained to the canonical
	// KnowledgeType* values so a typo like "Patern" surfaces as an
	// explicit error rather than silently matching nothing.
	repo = strings.TrimSpace(repo)
	if repo == "" {
		return nil, fmt.Errorf("fetch knowledge: empty repo")
	}
	if err := validateRepoName(repo); err != nil {
		return nil, fmt.Errorf("fetch knowledge: %w", err)
	}
	canonicalFilters, err := canonicaliseTypeFilters(typeFilters)
	if err != nil {
		return nil, fmt.Errorf("fetch knowledge: %w", err)
	}

	// Honour ctx deadline if present; otherwise cap at 30s so a wedged
	// substrate can't hang the caller indefinitely. The derived dialCtx
	// is scoped to this call so we don't poison the caller's context.
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(30 * time.Second)
	}
	if time.Until(deadline) <= 0 {
		return nil, fmt.Errorf("fetch knowledge: context deadline already elapsed: %w", ctx.Err())
	}
	dialCtx, cancelDial := context.WithDeadline(ctx, deadline)
	defer cancelDial()

	// Dial. Test hook wins if installed (tests use a net.Pipe-backed fake
	// to stay hermetic); production uses nntp.DialContext so the derived
	// context governs TCP setup as well as subsequent requests.
	dial := p.dialKnowledge
	if dial == nil {
		dial = nntp.DialContext
	}
	nc, err := dial(dialCtx, p.addr)
	if err != nil {
		return nil, fmt.Errorf("fetch knowledge: nntp dial: %w", err)
	}
	defer nc.Close() //nolint:errcheck

	// Bind subsequent reads (GROUP, XHDR, ARTICLE) to the same deadline
	// used for dial. Without this, a server that accepts the TCP
	// handshake but then stalls on the first command would leave the
	// caller waiting indefinitely — dialCtx only governs the dial
	// itself, not the reads that follow. SetDeadline is best-effort on
	// the net.Pipe-backed connections the tests use (pipes honour
	// deadlines since Go 1.10) and on real TCP it maps to SO_*_TIMEO.
	if err := nc.SetDeadline(deadline); err != nil {
		return nil, fmt.Errorf("fetch knowledge: set deadline: %w", err)
	}

	group := protocol.KnowledgeNewsgroup(repo)
	count, first, last, err := nc.Group(group)
	if err != nil {
		// Protocol-level errors (411 no such group, etc.) are
		// advisory — the caller just sees "no prior knowledge". But
		// a read deadline firing or context cancellation means the
		// substrate is wedged, and silently returning "no articles"
		// would hide that from the caller. Propagate whenever we
		// can't trust that the group is genuinely empty.
		if ctx.Err() != nil || time.Now().After(deadline) || isTimeout(err) {
			return nil, fmt.Errorf("fetch knowledge: GROUP %s: %w", group, err)
		}
		return nil, nil
	}
	if count == 0 || last < first {
		return nil, nil
	}

	lo := max(last-knowledgeScanWindow+1, first)
	rangeSpec := fmt.Sprintf("%d-%d", lo, last)

	typeEntries, err := nc.XHDR(protocol.HeaderKnowledgeType, rangeSpec)
	if err != nil {
		// Two very different kinds of failure hide behind this err:
		//   (a) the server doesn't know the header — XHDR succeeds but
		//       returns nothing, or the server rejects the header. The
		//       fetcher must degrade gracefully (fall through to
		//       Subject-only classification) so a legacy substrate
		//       still returns usable prior art.
		//   (b) the server is wedged — it responded to GROUP and then
		//       stalled. Here SetDeadline fires and XHDR returns an
		//       i/o timeout / context error. Silently degrading would
		//       make a hung substrate indistinguishable from (a) and
		//       quietly return "no knowledge" to the caller.
		// Split on isTimeout so (b) surfaces and (a) degrades.
		if ctx.Err() != nil || time.Now().After(deadline) || isTimeout(err) {
			return nil, fmt.Errorf("fetch knowledge: XHDR %s: %w", protocol.HeaderKnowledgeType, err)
		}
		typeEntries = nil
	}
	typeByNum := make(map[int]string, len(typeEntries))
	for _, e := range typeEntries {
		if v := strings.TrimSpace(e.Value); v != "" {
			typeByNum[e.ArticleNum] = v
		}
	}

	// Subject sweep covers legacy articles (no type header) and also
	// serves as a sanity cross-check. Only fetched when we'll actually
	// need it — a filter-free fetch just wants the newest N bodies and
	// doesn't care about classification.
	var subjectByNum map[int]string
	if len(canonicalFilters) > 0 {
		subjectEntries, err := nc.XHDR("Subject", rangeSpec)
		if err != nil {
			// Same contract as the type XHDR above: a timeout means
			// the substrate is wedged and must be surfaced. Other
			// errors degrade to header-only classification, which is
			// still useful because modern articles self-classify.
			if ctx.Err() != nil || time.Now().After(deadline) || isTimeout(err) {
				return nil, fmt.Errorf("fetch knowledge: XHDR Subject: %w", err)
			}
		} else {
			subjectByNum = make(map[int]string, len(subjectEntries))
			for _, e := range subjectEntries {
				subjectByNum[e.ArticleNum] = strings.TrimSpace(e.Value)
			}
		}
	}

	// Walk newest→oldest. Skip articles whose classification doesn't
	// match any filter; fetch bodies for ones that do until we have
	// `limit` matches.
	out := make([]protocol.Article, 0, limit)
	for num := last; num >= lo && len(out) < limit; num-- {
		if err := ctx.Err(); err != nil {
			// Return whatever we've already accumulated. A partial
			// result beats forcing the caller to retry from scratch
			// when their context is already on the way out.
			if len(out) == 0 {
				return nil, fmt.Errorf("fetch knowledge: context cancelled during walk: %w", err)
			}
			return out, nil
		}
		if !knowledgeTypeMatchesAny(typeByNum[num], subjectByNum[num], canonicalFilters) {
			continue
		}
		raw, err := nc.ArticleByNumber(num)
		if err != nil {
			// Three possibilities collapse into one err here:
			//   (a) the article is gone (expiry, compaction): fine,
			//       keep scanning — this is the normal case in a
			//       long-lived group with retention pruning.
			//   (b) the request itself hit the deadline or context
			//       was cancelled mid-flight: the substrate is
			//       wedged. Surface it. Returning nil would make a
			//       stalled ARTICLE read indistinguishable from a
			//       missing article, and an empty result would look
			//       exactly like a healthy empty group.
			//   (c) transient non-timeout error: treat as (a) so a
			//       single flaky article can't blind the whole scan.
			// We don't keep issuing ArticleByNumber after a timeout:
			// the conn deadline has fired, every subsequent read
			// would immediately return the same error. Mirror the
			// partial-result contract of the ctx.Err() check above —
			// callers that got some results can use them; empty
			// partial becomes a real error so the caller doesn't
			// mistake a wedged substrate for a quiet one.
			if ctx.Err() != nil || time.Now().After(deadline) || isTimeout(err) {
				if len(out) == 0 {
					return nil, fmt.Errorf("fetch knowledge: ARTICLE %d: %w", num, err)
				}
				return out, nil
			}
			continue
		}
		art, err := protocol.ParseArticle(raw)
		if err != nil {
			continue
		}
		out = append(out, art)
	}
	return out, nil
}

// isTimeout reports whether err represents a deadline / cancellation
// / net-timeout failure — the kind we must propagate rather than treat
// as advisory "no articles". It matches:
//   - context.DeadlineExceeded / context.Canceled (caller-driven)
//   - os.ErrDeadlineExceeded (conn.SetDeadline fire, bubbled up by
//     net.Pipe and real TCP sockets alike)
//   - anything wrapping a net.Error whose Timeout() is true (real
//     TCP sockets report timeouts through this interface; the
//     Timeout() assertion is the canonical cross-platform check)
//
// Kept separate from the call sites so the intent is obvious at the
// check point — callers just read `isTimeout(err)` and know what
// they're asking about.
func isTimeout(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	return false
}

// canonicaliseTypeFilters validates and canonicalises a slice of
// type-filter strings. Each entry is trimmed, checked for CRLF (those
// would indicate caller corruption — the filter value stays off the
// wire, but a CRLF in it is almost certainly a bug), and mapped to the
// exact protocol.KnowledgeType* constant spelling. Duplicates (after
// canonicalisation) are de-duplicated so the walk loop doesn't
// re-compare the same filter twice.
//
// An empty slice (or nil) round-trips as a nil slice: no filter, match
// all. An entry that doesn't canonicalise returns an explicit
// "unknown type filter" error so a typo surfaces instead of silently
// dropping the entry and returning a subset of what the caller asked
// for. A whitespace-only entry is treated the same as a typo.
func canonicaliseTypeFilters(filters []string) ([]string, error) {
	if len(filters) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(filters))
	out := make([]string, 0, len(filters))
	for _, f := range filters {
		// Check CR/LF on the *untrimmed* value. TrimSpace strips
		// leading/trailing \r and \n, so a filter like "Pattern\r\n"
		// would be silently trimmed back to "Pattern" and accepted —
		// defeating the guard when a caller accidentally wires in a
		// line-oriented value. Reject any CR/LF anywhere in the raw
		// input; trim only after the check passes.
		if strings.ContainsAny(f, "\r\n") {
			return nil, fmt.Errorf("type filter contains control characters: %q", f)
		}
		trimmed := strings.TrimSpace(f)
		if trimmed == "" {
			return nil, fmt.Errorf("type filter is empty")
		}
		canonical, ok := canonicalKnowledgeType(trimmed)
		if !ok {
			return nil, fmt.Errorf(
				"unknown type filter %q (expected %s, %s, or %s)",
				f,
				protocol.KnowledgeTypePattern,
				protocol.KnowledgeTypeTrap,
				protocol.KnowledgeTypeArchitecturalTruth,
			)
		}
		if _, dup := seen[canonical]; dup {
			continue
		}
		seen[canonical] = struct{}{}
		out = append(out, canonical)
	}
	return out, nil
}

// knowledgeTypeMatchesAny reports whether an article matches any of the
// filters. An empty filter slice matches every article (the caller
// didn't ask for a specific classification). A non-empty slice matches
// when the article's classification (header-first, subject fallback)
// equals ANY listed filter — i.e. the filters are a union, not an
// intersection.
func knowledgeTypeMatchesAny(headerValue, subject string, filters []string) bool {
	if len(filters) == 0 {
		return true
	}
	for _, f := range filters {
		if knowledgeTypeMatches(headerValue, subject, f) {
			return true
		}
	}
	return false
}

// canonicalKnowledgeType maps a user-supplied filter string to the
// exact protocol.KnowledgeType* constant spelling when the input
// matches case-insensitively. Returns (canonical, true) on a match so
// the caller can use the canonical form for downstream comparisons,
// or ("", false) on an unknown value — the caller then surfaces an
// explicit "unknown type filter" error instead of silently yielding
// an empty result on a typo like "Patern".
func canonicalKnowledgeType(s string) (string, bool) {
	switch {
	case strings.EqualFold(s, protocol.KnowledgeTypePattern):
		return protocol.KnowledgeTypePattern, true
	case strings.EqualFold(s, protocol.KnowledgeTypeTrap):
		return protocol.KnowledgeTypeTrap, true
	case strings.EqualFold(s, protocol.KnowledgeTypeArchitecturalTruth):
		return protocol.KnowledgeTypeArchitecturalTruth, true
	}
	return "", false
}

// knowledgeTypeMatches reports whether an article classified by
// `headerValue` (from X-Honeycomb-Knowledge-Type) or `subject`
// (Subject-line fallback) belongs to `filter`. Matching is
// case-insensitive on both sides.
//
// The header is authoritative when present. Articles emitted since the
// X-Honeycomb-Knowledge-Type header was introduced classify themselves
// and must NOT be reclassified by their subject line — otherwise an
// article tagged "Trap" whose subject happened to start with "Pattern:"
// (e.g. "Pattern: don't do this" as a cautionary name) would wrongly
// match a "Pattern" filter. The subject prefix is consulted only when
// the header is absent, to cover legacy articles that predate the
// header. The subject fallback recognises the conventional prefix form
// "<Type>: <title>" emitted by the compound prompt before the header
// existed, plus "[<Type>] …" and "<Type> …" variants.
func knowledgeTypeMatches(headerValue, subject, filter string) bool {
	if filter == "" {
		return true
	}
	// Header authority path: when the modern header is set, trust it
	// exclusively. An empty header is the opt-in to legacy classification.
	if trimmed := strings.TrimSpace(headerValue); trimmed != "" {
		return strings.EqualFold(trimmed, filter)
	}
	// Legacy fallback: pre-header articles carry classification only
	// in the Subject prefix ("Pattern: …", "[Pattern] …", "Pattern …").
	target := strings.ToLower(filter)
	subj := strings.ToLower(strings.TrimSpace(subject))
	subj = strings.TrimLeft(subj, "[")
	if strings.HasPrefix(subj, target+":") ||
		strings.HasPrefix(subj, target+"]") ||
		strings.HasPrefix(subj, target+" ") {
		return true
	}
	return false
}

func (p *brokerPoster) Fetch(ctx context.Context, msgID string) (protocol.Article, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(30 * time.Second)
	}
	timeout := time.Until(deadline)
	if timeout <= 0 {
		return protocol.Article{}, ctx.Err()
	}

	conn, err := net.DialTimeout("tcp", p.addr, timeout)
	if err != nil {
		return protocol.Article{}, fmt.Errorf("nntp dial: %w", err)
	}
	conn.SetDeadline(deadline) //nolint:errcheck

	nc, err := nntp.NewClient(conn)
	if err != nil {
		conn.Close() //nolint:errcheck
		return protocol.Article{}, err
	}
	defer nc.Close() //nolint:errcheck

	body, err := nc.ArticleByID(msgID)
	if err != nil {
		return protocol.Article{}, err
	}
	return protocol.ParseArticle(body)
}

func extractMessageID(article string) string {
	for _, line := range strings.Split(article, "\r\n") {
		if strings.HasPrefix(strings.ToLower(line), "message-id:") {
			return strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
		}
	}
	return ""
}

func cmdStatus(ctx context.Context) error {
	cfg, err := config.Resolve()
	if err != nil {
		return err
	}

	mgr := substrate.NewManager(cfg)
	statuses := mgr.Status()

	fmt.Println("Substrate:")
	allHealthy := true
	for _, s := range statuses {
		icon := "✓"
		detail := "healthy"
		if !s.Healthy {
			icon = "✗"
			detail = s.Error
			allHealthy = false
		}
		fmt.Printf("  %s %-10s %s\n", icon, s.Name, detail)
	}

	// Pipeline state from Dolt.
	fmt.Println("\nPipeline:")
	dsn := mgr.DoltDSN()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		fmt.Println("  (unable to connect to Dolt)")
		if !allHealthy {
			return fmt.Errorf("substrate unhealthy")
		}
		return nil
	}
	defer db.Close() //nolint:errcheck

	if err := db.PingContext(ctx); err != nil {
		fmt.Println("  (Dolt not available)")
		if !allHealthy {
			return fmt.Errorf("substrate unhealthy")
		}
		return nil
	}

	store := broker.NewDoltStore(db)
	active, err := store.Active(ctx)
	if err != nil {
		fmt.Println("  (unable to query pipeline state)")
		if !allHealthy {
			return fmt.Errorf("substrate unhealthy")
		}
		return nil
	}

	if len(active) == 0 {
		fmt.Println("  no active runs")
	} else {
		for _, r := range active {
			ago := time.Since(r.UpdatedAt).Truncate(time.Second)
			fmt.Printf("  %-12s %-12s %-12s %-10s (%d retries)  %s ago\n",
				r.RunID, r.TicketID, r.Stage, r.State, r.RetryCount, ago)
		}
	}

	if !allHealthy {
		return fmt.Errorf("substrate unhealthy")
	}
	return nil
}

func cmdRun(ctx context.Context, ticketID string) error {
	cfg, err := config.Resolve()
	if err != nil {
		return err
	}

	if err := cfg.EnsureDataDirs(); err != nil {
		return err
	}

	// Acquire the substrate lock — same as cmdUp. Prevents concurrent
	// starts and lets hc down find and signal this process.
	lockFile, err := acquireLock(cfg)
	if err != nil {
		return err
	}
	defer lockFile.Close() //nolint:errcheck

	// Wire signal handling.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	go func() {
		select {
		case sig := <-sigCh:
			fmt.Fprintf(os.Stderr, "\nreceived %s, shutting down...\n", sig)
			cancel()
		case <-ctx.Done():
		}
	}()

	// Start substrate.
	mgr := substrate.NewManager(cfg)
	if err := mgr.Up(ctx); err != nil {
		return fmt.Errorf("substrate up: %w", err)
	}
	defer func() {
		if err := mgr.Down(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "substrate down: %v\n", err)
		} else {
			fmt.Println("substrate down")
		}
	}()
	fmt.Println("substrate up")

	setup, err := SetupPipeline(ctx, cfg, mgr, nil)
	if err != nil {
		return err
	}
	defer setup.Cleanup()

	taskID, err := setup.Broker.Submit(ctx, ticketID)
	if err != nil {
		return fmt.Errorf("submit: %w", err)
	}
	fmt.Printf("pipeline started: %s (ticket: %s)\n", taskID, ticketID)

	// Run the event loop — returns when the task completes or fails.
	runErr := setup.Broker.Run(ctx)

	// Check cancellation first — Ctrl-C means the user aborted,
	// not that the pipeline completed.
	if ctx.Err() != nil {
		return fmt.Errorf("pipeline canceled: %w", ctx.Err())
	}
	if runErr != nil {
		return fmt.Errorf("pipeline failed: %w", runErr)
	}

	fmt.Printf("pipeline complete for %s\n", ticketID)
	return nil
}

// validateRepoName checks that the directory basename is safe for use
// in NNTP newsgroup names (no control chars, tabs, or whitespace).
func validateRepoName(name string) error {
	if name == "" || name == "." || name == "/" {
		return fmt.Errorf("invalid repo name: %q", name)
	}
	for _, c := range name {
		if c < 0x20 || c == '\t' || c == ' ' {
			return fmt.Errorf("repo name %q contains invalid character %q", name, c)
		}
	}
	return nil
}
