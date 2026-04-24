package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/theappiary/honeycomb/internal/config"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// cmdRunClient implements the thin-client mode of `hc run <ticket>`:
// post a RUN_REQUEST article to the daemon's control newsgroup and
// exit. Progress is observable via `hc status` or the TUI; a dedicated
// streaming monitor on the CLI is deliberately out of scope for this
// phase to keep the command simple and deterministic.
//
// The client requires an already-running daemon. Starting one in-
// process would defeat the purpose of the thin client (we'd be back
// to the old foreground model) and subtly undermine hc up's lock —
// so a missing daemon is a named error that points the operator at
// `hc up` or `hc run --foreground`.
func cmdRunClient(ctx context.Context, ticketID string) error {
	cfg, err := config.Resolve()
	if err != nil {
		return err
	}
	if err := cfg.EnsureDataDirs(); err != nil {
		return err
	}
	return cmdRunClientWithConfig(ctx, cfg, ticketID)
}

// cmdRunClientWithConfig is the testable core of cmdRunClient: takes
// an already-resolved Config so tests can point DataDir at a temp
// directory without shelling out through the env-var layer. The
// daemon-readiness check and the NNTP post live here; cmdRunClient is
// the thin config-resolution wrapper.
//
// The readiness check uses isDaemonReady (lock held AND ready file
// present), not isSubstrateRunning (lock alone). The lock is acquired
// by cmdUp before the substrate is even up, so a client that races
// against `hc up` would see "running" while the control poller had
// not yet seeded its high-water mark — its RUN_REQUEST would post,
// the seed would advance past it, and the daemon would never see it.
// The ready file is only written AFTER seed completes, closing that
// window.
func cmdRunClientWithConfig(ctx context.Context, cfg *config.Config, ticketID string) error {
	if !isDaemonReady(cfg) {
		return fmt.Errorf(
			"honeycomb daemon is not ready; start it with `hc up` (or wait for it to finish booting) or run this ticket in-process with `hc run --foreground %s`",
			ticketID)
	}

	repoName := resolveRepoName(cfg)
	if err := validateRepoName(repoName); err != nil {
		return fmt.Errorf("resolve repo: %w", err)
	}

	// Assemble the RUN_REQUEST. RunID is a client-generated UUID the
	// daemon does not reuse as the broker task ID — the broker's
	// Submit assigns its own — but it lets the operator correlate
	// this client invocation with the article in the control group
	// when diagnosing from log payloads.
	clientRunID := fmt.Sprintf("client-%s", uuid.NewString()[:12])
	msgID := protocol.NewMessageID()
	article := protocol.Article{
		From:        fmt.Sprintf("hc@%s", protocol.MessageIDDomain),
		Newsgroups:  protocol.ControlNewsgroup(repoName),
		Subject:     fmt.Sprintf("run_request: %s", ticketID),
		MessageID:   msgID,
		Date:        time.Now().Format(time.RFC1123Z),
		Stage:       protocol.StageControl,
		RunID:       clientRunID,
		TicketID:    ticketID,
		Status:      protocol.StatusSubmitted,
		Repo:        repoName,
		ControlKind: protocol.ControlKindRunRequest,
		Body:        buildRunRequestBody(ticketID, clientRunID),
	}
	formatted, err := protocol.FormatArticle(article)
	if err != nil {
		return fmt.Errorf("format run_request: %w", err)
	}

	if err := postArticle(ctx, cfg, formatted); err != nil {
		return fmt.Errorf("post run_request: %w", err)
	}

	hclog.FromContext(ctx).InfoContext(ctx, "run_request posted",
		hclog.KeyTicketID, ticketID,
		"client_run_id", clientRunID,
		"message_id", msgID,
	)
	fmt.Printf("submitted run_request for %s\n", ticketID)
	fmt.Printf("  client_run_id: %s\n", clientRunID)
	fmt.Printf("  message_id:    %s\n", msgID)
	fmt.Println("the daemon will pick this up on its next control-poller tick.")
	fmt.Println("track progress with `hc status` or by launching the TUI (`hc`).")
	return nil
}

// postArticle dials the embedded NNTP server, sends one article, and
// closes. The deadline is derived from the caller's context when set;
// otherwise a 10s cap protects against a wedged substrate on an
// interactive CLI invocation.
func postArticle(ctx context.Context, cfg *config.Config, formatted string) error {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(10 * time.Second)
	}
	if time.Until(deadline) <= 0 {
		return fmt.Errorf("context deadline already elapsed: %w", ctx.Err())
	}

	dialCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	addr := fmt.Sprintf("localhost:%d", cfg.NNTPPort)
	nc, err := nntp.DialContext(dialCtx, addr)
	if err != nil {
		return fmt.Errorf("nntp dial %s: %w", addr, err)
	}
	// One-shot CLI client connection. The Post above has either
	// succeeded (article is on the spool, daemon will see it) or
	// returned its own error which the caller already sees. A
	// dangling Close error from QUIT teardown adds no signal and
	// must not mask the real return value.
	defer nc.Close() //nolint:errcheck

	if err := nc.SetDeadline(deadline); err != nil {
		return fmt.Errorf("set nntp deadline: %w", err)
	}

	if err := nc.Post(formatted); err != nil {
		return fmt.Errorf("nntp post: %w", err)
	}
	return nil
}

// buildRunRequestBody renders the RUN_REQUEST body. Kept small and
// self-describing so an operator reading the article out of the spool
// sees the request context without needing to cross-reference the
// submitting client. The ticket id is echoed in the body in addition
// to the X-Honeycomb-Ticket header so a plain `cat` on the spool file
// is already informative.
func buildRunRequestBody(ticketID, clientRunID string) string {
	return fmt.Sprintf("Ticket: %s\nClient-Run-ID: %s\nRequested-By: hc run\n",
		ticketID, clientRunID)
}

// resolveRepoName picks the repo name used to derive newsgroups.
// Mirrors the fallback chain used in cmdUp: prefer cfg.RepoRoot's
// basename (set by config.Resolve when a .honeycomb/ was found), then
// fall back to the working directory. Returning "" here makes
// validateRepoName reject it downstream.
func resolveRepoName(cfg *config.Config) string {
	if trimmed := strings.TrimSpace(cfg.RepoRoot); trimmed != "" {
		return filepath.Base(trimmed)
	}
	if wd, err := os.Getwd(); err == nil {
		return filepath.Base(wd)
	}
	return ""
}
