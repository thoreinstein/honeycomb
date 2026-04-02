package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/theappiary/honeycomb/internal/irc"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
)

func main() {
	backend := flag.String("backend", "", "LLM backend command (e.g., claude, gemini, codex)")
	flag.Parse()

	if flag.NArg() < 1 {
		fmt.Fprintf(os.Stderr, "Usage: hc-agent [--backend <name>] <prompt-path>\n")
		os.Exit(1)
	}
	promptPath := flag.Arg(0)

	runID := os.Getenv("HONEYCOMB_RUN_ID")
	ticketID := os.Getenv("HONEYCOMB_TICKET_ID")
	stage := protocol.Stage(os.Getenv("HONEYCOMB_STAGE"))
	repo := os.Getenv("HONEYCOMB_REPO")
	parentMsgID := os.Getenv("HONEYCOMB_PARENT_MSGID")
	nntpAddr := envOrDefault("HONEYCOMB_NNTP_ADDR", "localhost:1119")
	ircAddr := envOrDefault("HONEYCOMB_IRC_ADDR", "localhost:6667")
	ircChannel := envOrDefault("HONEYCOMB_IRC_CHANNEL", protocol.IRCChannel)

	if runID == "" || ticketID == "" || stage == "" || repo == "" {
		fmt.Fprintf(os.Stderr, "hc-agent: missing required env vars (HONEYCOMB_RUN_ID, HONEYCOMB_TICKET_ID, HONEYCOMB_STAGE, HONEYCOMB_REPO)\n")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, runID, ticketID, stage, repo, parentMsgID, nntpAddr, ircAddr, ircChannel, *backend, promptPath); err != nil {
		fmt.Fprintf(os.Stderr, "hc-agent: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, runID, ticketID string, stage protocol.Stage, repo, parentMsgID, nntpAddr, ircAddr, ircChannel, backend, promptPath string) error {
	// 1. Fetch input from NNTP if parent message exists.
	input, err := fetchInput(nntpAddr, parentMsgID)
	if err != nil {
		return fmt.Errorf("fetch input: %w", err)
	}

	// 2. Read prompt file to verify it exists — backend receives the path, not the content.
	_, err = os.ReadFile(promptPath)
	if err != nil {
		return fmt.Errorf("read prompt %s: %w", promptPath, err)
	}

	// 3. Call backend.
	output, err := callBackend(ctx, backend, promptPath, input)
	if err != nil {
		// Post failure article, then return error.
		postResult(nntpAddr, ircAddr, ircChannel, runID, ticketID, stage, repo, parentMsgID, "Stage failed: "+err.Error(), protocol.StatusFailed) //nolint:errcheck
		return fmt.Errorf("backend: %w", err)
	}

	// 4. Post success result.
	if err := postResult(nntpAddr, ircAddr, ircChannel, runID, ticketID, stage, repo, parentMsgID, output, protocol.StatusComplete); err != nil {
		return fmt.Errorf("post result: %w", err)
	}

	return nil
}

func fetchInput(nntpAddr, parentMsgID string) (string, error) {
	if parentMsgID == "" {
		return "", nil
	}

	nc, err := nntp.Dial(nntpAddr)
	if err != nil {
		return "", err
	}
	defer nc.Close() //nolint:errcheck

	raw, err := nc.ArticleByID(parentMsgID)
	if err != nil {
		return "", err
	}

	article, err := protocol.ParseArticle(raw)
	if err != nil {
		return "", err
	}

	return article.Body, nil
}

func callBackend(ctx context.Context, backend, promptPath, input string) (string, error) {
	if backend == "" {
		return "", fmt.Errorf("no backend configured (use --backend flag)")
	}

	cmd := exec.CommandContext(ctx, backend, "-p", promptPath)
	cmd.Stdin = strings.NewReader(input)
	cmd.Stderr = os.Stderr

	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("run %s: %w", backend, err)
	}

	return string(out), nil
}

func postResult(nntpAddr, ircAddr, ircChannel, runID, ticketID string, stage protocol.Stage, repo, parentMsgID, body string, status protocol.Status) error {
	msgID := protocol.NewMessageID()

	article := protocol.Article{
		From:       fmt.Sprintf("hc-agent-%s@%s", stage, protocol.MessageIDDomain),
		Newsgroups: protocol.Newsgroup(repo, stage),
		Subject:    fmt.Sprintf("[%s] %s %s", stage, runID, status),
		MessageID:  msgID,
		Date:       time.Now().Format(time.RFC1123Z),
		Stage:      stage,
		RunID:      runID,
		TicketID:   ticketID,
		Status:     status,
		Parent:     parentMsgID,
		Repo:       repo,
		Body:       body,
	}

	formatted, err := protocol.FormatArticle(article)
	if err != nil {
		return fmt.Errorf("format article: %w", err)
	}

	// Post to NNTP.
	nc, err := nntp.Dial(nntpAddr)
	if err != nil {
		return fmt.Errorf("nntp connect: %w", err)
	}
	defer nc.Close() //nolint:errcheck

	if err := nc.Post(formatted); err != nil {
		return fmt.Errorf("nntp post: %w", err)
	}

	// Signal IRC (best-effort — article is the record).
	signalIRC(ircAddr, ircChannel, runID, ticketID, stage, msgID, status)

	return nil
}

func signalIRC(ircAddr, ircChannel, runID, ticketID string, stage protocol.Stage, msgID string, status protocol.Status) {
	sig := protocol.SignalStageComplete
	if status == protocol.StatusFailed {
		sig = protocol.SignalStageFailed
	}

	ircMsg, err := protocol.FormatSignal(protocol.IRCMessage{
		Signal:    sig,
		RunID:     runID,
		TicketID:  ticketID,
		Stage:     stage,
		MessageID: msgID,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "hc-agent: format signal: %v\n", err)
		return
	}

	// FormatSignal includes the full PRIVMSG line with hardcoded channel.
	// Extract the payload after the first ":" — irc.Privmsg adds its own prefix.
	_, payload, _ := strings.Cut(ircMsg, ":")

	// IRC nick: max 9 chars.
	nick := runID
	if len(nick) > 9 {
		nick = nick[:9]
	}

	ic, err := irc.Dial(ircAddr, nick)
	if err != nil {
		fmt.Fprintf(os.Stderr, "hc-agent: irc connect: %v\n", err)
		return
	}
	defer ic.Close() //nolint:errcheck

	if err := ic.Privmsg(ircChannel, payload); err != nil {
		fmt.Fprintf(os.Stderr, "hc-agent: irc privmsg: %v\n", err)
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
