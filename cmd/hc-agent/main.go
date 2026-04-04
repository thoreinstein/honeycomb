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

	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/irc"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
)

func main() {
	backend := flag.String("backend", "", "LLM backend command (e.g., claude, gemini, codex)")
	flag.Parse()

	if flag.NArg() < 1 {
		fmt.Fprintf(os.Stderr, "Usage: hc-agent [--backend <name>] <assignment-message-id>\n")
		os.Exit(1)
	}
	assignmentMsgID := flag.Arg(0)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, *backend, assignmentMsgID); err != nil {
		fmt.Fprintf(os.Stderr, "hc-agent: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, backend, assignmentMsgID string) error {
	// Resolve substrate addresses from config cascade.
	cfg, err := config.Resolve()
	if err != nil {
		return fmt.Errorf("resolve config: %w", err)
	}
	nntpAddr := fmt.Sprintf("localhost:%d", cfg.NNTPPort)
	ircAddr := fmt.Sprintf("localhost:%d", cfg.IRCPort)

	// 1. Fetch assignment article from NNTP.
	assignment, err := fetchArticle(nntpAddr, assignmentMsgID)
	if err != nil {
		return fmt.Errorf("fetch assignment: %w", err)
	}

	runID := assignment.RunID
	ticketID := assignment.TicketID
	stage := assignment.Stage
	repo := assignment.Repo
	parentMsgID := assignment.Parent
	promptPath := assignment.Prompt
	resultID := assignment.ResultID

	if resultID == "" {
		resultID = protocol.NewMessageID()
	}

	// 2. Fetch input from parent article if one exists.
	input, err := fetchInput(nntpAddr, parentMsgID)
	if err != nil {
		return fmt.Errorf("fetch input: %w", err)
	}

	// 3. Verify prompt file exists.
	if promptPath == "" {
		return fmt.Errorf("assignment has no prompt path")
	}
	if _, err := os.ReadFile(promptPath); err != nil {
		return fmt.Errorf("read prompt %s: %w", promptPath, err)
	}

	// 4. Call backend.
	output, err := callBackend(ctx, backend, promptPath, input)
	if err != nil {
		postResult(nntpAddr, ircAddr, resultID, runID, ticketID, stage, repo, parentMsgID, "Stage failed: "+err.Error(), protocol.StatusFailed) //nolint:errcheck
		return fmt.Errorf("backend: %w", err)
	}

	// 5. Post success result.
	if err := postResult(nntpAddr, ircAddr, resultID, runID, ticketID, stage, repo, parentMsgID, output, protocol.StatusComplete); err != nil {
		return fmt.Errorf("post result: %w", err)
	}

	return nil
}

func fetchArticle(nntpAddr, msgID string) (protocol.Article, error) {
	nc, err := nntp.Dial(nntpAddr)
	if err != nil {
		return protocol.Article{}, err
	}
	defer nc.Close() //nolint:errcheck

	raw, err := nc.ArticleByID(msgID)
	if err != nil {
		return protocol.Article{}, err
	}

	return protocol.ParseArticle(raw)
}

func fetchInput(nntpAddr, parentMsgID string) (string, error) {
	if parentMsgID == "" {
		return "", nil
	}

	article, err := fetchArticle(nntpAddr, parentMsgID)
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

func postResult(nntpAddr, ircAddr, msgID, runID, ticketID string, stage protocol.Stage, repo, parentMsgID, body string, status protocol.Status) error {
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

	nc, err := nntp.Dial(nntpAddr)
	if err != nil {
		return fmt.Errorf("nntp connect: %w", err)
	}
	defer nc.Close() //nolint:errcheck

	if err := nc.Post(formatted); err != nil {
		return fmt.Errorf("nntp post: %w", err)
	}

	signalIRC(ircAddr, runID, ticketID, stage, msgID, status)

	return nil
}

func signalIRC(ircAddr, runID, ticketID string, stage protocol.Stage, msgID string, status protocol.Status) {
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

	_, payload, _ := strings.Cut(ircMsg, ":")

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

	if err := ic.Privmsg(protocol.IRCChannel, payload); err != nil {
		fmt.Fprintf(os.Stderr, "hc-agent: irc privmsg: %v\n", err)
	}
}
