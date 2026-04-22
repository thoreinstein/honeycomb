package pipeline

import (
	"fmt"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// StartListening returns a tea.Cmd that blocks on the observer channel
// and returns one BrokerEventMsg. The caller must re-issue StartListening
// after each message to continue draining events. The done channel allows
// the root model to unblock the goroutine when the pipeline panel is
// dismissed, preventing goroutine leaks.
func StartListening(obs *broker.Observer, done <-chan struct{}) tea.Cmd {
	return func() tea.Msg {
		select {
		case ev, ok := <-obs.Events():
			if !ok {
				return nil
			}
			return BrokerEventMsg{Event: ev}
		case <-done:
			return nil
		}
	}
}

// tickCmd returns a tea.Cmd that sends a TickMsg every second.
func tickCmd() tea.Cmd {
	return tea.Tick(time.Second, func(t time.Time) tea.Msg {
		return TickMsg{Time: t}
	})
}

// spinnerTickCmd returns a tea.Cmd that sends a SpinnerTickMsg every 100ms.
func spinnerTickCmd() tea.Cmd {
	return tea.Tick(100*time.Millisecond, func(t time.Time) tea.Msg {
		return SpinnerTickMsg{Time: t}
	})
}

// fetchArticleCmd returns a tea.Cmd that fetches an NNTP article by Message-ID.
// When isGate is true the resulting ArticleFetchedMsg is tagged as gate output.
func fetchArticleCmd(addr, messageID string, stage protocol.Stage, isGate bool) tea.Cmd {
	return func() tea.Msg {
		client, err := nntp.Dial(addr)
		if err != nil {
			return ArticleFetchedMsg{Stage: stage, MessageID: messageID, IsGate: isGate, Err: fmt.Errorf("dial: %w", err)}
		}
		defer client.Close() //nolint:errcheck // best-effort cleanup

		raw, err := client.ArticleByID(messageID)
		if err != nil {
			return ArticleFetchedMsg{Stage: stage, MessageID: messageID, IsGate: isGate, Err: fmt.Errorf("fetch: %w", err)}
		}

		article, err := protocol.ParseArticle(raw)
		if err != nil {
			return ArticleFetchedMsg{Stage: stage, MessageID: messageID, IsGate: isGate, Err: fmt.Errorf("parse: %w", err)}
		}

		return ArticleFetchedMsg{Stage: stage, MessageID: messageID, IsGate: isGate, Article: article}
	}
}
