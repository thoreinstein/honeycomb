package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// DeferTriager is a conservative fallback Triager that classifies
// every incoming comment as DEFER — it opens a follow-up ticket
// acknowledging the feedback but never attempts an automated code
// fix and never drafts architectural explanations.
//
// Used when no LLM-backed Triager is configured: the pipeline still
// benefits from the agent's idempotent event handling and
// ticket-opening, but cannot "silently agree" with the wrong thing
// or burn a push on a hallucinated fix. Operators who want genuine
// triage must wire a GenkitTriager (or equivalent) explicitly.
type DeferTriager struct {
	// Title is the fixed follow-up-ticket title used for every
	// comment. Callers can override by setting this field directly
	// before passing the Triager to the agent — there's no builder
	// helper because the wiring is a one-liner and there's nothing
	// else to configure together. Leaving it empty causes Triage to
	// synthesise a per-request default at render time (see below).
	Title string
	// Labels attach to every defer ticket the fallback opens.
	Labels []string
}

// Triage always returns TriageDefer with a short reply body and
// a follow-up title derived from the PR / comment location.
func (t *DeferTriager) Triage(_ context.Context, req TriageRequest) (TriageVerdict, error) {
	title := t.Title
	if strings.TrimSpace(title) == "" {
		// Trim CommentPath before branching on "empty" so a
		// whitespace-only path doesn't slip through and produce a
		// title like "comment at   " with dangling spaces. Matches
		// the normalisation replyInReplyToFor already applies, so
		// anchor handling stays consistent across the agent.
		commentPath := strings.TrimSpace(req.CommentPath)
		switch {
		case commentPath != "" && req.CommentLine > 0:
			title = fmt.Sprintf("Follow up on PR #%d comment at %s:%d", req.PRNumber, commentPath, req.CommentLine)
		case commentPath != "":
			// Inline comments without a line number (e.g. file-level
			// review comments) shouldn't emit `path:0` — drop the
			// colon-line suffix so the title reads cleanly.
			title = fmt.Sprintf("Follow up on PR #%d comment at %s", req.PRNumber, commentPath)
		default:
			title = fmt.Sprintf("Follow up on PR #%d review feedback", req.PRNumber)
		}
	}
	return TriageVerdict{
		Action:      TriageDefer,
		Reason:      "automated triage disabled; tracking as follow-up",
		DeferTitle:  title,
		DeferLabels: t.Labels,
		ReplyBody:   "Thanks for the review. The automated PR Comments Agent is configured in conservative mode, so I'm tracking this as a follow-up rather than attempting to apply it directly.",
	}, nil
}

// TriageJSONParser extracts a TriageVerdict from the JSON output of
// an LLM configured with the prompts/pr-comment.md triage prompt.
// Exposed as a standalone helper so any LLM-backed Triager
// implementation can reuse the parse/validate path without
// duplicating the JSON handling.
//
// Accepts a raw LLM response string — leading/trailing whitespace,
// one optional set of ```json fences, and trailing commentary are
// stripped before parsing, matching the shapes real models
// occasionally emit despite the prompt's "no fences" instruction.
//
// Validates: action is one of APPLY/REPLY/DEFER; REPLY has a non-
// empty reply_body; APPLY has a non-empty fix_prompt; DEFER has a
// non-empty defer_title AND reply_body. An unknown action or a
// missing required field returns an error — better to log and drop
// the event than dispatch to the wrong handler.
func TriageJSONParser(raw string) (TriageVerdict, error) {
	text := strings.TrimSpace(raw)
	if text == "" {
		return TriageVerdict{}, errors.New("triage parse: empty response")
	}

	// Strip one pair of ```json fences if present.
	text = stripJSONFence(text)

	// LLMs sometimes append commentary after the JSON object; keep
	// only through the matching close brace.
	if idx := matchingBraceEnd(text); idx > 0 {
		text = text[:idx]
	}

	var raw2 struct {
		Action     string   `json:"action"`
		Reason     string   `json:"reason"`
		ReplyBody  string   `json:"reply_body"`
		FixPrompt  string   `json:"fix_prompt"`
		DeferTitle string   `json:"defer_title"`
		Labels     []string `json:"defer_labels"`
	}
	if err := json.Unmarshal([]byte(text), &raw2); err != nil {
		return TriageVerdict{}, fmt.Errorf("triage parse: %w", err)
	}

	action := TriageAction(strings.ToUpper(strings.TrimSpace(raw2.Action)))
	switch action {
	case TriageApply:
		if strings.TrimSpace(raw2.FixPrompt) == "" {
			return TriageVerdict{}, errors.New("triage parse: APPLY missing fix_prompt")
		}
	case TriageReply:
		if strings.TrimSpace(raw2.ReplyBody) == "" {
			return TriageVerdict{}, errors.New("triage parse: REPLY missing reply_body")
		}
	case TriageDefer:
		if strings.TrimSpace(raw2.DeferTitle) == "" {
			return TriageVerdict{}, errors.New("triage parse: DEFER missing defer_title")
		}
		if strings.TrimSpace(raw2.ReplyBody) == "" {
			return TriageVerdict{}, errors.New("triage parse: DEFER missing reply_body")
		}
	default:
		return TriageVerdict{}, fmt.Errorf("triage parse: unknown action %q", raw2.Action)
	}

	return TriageVerdict{
		Action:      action,
		Reason:      strings.TrimSpace(raw2.Reason),
		ReplyBody:   raw2.ReplyBody,
		FixPrompt:   raw2.FixPrompt,
		DeferTitle:  raw2.DeferTitle,
		DeferLabels: raw2.Labels,
	}, nil
}

// stripJSONFence removes one surrounding ```json ... ``` fence pair
// from s, if present. A mismatched fence (open without close, or
// vice versa) returns s unchanged — the caller's JSON unmarshal
// will surface the real parse error.
func stripJSONFence(s string) string {
	trimmed := strings.TrimSpace(s)
	if !strings.HasPrefix(trimmed, "```") {
		return trimmed
	}
	// Skip the opening fence line entirely.
	nl := strings.Index(trimmed, "\n")
	if nl < 0 {
		return trimmed
	}
	body := trimmed[nl+1:]
	end := strings.LastIndex(body, "```")
	if end < 0 {
		return trimmed
	}
	return strings.TrimSpace(body[:end])
}

// matchingBraceEnd returns the index (exclusive) of the closing
// brace that matches the first opening brace in s, or 0 if none
// exists. Ignores brace-like characters inside JSON string literals
// (the LLM occasionally emits quoted text containing `{` or `}`).
// Returns 0 on any parse anomaly; the caller falls back to treating
// the whole string as JSON and lets json.Unmarshal surface the
// error with better context.
func matchingBraceEnd(s string) int {
	depth := 0
	inString := false
	escaped := false
	for i, r := range s {
		if inString {
			if escaped {
				escaped = false
				continue
			}
			switch r {
			case '\\':
				escaped = true
			case '"':
				inString = false
			}
			continue
		}
		switch r {
		case '"':
			inString = true
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return i + 1
			}
		}
	}
	return 0
}
