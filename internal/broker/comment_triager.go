package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"text/template"
	"time"
	"unicode/utf8"

	"github.com/firebase/genkit/go/ai"
	"github.com/firebase/genkit/go/genkit"

	"github.com/theappiary/honeycomb/internal/defaults"
	hclog "github.com/theappiary/honeycomb/internal/log"
)

// embeddedTriagePromptPath is the path inside defaults.FS that holds
// the built-in triage prompt used when no on-disk override exists or
// the override is missing. Pinned here so the embedded fallback is a
// one-liner at the call site and changes to the embed layout surface
// at compile time.
const embeddedTriagePromptPath = "prompts/pr-comment.md"

// defaultTriageTimeout is used when a GenkitTriager is constructed
// without an explicit Timeout. Matches the coordinator default so
// triage calls do not outlive routing decisions on the same model.
const defaultTriageTimeout = 30 * time.Second

// triagerFallbackErrorMax bounds the FallbackError string the
// GenkitTriager attaches to EventTriagerFallback. Underlying errors
// can wrap a multi-kilobyte HTTP body (genkit Generate occasionally
// surfaces the raw upstream response on 5xx); truncating keeps the
// Events Log readable without dropping the leading diagnostic.
const triagerFallbackErrorMax = 200

// triagerFallbackStdoutTailMax bounds the FallbackStdoutTail string
// the LLM-backed Triagers attach to EventTriagerFallback on
// "parse error" / "count mismatch" — the failure modes where the
// raw model output is the diagnostic that matters. Sized larger than
// the error cap because a useful tail typically needs to show the
// closing brace of the JSON object the parser couldn't complete,
// plus any trailing model commentary that hints at why.
const triagerFallbackStdoutTailMax = 512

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
// a follow-up title derived from the PR / comment location. Kept as a
// concrete-type method (no longer on the Triager interface) so the
// existing unit tests and any caller that just wants a single
// conservative verdict can stay one-liners.
func (t *DeferTriager) Triage(_ context.Context, req TriageRequest) (TriageVerdict, error) {
	return t.deferVerdict(req), nil
}

// TriageBatch satisfies the batched Triager contract by mapping each
// request to its own conservative DEFER verdict. There is no per-batch
// LLM call to amortise — DeferTriager is the fail-conservative
// fallback — so iterating is the simplest correct implementation.
func (t *DeferTriager) TriageBatch(_ context.Context, reqs []TriageRequest) ([]TriageVerdict, error) {
	verdicts := make([]TriageVerdict, len(reqs))
	for i, req := range reqs {
		verdicts[i] = t.deferVerdict(req)
	}
	return verdicts, nil
}

// deferVerdict builds a single conservative DEFER verdict for req.
// Centralised so Triage and TriageBatch produce identical shapes
// without duplicating the title-derivation switch.
func (t *DeferTriager) deferVerdict(req TriageRequest) TriageVerdict {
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
	}
}

// guardDeferTriagerSatisfiesTriager pins *DeferTriager against the
// Triager contract so a future signature drift breaks here rather
// than at the pipeline wiring site.
var _ Triager = (*DeferTriager)(nil)

// HeuristicDropTriager wraps an inner Triager and short-circuits
// requests that match a small set of unambiguously non-actionable
// shapes — currently just bot-authored review-level summary bodies
// (the "PR overview" Copilot posts on every review). Matched
// requests resolve to a DROP verdict; everything else is delegated
// to Inner verbatim, preserving the inner triager's batch semantics
// and per-request ordering.
//
// Designed as a fallback-side filter so the noise reduction holds
// even when the LLM-backed triager fails parsing — that's the
// exact scenario where DeferTriager-only would open a ticket per
// comment in the batch (see PR #164 for the empirical case). The
// LLM-side prompt also classifies these as DROP on the happy path,
// so when the LLM succeeds this wrapper is a no-op (Inner sees
// every request and returns the LLM's verdict).
//
// Heuristics are deliberately conservative — false-negative is
// preferred over false-positive. A request that doesn't obviously
// match falls through to Inner; the inner triager (typically
// DeferTriager) handles ambiguous cases by opening a ticket the
// operator can close, which costs less than silently stranding
// reviewer feedback.
type HeuristicDropTriager struct {
	// Inner is the fallback Triager handed every request that
	// doesn't match a heuristic. Required — a nil Inner panics at
	// TriageBatch time rather than silently dropping every request,
	// matching the "fail loud at boundary" posture of the rest of
	// the broker package.
	Inner Triager
	// Emit is the optional broker event sink. When set,
	// HeuristicDropTriager fires EventTriageDropped with the
	// matched comment ID and a short reason string so the TUI /
	// Events Log surfaces the drop alongside other triage outcomes.
	// Leaving it nil is fine — the drop is still recorded by the
	// agent's normal AppendSeenCommentIDs path; the event just
	// gives operators visibility.
	Emit func(BrokerEvent)
}

var _ Triager = (*HeuristicDropTriager)(nil)

// TriageBatch walks reqs and resolves each to either a DROP verdict
// (when a heuristic matches) or the inner triager's verdict (for
// everything else). The inner call is made once with all
// non-matched requests so batch-amortising triagers — a future
// LLM-backed Inner, for example — keep their O(1) call shape;
// returned verdicts are stitched back into input order so the
// caller sees a slice with len == len(reqs) and verdicts[i]
// applies to reqs[i].
func (t *HeuristicDropTriager) TriageBatch(ctx context.Context, reqs []TriageRequest) ([]TriageVerdict, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	if t.Inner == nil {
		return nil, errors.New("heuristic drop triager: inner is nil")
	}

	verdicts := make([]TriageVerdict, len(reqs))
	delegateIndices := make([]int, 0, len(reqs))
	delegateReqs := make([]TriageRequest, 0, len(reqs))
	for i, req := range reqs {
		if reason, ok := heuristicDropReason(req); ok {
			verdicts[i] = TriageVerdict{
				Action: TriageDrop,
				Reason: reason,
			}
			t.emitDropped(req, reason)
			continue
		}
		delegateIndices = append(delegateIndices, i)
		delegateReqs = append(delegateReqs, req)
	}

	if len(delegateReqs) == 0 {
		return verdicts, nil
	}

	inner, err := t.Inner.TriageBatch(ctx, delegateReqs)
	if err != nil {
		return nil, err
	}
	if len(inner) != len(delegateReqs) {
		return nil, fmt.Errorf("heuristic drop triager: inner returned %d verdicts for %d requests", len(inner), len(delegateReqs))
	}
	for j, idx := range delegateIndices {
		verdicts[idx] = inner[j]
	}
	return verdicts, nil
}

// emitDropped fires EventTriageDropped for a heuristic-matched req.
// Mirrors the event the PRCommentsAgent emits when the LLM itself
// returned a DROP verdict so the TUI / Events Log can't tell the
// two sources apart from the consumer's perspective — the audit
// trail is "comment was dropped, here's why", not "which layer
// chose to drop it".
func (t *HeuristicDropTriager) emitDropped(req TriageRequest, reason string) {
	if t.Emit == nil {
		return
	}
	t.Emit(BrokerEvent{
		Type:         EventTriageDropped,
		TaskID:       req.RunID,
		RunID:        req.RunID,
		TicketID:     req.TicketID,
		PRNumber:     req.PRNumber,
		PRCommentID:  req.CommentID,
		TriageAction: string(TriageDrop),
		Action:       "drop",
		Reason:       reason,
		Timestamp:    time.Now(),
	})
}

// heuristicDropReason returns a short reason string and true when
// req matches a known non-actionable shape; ("", false) otherwise.
//
// v1 match: bot-authored review-level summary body — empty
// CommentPath (so the comment is the review submission itself, not
// an inline anchored to a file diff) AND a bot-shaped author login
// (case-insensitive substring "copilot") AND a body that contains
// the canonical Copilot summary marker ("## Pull request overview"
// or the "Reviewed changes" table header). Any of those three
// failing falls through to the inner triager.
//
// The conjunction is deliberate: an inline comment from Copilot
// might be a real bug-surface ping (we want DEFER, not DROP); a
// human-authored review body that opens with "Pull request
// overview" is rare enough that the inner DeferTriager is the
// right home for it; a Copilot review body without the canonical
// marker is treated cautiously because Copilot's review template
// could change. All three signals together identify the exact
// noise class PR #164 surfaced.
func heuristicDropReason(req TriageRequest) (string, bool) {
	if strings.TrimSpace(req.CommentPath) != "" {
		return "", false
	}
	author := strings.ToLower(strings.TrimSpace(req.CommentAuthor))
	if author == "" || !strings.Contains(author, "copilot") {
		return "", false
	}
	body := req.CommentBody
	if !strings.Contains(body, "## Pull request overview") &&
		!strings.Contains(body, "Reviewed changes") {
		return "", false
	}
	return "heuristic: copilot review-level summary", true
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
// Validates: action is one of APPLY/REPLY/DEFER/DROP; REPLY has a
// non-empty reply_body; APPLY has a non-empty fix_prompt; DEFER has
// a non-empty defer_title AND reply_body; DROP requires no payload
// fields beyond the triage rationale itself (reply_body / fix_prompt
// / defer_title may be present but are ignored — the dispatch path
// is a no-op). An unknown action or a missing required field returns
// an error — better to log and drop the event than dispatch to the
// wrong handler.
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
	case TriageDrop:
		// DROP carries no required payload — the dispatch path is a
		// no-op that records the comment as seen. The reason field is
		// optional but recommended; the agent surfaces it on
		// EventTriageDropped so an operator can audit why the LLM
		// dropped the comment.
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

// GenkitTriager is an LLM-backed Triager that classifies PR comments
// using Firebase Genkit. It loads a prompt template (preferring an
// on-disk override at `.honeycomb/prompts/pr-comment.md` when present,
// falling back to the embedded default), renders it with request
// context, invokes the configured model with a timeout, and parses
// the response via TriageJSONParser.
//
// The Triager is fail-conservative: any error encountered along the
// way — prompt load, template render, LLM generate, JSON parse —
// causes a delegation to Fallback (defaulting to a DeferTriager) so a
// comment is never silently dropped. A nil Fallback is treated the
// same as an unset one and resolves to DeferTriager via the fallback()
// helper — there is no opt-out path for the error. The pipeline
// builder therefore wires a fallback so an operator losing an API key
// mid-run does not lose the PR Comments Agent along with it; tests
// that need to inspect the raw error should call the unexported
// triage() directly rather than Triage.
type GenkitTriager struct {
	// Genkit is the initialised Genkit instance. Must be non-nil.
	Genkit *genkit.Genkit
	// Model is the fully qualified model identifier Genkit resolves
	// (e.g. "openai/gpt-4o-mini"). Must be non-empty.
	Model string
	// Timeout bounds a single Generate call. Zero picks a sensible
	// default (defaultTriageTimeout) so a half-configured Triager
	// still behaves.
	Timeout time.Duration
	// PromptPath is the on-disk override path (typically
	// `<repo_root>/.honeycomb/prompts/pr-comment.md`). Empty means
	// "always use the embedded default". A non-empty path that does
	// not exist on disk transparently falls back to the embedded
	// default so operators can add/remove overrides without
	// restarting the pipeline.
	PromptPath string
	// Fallback is delegated to when the LLM path fails. Nil is
	// treated as a zero-value &DeferTriager{} so a misconfigured
	// Triager still produces a safe verdict — callers can set this
	// to any Triager (e.g. a fake in tests) to observe the fallback
	// path.
	Fallback Triager
	// Emit, when non-nil, is called with an EventTriagerFallback
	// BrokerEvent every time Triage delegates to the configured
	// Fallback. Nil is treated as "do not emit" so unit tests and
	// any partial wiring still produce a safe verdict — the
	// fallback delegation itself does not depend on Emit being set.
	// Wired to broker.Broker.Emit at pipeline construction time so
	// observers see fallback events on the same channel as stage
	// and gate events.
	Emit func(BrokerEvent)
}

// TriagePromptData is the struct handed to text/template when
// rendering the triage prompt. Operators who customise
// `.honeycomb/prompts/pr-comment.md` can reference these fields via
// `{{.FieldName}}`; the built-in prompt currently does not, but the
// same data is also appended as a deterministic "Request Context"
// block so the LLM always sees the request regardless of whether the
// operator embeds the template variables themselves.
type TriagePromptData struct {
	RunID         string
	TicketID      string
	PRNumber      int
	CommentAuthor string
	CommentBody   string
	CommentPath   string
	CommentLine   int
	Branch        string
	// Articles carries the Refine / Analyze / Implement / Review
	// stage outputs the agent assembled so the LLM can ground its
	// response in the actual implementation. Each entry's Body is
	// the article's markdown content.
	Articles []TriagePromptArticle
}

// TriagePromptArticle is the flattened, template-friendly view of a
// protocol.Article used by TriagePromptData. The separation keeps the
// template surface narrow and avoids exposing the full Article type
// (with all its NNTP headers) to operator-authored prompts.
type TriagePromptArticle struct {
	Stage   string
	Subject string
	From    string
	Body    string
}

// Triage delegates to the LLM and, on any error, to Fallback. The
// wrapper swallows the underlying error so the PRCommentsAgent's
// dispatch path is not aborted — the agent still marks the comment
// as processed and posts the conservative DEFER reply, which matches
// the pre-LLM behaviour operators are already deployed against. The
// error is logged at WARN so the failure is visible in telemetry,
// and an EventTriagerFallback is emitted (when Emit is wired) so
// the Events Log/TUI can surface the failure alongside stage events.
//
// Kept as a concrete-type method (no longer on the Triager interface)
// so the existing direct unit tests continue to exercise the
// single-comment prompt path. Production code paths route through
// TriageBatch instead, which uses a different multi-comment prompt
// and the BatchTriageJSONParser.
func (t *GenkitTriager) Triage(ctx context.Context, req TriageRequest) (TriageVerdict, error) {
	verdict, err := t.triage(ctx, req)
	if err == nil {
		return verdict, nil
	}
	// Resolve the fallback before logging so the WARN line carries
	// the concrete type. Callers that override Fallback (tests use
	// recordingFallback; production may wire something custom in
	// future) otherwise read a misleading "falling back to
	// DeferTriager" message that doesn't match the actual delegate.
	fb := t.fallback()
	fallbackType := fmt.Sprintf("%T", fb)
	hclog.FromContext(ctx).WarnContext(ctx,
		"pr comments: genkit triage failed, falling back to configured triager",
		hclog.KeyError, err,
		hclog.KeyRunID, req.RunID,
		hclog.KeyTicketID, req.TicketID,
		"pr_number", req.PRNumber,
		"fallback_triager", fallbackType,
	)
	if t.Emit != nil {
		t.Emit(BrokerEvent{
			Type:           EventTriagerFallback,
			TaskID:         req.RunID,
			RunID:          req.RunID,
			TicketID:       req.TicketID,
			PRNumber:       req.PRNumber,
			FallbackReason: "llm error",
			FallbackError:  truncateFallbackError(err.Error()),
			FallbackType:   fallbackType,
			Timestamp:      time.Now(),
		})
	}
	verdicts, fbErr := fb.TriageBatch(ctx, []TriageRequest{req})
	if fbErr != nil {
		return TriageVerdict{}, fbErr
	}
	if len(verdicts) != 1 {
		return TriageVerdict{}, fmt.Errorf("triage fallback: expected 1 verdict, got %d", len(verdicts))
	}
	return verdicts[0], nil
}

// TriageBatch is the production path the PRCommentsAgent calls. It
// renders a multi-comment prompt covering every entry in reqs in a
// single LLM invocation, parses the response as a JSON array of
// verdicts via BatchTriageJSONParser, and returns one verdict per
// request in input order.
//
// Fail-conservative posture mirrors Triage: any error along the way
// — empty batch, prompt build, LLM generate, parse, count mismatch —
// resolves to N verdicts produced by the configured Fallback rather
// than bubbling out, so the agent's flush step still has something
// to dispatch (DEFER tickets get opened for every comment in the
// batch instead of silently dropping them). EventTriagerFallback is
// emitted exactly once per failed batch with FallbackReason set so
// operators can distinguish parse failures from upstream 5xx without
// reading WARN logs.
//
// An empty reqs slice short-circuits to (nil, nil) so callers don't
// have to guard the call site — the agent's flush helper buffers per
// (run, PR) and may briefly hold an empty slot.
func (t *GenkitTriager) TriageBatch(ctx context.Context, reqs []TriageRequest) ([]TriageVerdict, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	verdicts, reason, rawStdout, err := t.triageBatch(ctx, reqs)
	if err == nil {
		return verdicts, nil
	}
	fb := t.fallback()
	fallbackType := fmt.Sprintf("%T", fb)
	// Pull the lead-off request for the log/event metadata. Every
	// request in a batch shares (RunID, TicketID, PRNumber) by
	// construction (the agent buffers per (run, PR)), so picking the
	// first is canonical rather than an arbitrary choice.
	head := reqs[0]
	hclog.FromContext(ctx).WarnContext(ctx,
		"pr comments: genkit batch triage failed, falling back to configured triager",
		hclog.KeyError, err,
		hclog.KeyRunID, head.RunID,
		hclog.KeyTicketID, head.TicketID,
		"pr_number", head.PRNumber,
		"batch_size", len(reqs),
		"fallback_reason", reason,
		"fallback_triager", fallbackType,
	)
	if t.Emit != nil {
		t.Emit(BrokerEvent{
			Type:               EventTriagerFallback,
			TaskID:             head.RunID,
			RunID:              head.RunID,
			TicketID:           head.TicketID,
			PRNumber:           head.PRNumber,
			FallbackReason:     reason,
			FallbackError:      truncateFallbackError(err.Error()),
			FallbackType:       fallbackType,
			FallbackStdoutTail: truncateFallbackStdoutTail(rawStdout),
			BatchCount:         len(reqs),
			Timestamp:          time.Now(),
		})
	}
	return fb.TriageBatch(ctx, reqs)
}

// truncateFallbackError caps the underlying error string at
// triagerFallbackErrorMax characters (runes, not bytes) and appends
// an ellipsis when truncation actually happens. Operates on runes so
// multibyte upstream errors — UTF-8 messages from Ollama, non-ASCII
// proxy banners, etc. — are never sliced mid-rune; doing that would
// emit invalid UTF-8 into the broker event stream and break the
// documented character-count contract. Returns the input verbatim
// when it is already within the cap so the common short-error path
// doesn't pay an allocation.
func truncateFallbackError(s string) string {
	// Fast path: byte length within cap implies rune count within
	// cap (rune count is always <= byte count for valid UTF-8), so
	// short errors return without scanning or allocating.
	if len(s) <= triagerFallbackErrorMax {
		return s
	}
	// Long-byte path: a multibyte string can still fit under the
	// rune cap even when its byte length exceeds it; count first and
	// only allocate the rune slice when truncation is actually
	// required.
	if utf8.RuneCountInString(s) <= triagerFallbackErrorMax {
		return s
	}
	runes := []rune(s)
	return string(runes[:triagerFallbackErrorMax]) + "..."
}

// truncateFallbackStdoutTail keeps the trailing
// triagerFallbackStdoutTailMax runes of s, prefixing with an
// ellipsis when truncation actually happens. Tail-anchored — the
// opposite of truncateFallbackError — because for an unparseable
// LLM response the diagnostic value is at the END of the output:
// the closing brace the parser never reached, the trailing
// commentary the model tacked on, the truncation marker itself.
// Operates on runes so multibyte UTF-8 is never sliced mid-rune.
func truncateFallbackStdoutTail(s string) string {
	if len(s) <= triagerFallbackStdoutTailMax {
		return s
	}
	if utf8.RuneCountInString(s) <= triagerFallbackStdoutTailMax {
		return s
	}
	runes := []rune(s)
	return "..." + string(runes[len(runes)-triagerFallbackStdoutTailMax:])
}

// fallback returns the configured Fallback or a default DeferTriager
// when none is set. Centralised so the nil check is in one place and
// a future change (e.g. honouring Labels on the default) is a
// one-line edit.
func (t *GenkitTriager) fallback() Triager {
	if t.Fallback != nil {
		return t.Fallback
	}
	return &DeferTriager{}
}

// triage is the error-returning core. Separated from Triage so the
// fallback wrapper is a pure error-handling layer — all the real work
// lives here and is straightforward to unit-test.
func (t *GenkitTriager) triage(ctx context.Context, req TriageRequest) (TriageVerdict, error) {
	if t.Genkit == nil {
		return TriageVerdict{}, errors.New("triage: genkit instance is nil")
	}
	if strings.TrimSpace(t.Model) == "" {
		return TriageVerdict{}, errors.New("triage: model is empty")
	}

	prompt, err := t.buildPrompt(req)
	if err != nil {
		return TriageVerdict{}, err
	}

	timeout := t.Timeout
	if timeout <= 0 {
		timeout = defaultTriageTimeout
	}
	genCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Use WithPromptFn to keep percent-sign safety (matching
	// GenkitCoordinator). The prompt may contain quoted JSON with
	// `%` sequences and WithPrompt runs fmt.Sprintf on its input.
	resp, err := genkit.Generate(genCtx, t.Genkit,
		ai.WithPromptFn(func(_ context.Context, _ any) (string, error) {
			return prompt, nil
		}),
		ai.WithModelName(t.Model),
	)
	if err != nil {
		return TriageVerdict{}, fmt.Errorf("triage generate: %w", err)
	}

	verdict, err := TriageJSONParser(resp.Text())
	if err != nil {
		return TriageVerdict{}, fmt.Errorf("triage parse: %w", err)
	}
	return verdict, nil
}

// buildPrompt loads the prompt template (override or embedded),
// renders it as a text/template with TriagePromptData, and appends a
// deterministic Request Context block so the LLM always sees the
// request fields — even when the operator's override has no template
// directives.
func (t *GenkitTriager) buildPrompt(req TriageRequest) (string, error) {
	tmplText, err := t.loadPromptText()
	if err != nil {
		return "", fmt.Errorf("load prompt: %w", err)
	}
	data := triagePromptData(req)
	rendered, err := renderTriageTemplate(tmplText, data)
	if err != nil {
		return "", fmt.Errorf("render prompt: %w", err)
	}
	return appendTriageContext(rendered, data), nil
}

// loadPromptText reads the on-disk override first, falling back to
// the embedded default when the override is missing. A non-NotExist
// error on the override is surfaced so the operator notices a real
// permissions / filesystem problem instead of silently getting the
// default — the same posture as engine.resolvePrompt.
func (t *GenkitTriager) loadPromptText() (string, error) {
	if strings.TrimSpace(t.PromptPath) != "" {
		data, err := os.ReadFile(t.PromptPath)
		if err == nil {
			return string(data), nil
		}
		if !os.IsNotExist(err) {
			return "", fmt.Errorf("read override %s: %w", t.PromptPath, err)
		}
		// Missing override falls through to the embedded default.
	}
	data, err := defaults.FS.ReadFile(embeddedTriagePromptPath)
	if err != nil {
		return "", fmt.Errorf("read embedded default: %w", err)
	}
	return string(data), nil
}

// renderTriageTemplate parses and executes the prompt text as a
// text/template. Uses `missingkey=zero` rather than `missingkey=error`
// because operator-authored overrides may reference fields we have
// not yet added to TriagePromptData — a missing field rendering as
// empty is strictly better than failing the entire triage over a
// template refactor mismatch.
func renderTriageTemplate(tmplText string, data TriagePromptData) (string, error) {
	tmpl, err := template.New("pr-comment").Option("missingkey=zero").Parse(tmplText)
	if err != nil {
		return "", fmt.Errorf("parse: %w", err)
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("execute: %w", err)
	}
	return buf.String(), nil
}

// triagePromptData flattens a TriageRequest into the template-facing
// TriagePromptData view. Extracted so the conversion from
// protocol.Article (rich, header-laden) to TriagePromptArticle
// (prompt-friendly) is a single, testable step.
func triagePromptData(req TriageRequest) TriagePromptData {
	articles := make([]TriagePromptArticle, 0, len(req.Articles))
	for _, a := range req.Articles {
		articles = append(articles, TriagePromptArticle{
			Stage:   string(a.Stage),
			Subject: a.Subject,
			From:    a.From,
			Body:    a.Body,
		})
	}
	return TriagePromptData{
		RunID:         req.RunID,
		TicketID:      req.TicketID,
		PRNumber:      req.PRNumber,
		CommentAuthor: req.CommentAuthor,
		CommentBody:   req.CommentBody,
		CommentPath:   req.CommentPath,
		CommentLine:   req.CommentLine,
		Branch:        req.Branch,
		Articles:      articles,
	}
}

// appendTriageContext writes a deterministic "Request Context" block
// to the end of the rendered prompt. Having a canonical context block
// in the Go code (not the prompt file) means an operator override
// that forgets to include `{{.CommentBody}}` does not leave the LLM
// guessing about what to triage.
//
// Anchor handling mirrors DeferTriager's title logic: a whitespace-
// only CommentPath is treated as no anchor, and a zero CommentLine
// drops the `:0` suffix so file-level review comments render cleanly.
func appendTriageContext(rendered string, data TriagePromptData) string {
	var sb strings.Builder
	sb.WriteString(strings.TrimRight(rendered, "\n"))
	sb.WriteString("\n\n---\n\n## Request Context\n\n")
	fmt.Fprintf(&sb, "- Run ID: `%s`\n", data.RunID)
	fmt.Fprintf(&sb, "- Ticket ID: `%s`\n", data.TicketID)
	fmt.Fprintf(&sb, "- PR #%d\n", data.PRNumber)
	if strings.TrimSpace(data.Branch) != "" {
		fmt.Fprintf(&sb, "- Branch: `%s`\n", data.Branch)
	}
	if strings.TrimSpace(data.CommentAuthor) != "" {
		fmt.Fprintf(&sb, "- Comment author: `%s`\n", data.CommentAuthor)
	}
	commentPath := strings.TrimSpace(data.CommentPath)
	switch {
	case commentPath != "" && data.CommentLine > 0:
		fmt.Fprintf(&sb, "- Anchor: `%s:%d`\n", commentPath, data.CommentLine)
	case commentPath != "":
		fmt.Fprintf(&sb, "- Anchor: `%s`\n", commentPath)
	}

	sb.WriteString("\n### Comment body\n\n")
	if strings.TrimSpace(data.CommentBody) == "" {
		sb.WriteString("_(no body)_\n")
	} else {
		// Fence the body so the LLM can distinguish it from the
		// surrounding instructions. Escape any embedded triple-
		// backticks by switching to a ~~~ fence — this mirrors the
		// defensive fencing used elsewhere in the knowledge pipeline.
		fence := "```"
		if strings.Contains(data.CommentBody, "```") {
			fence = "~~~"
		}
		sb.WriteString(fence + "\n")
		sb.WriteString(strings.TrimRight(data.CommentBody, "\n"))
		sb.WriteString("\n" + fence + "\n")
	}

	if len(data.Articles) > 0 {
		sb.WriteString("\n### Pipeline articles\n\n")
		sb.WriteString("The most recent successful output per stage, newest-first by stage recency.\n\n")
		for _, a := range data.Articles {
			fmt.Fprintf(&sb, "#### %s — %s\n\n", strings.ToUpper(a.Stage), a.Subject)
			if strings.TrimSpace(a.From) != "" {
				fmt.Fprintf(&sb, "_From: %s_\n\n", a.From)
			}
			sb.WriteString(strings.TrimRight(a.Body, "\n"))
			sb.WriteString("\n\n")
		}
	}
	return sb.String()
}

// embeddedBatchTriagePromptPath is the path inside defaults.FS that
// holds the multi-comment batch triage prompt used by GenkitTriager
// .TriageBatch when no on-disk override is configured. Pinned as a
// constant so the embed wiring is a one-liner at the call site and
// changes to the embed layout surface at compile time, mirroring the
// single-comment embeddedTriagePromptPath above.
const embeddedBatchTriagePromptPath = "prompts/pr-comment-batch.md"

// batchPromptOverrideName is the on-disk override filename the batch
// triager looks for in the same `.honeycomb/prompts/` directory as
// the single-comment override. Storing the name in a constant means
// the override discovery is consistent across instances and any
// future docs / migration tooling can reference it without grepping
// path-builder code.
const batchPromptOverrideName = "pr-comment-batch.md"

// triageBatch is the error-returning core of TriageBatch. Separated
// out so the public TriageBatch can layer the fallback delegation /
// event emission as a pure error-handling shell — all the real work
// (prompt build, LLM generate, parse, count check) lives here and is
// straightforward to unit-test. The second return value is a short
// machine-readable reason string the public wrapper passes to the
// EventTriagerFallback observer event so the Events Log can
// distinguish parse failures from upstream 5xx without grepping the
// truncated error string.
//
// The third return value is the raw model stdout, populated only on
// "parse error" / "count mismatch" — the failure modes where the
// underlying error string ("triage batch parse: …") doesn't tell
// the operator what the model actually emitted. Empty on every
// other path (success, config errors, prompt errors, upstream 5xx)
// so the caller's truncation step does no work on success.
func (t *GenkitTriager) triageBatch(ctx context.Context, reqs []TriageRequest) ([]TriageVerdict, string, string, error) {
	if t.Genkit == nil {
		return nil, "config error", "", errors.New("triage batch: genkit instance is nil")
	}
	if strings.TrimSpace(t.Model) == "" {
		return nil, "config error", "", errors.New("triage batch: model is empty")
	}

	prompt, err := t.buildBatchPrompt(reqs)
	if err != nil {
		return nil, "prompt error", "", err
	}

	timeout := t.Timeout
	if timeout <= 0 {
		timeout = defaultTriageTimeout
	}
	genCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Use WithPromptFn for percent-sign safety — the prompt body can
	// contain quoted JSON whose `%` sequences would otherwise be
	// interpreted by fmt.Sprintf. Mirrors the single-comment Triage
	// path.
	resp, err := genkit.Generate(genCtx, t.Genkit,
		ai.WithPromptFn(func(_ context.Context, _ any) (string, error) {
			return prompt, nil
		}),
		ai.WithModelName(t.Model),
	)
	if err != nil {
		return nil, "llm error", "", fmt.Errorf("triage batch generate: %w", err)
	}

	raw := resp.Text()
	verdicts, err := BatchTriageJSONParser(raw)
	if err != nil {
		return nil, "parse error", raw, fmt.Errorf("triage batch parse: %w", err)
	}
	if len(verdicts) != len(reqs) {
		return nil, "count mismatch", raw, fmt.Errorf("triage batch: expected %d verdicts, got %d", len(reqs), len(verdicts))
	}
	return verdicts, "", "", nil
}

// buildBatchPrompt loads the batch-triage prompt template (override
// or embedded), renders it as a text/template with
// BatchTriagePromptData, and appends a deterministic Request Context
// block that enumerates every comment with its anchor / author /
// body. Articles are emitted ONCE at the top because every request
// in a batch belongs to the same (run, PR) pair, so repeating them
// per comment would burn context window for no informational gain.
func (t *GenkitTriager) buildBatchPrompt(reqs []TriageRequest) (string, error) {
	tmplText, err := t.loadBatchPromptText()
	if err != nil {
		return "", fmt.Errorf("load batch prompt: %w", err)
	}
	data := batchTriagePromptData(reqs)
	rendered, err := renderBatchTriageTemplate(tmplText, data)
	if err != nil {
		return "", fmt.Errorf("render batch prompt: %w", err)
	}
	return appendBatchTriageContext(rendered, data), nil
}

// loadBatchPromptText reads the on-disk batch override first, falling
// back to the embedded default when the override is missing. A
// non-NotExist error on the override is surfaced so the operator
// notices a real permissions / filesystem problem instead of silently
// getting the default — same posture as loadPromptText for the
// single-comment path.
//
// The override path is derived from PromptPath by replacing the
// filename component: an operator pointing PromptPath at
// `<repo_root>/.honeycomb/prompts/pr-comment.md` automatically gets
// the batch override loaded from `pr-comment-batch.md` in the same
// directory, so wiring the new prompt is a drop-in operation.
func (t *GenkitTriager) loadBatchPromptText() (string, error) {
	if override := t.batchPromptOverridePath(); override != "" {
		data, err := os.ReadFile(override)
		if err == nil {
			return string(data), nil
		}
		if !os.IsNotExist(err) {
			return "", fmt.Errorf("read batch override %s: %w", override, err)
		}
		// Missing override falls through to the embedded default.
	}
	data, err := defaults.FS.ReadFile(embeddedBatchTriagePromptPath)
	if err != nil {
		return "", fmt.Errorf("read embedded batch default: %w", err)
	}
	return string(data), nil
}

// batchPromptOverridePath returns the override path for the batch
// prompt, or "" when no override is configured. Derives the path from
// PromptPath by swapping the filename so operators get a consistent
// override directory without an additional config knob.
func (t *GenkitTriager) batchPromptOverridePath() string {
	if strings.TrimSpace(t.PromptPath) == "" {
		return ""
	}
	dir := filepath.Dir(t.PromptPath)
	return filepath.Join(dir, batchPromptOverrideName)
}

// BatchTriagePromptData is the struct handed to text/template when
// rendering the multi-comment batch prompt. Like TriagePromptData
// it's exposed so operator overrides can reference fields via
// `{{.FieldName}}`; the built-in batch prompt does not, but the data
// is also appended verbatim as a deterministic Request Context block
// so the LLM always sees every comment regardless of whether the
// operator's template embeds the variables itself.
type BatchTriagePromptData struct {
	RunID    string
	TicketID string
	PRNumber int
	Branch   string
	// Articles carries the run's most recent successful stage outputs
	// — emitted once at the top of the prompt because every comment in
	// a batch belongs to the same (run, PR), so the articles are
	// identical across requests.
	Articles []TriagePromptArticle
	// Comments enumerates the per-comment fields the LLM needs to
	// classify each entry. Order matches the input request slice; the
	// batch prompt requires the model to emit verdicts in this same
	// order so the agent can pair them up by index.
	Comments []BatchTriagePromptComment
}

// BatchTriagePromptComment is the per-comment slice of a batch
// request. Mirrors the single-comment fields on TriagePromptData but
// without the run-scoped metadata that lives on the parent struct.
type BatchTriagePromptComment struct {
	// Index is the 1-based position of this comment in the batch.
	// Used in the prompt headings ("Comment 1 of 3:") so the LLM has
	// an unambiguous handle to reference when ordering its verdicts.
	Index         int
	CommentAuthor string
	CommentBody   string
	CommentPath   string
	CommentLine   int
}

// batchTriagePromptData flattens a slice of TriageRequest into the
// template-facing BatchTriagePromptData view. Pulls run-scoped
// metadata (RunID, TicketID, PRNumber, Branch, Articles) from the
// first request — every request in a batch shares these by
// construction (the agent buffers per (run, PR)), so picking the head
// is canonical rather than arbitrary.
func batchTriagePromptData(reqs []TriageRequest) BatchTriagePromptData {
	if len(reqs) == 0 {
		return BatchTriagePromptData{}
	}
	head := reqs[0]
	articles := make([]TriagePromptArticle, 0, len(head.Articles))
	for _, a := range head.Articles {
		articles = append(articles, TriagePromptArticle{
			Stage:   string(a.Stage),
			Subject: a.Subject,
			From:    a.From,
			Body:    a.Body,
		})
	}
	comments := make([]BatchTriagePromptComment, 0, len(reqs))
	for i, req := range reqs {
		comments = append(comments, BatchTriagePromptComment{
			Index:         i + 1,
			CommentAuthor: req.CommentAuthor,
			CommentBody:   req.CommentBody,
			CommentPath:   req.CommentPath,
			CommentLine:   req.CommentLine,
		})
	}
	return BatchTriagePromptData{
		RunID:    head.RunID,
		TicketID: head.TicketID,
		PRNumber: head.PRNumber,
		Branch:   head.Branch,
		Articles: articles,
		Comments: comments,
	}
}

// renderBatchTriageTemplate parses and executes the batch prompt text
// as a text/template. Mirrors renderTriageTemplate's `missingkey=zero`
// posture so an operator override referencing fields we have not yet
// added doesn't fail the entire batch over a template refactor
// mismatch.
func renderBatchTriageTemplate(tmplText string, data BatchTriagePromptData) (string, error) {
	tmpl, err := template.New("pr-comment-batch").Option("missingkey=zero").Parse(tmplText)
	if err != nil {
		return "", fmt.Errorf("parse: %w", err)
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("execute: %w", err)
	}
	return buf.String(), nil
}

// appendBatchTriageContext writes a deterministic Request Context
// block to the end of the rendered batch prompt. Articles render
// once at the top of the block; the comments enumerate beneath with
// per-comment headings so the LLM has an unambiguous numbering to
// reference when emitting verdicts in input order.
func appendBatchTriageContext(rendered string, data BatchTriagePromptData) string {
	var sb strings.Builder
	sb.WriteString(strings.TrimRight(rendered, "\n"))
	sb.WriteString("\n\n---\n\n## Request Context\n\n")
	fmt.Fprintf(&sb, "- Run ID: `%s`\n", data.RunID)
	fmt.Fprintf(&sb, "- Ticket ID: `%s`\n", data.TicketID)
	fmt.Fprintf(&sb, "- PR #%d\n", data.PRNumber)
	if strings.TrimSpace(data.Branch) != "" {
		fmt.Fprintf(&sb, "- Branch: `%s`\n", data.Branch)
	}
	fmt.Fprintf(&sb, "- Comment count: %d\n", len(data.Comments))

	if len(data.Articles) > 0 {
		sb.WriteString("\n### Pipeline articles\n\n")
		sb.WriteString("The most recent successful output per stage, newest-first by stage recency. Shared across every comment in this batch.\n\n")
		for _, a := range data.Articles {
			fmt.Fprintf(&sb, "#### %s — %s\n\n", strings.ToUpper(a.Stage), a.Subject)
			if strings.TrimSpace(a.From) != "" {
				fmt.Fprintf(&sb, "_From: %s_\n\n", a.From)
			}
			sb.WriteString(strings.TrimRight(a.Body, "\n"))
			sb.WriteString("\n\n")
		}
	}

	sb.WriteString("\n### Comments\n\n")
	sb.WriteString("Verdicts MUST be emitted in this order, one per comment.\n\n")
	for _, c := range data.Comments {
		fmt.Fprintf(&sb, "#### Comment %d of %d\n\n", c.Index, len(data.Comments))
		if strings.TrimSpace(c.CommentAuthor) != "" {
			fmt.Fprintf(&sb, "- Author: `%s`\n", c.CommentAuthor)
		}
		commentPath := strings.TrimSpace(c.CommentPath)
		switch {
		case commentPath != "" && c.CommentLine > 0:
			fmt.Fprintf(&sb, "- Anchor: `%s:%d`\n", commentPath, c.CommentLine)
		case commentPath != "":
			fmt.Fprintf(&sb, "- Anchor: `%s`\n", commentPath)
		}
		sb.WriteString("\n##### Body\n\n")
		if strings.TrimSpace(c.CommentBody) == "" {
			sb.WriteString("_(no body)_\n\n")
			continue
		}
		fence := "```"
		if strings.Contains(c.CommentBody, "```") {
			fence = "~~~"
		}
		sb.WriteString(fence + "\n")
		sb.WriteString(strings.TrimRight(c.CommentBody, "\n"))
		sb.WriteString("\n" + fence + "\n\n")
	}
	return sb.String()
}

// BatchTriageJSONParser extracts a slice of TriageVerdict from the
// JSON output of an LLM configured with the batch triage prompt.
// Exposed alongside TriageJSONParser so any LLM-backed Triager
// implementation can reuse the parse / validate path without
// duplicating the JSON handling.
//
// Accepts a raw LLM response string — leading/trailing whitespace,
// one optional set of ```json fences, and trailing commentary are
// stripped before parsing. The contract on the wire is a single
// JSON object with a `verdicts` array whose entries match the same
// shape TriageJSONParser accepts. Each verdict is validated with the
// SAME rules as the single-comment parser; one malformed verdict
// rejects the WHOLE batch (the agent's flush helper then defers
// every entry, opening tickets for manual intervention).
func BatchTriageJSONParser(raw string) ([]TriageVerdict, error) {
	text := strings.TrimSpace(raw)
	if text == "" {
		return nil, errors.New("batch triage parse: empty response")
	}

	// Strip one pair of ```json fences if present.
	text = stripJSONFence(text)

	// LLMs sometimes append commentary after the JSON object; keep
	// only through the matching close brace.
	if idx := matchingBraceEnd(text); idx > 0 {
		text = text[:idx]
	}

	var raw2 struct {
		Verdicts []struct {
			Action     string   `json:"action"`
			Reason     string   `json:"reason"`
			ReplyBody  string   `json:"reply_body"`
			FixPrompt  string   `json:"fix_prompt"`
			DeferTitle string   `json:"defer_title"`
			Labels     []string `json:"defer_labels"`
		} `json:"verdicts"`
	}
	if err := json.Unmarshal([]byte(text), &raw2); err != nil {
		return nil, fmt.Errorf("batch triage parse: %w", err)
	}
	if raw2.Verdicts == nil {
		return nil, errors.New("batch triage parse: missing `verdicts` array")
	}

	out := make([]TriageVerdict, 0, len(raw2.Verdicts))
	for i, r := range raw2.Verdicts {
		action := TriageAction(strings.ToUpper(strings.TrimSpace(r.Action)))
		switch action {
		case TriageApply:
			if strings.TrimSpace(r.FixPrompt) == "" {
				return nil, fmt.Errorf("batch triage parse: verdict %d APPLY missing fix_prompt", i)
			}
		case TriageReply:
			if strings.TrimSpace(r.ReplyBody) == "" {
				return nil, fmt.Errorf("batch triage parse: verdict %d REPLY missing reply_body", i)
			}
		case TriageDefer:
			if strings.TrimSpace(r.DeferTitle) == "" {
				return nil, fmt.Errorf("batch triage parse: verdict %d DEFER missing defer_title", i)
			}
			if strings.TrimSpace(r.ReplyBody) == "" {
				return nil, fmt.Errorf("batch triage parse: verdict %d DEFER missing reply_body", i)
			}
		case TriageDrop:
			// DROP carries no required payload — see TriageJSONParser
			// for the rationale. The reason field is optional but
			// recommended.
		default:
			return nil, fmt.Errorf("batch triage parse: verdict %d has unknown action %q", i, r.Action)
		}
		out = append(out, TriageVerdict{
			Action:      action,
			Reason:      strings.TrimSpace(r.Reason),
			ReplyBody:   r.ReplyBody,
			FixPrompt:   r.FixPrompt,
			DeferTitle:  r.DeferTitle,
			DeferLabels: r.Labels,
		})
	}
	return out, nil
}

// guardGenkitTriagerSatisfiesTriager is a compile-time assertion that
// *GenkitTriager satisfies the Triager contract. Catches any future
// signature drift on the interface before the pipeline wiring does.
var _ Triager = (*GenkitTriager)(nil)

// DisableApplyTriager wraps another Triager and coerces APPLY
// verdicts to DEFER. It exists to keep the agent loop idempotent
// while the CodeFixer is a placeholder: the pipeline currently wires
// `placeholderCodeFixRunner`, which returns an error on every
// invocation. An APPLY verdict that reaches the agent's dispatch
// path fails the Fix call, PRCommentsAgent.handleEvent skips the
// "mark processed" step (the documented "retry on the next poller
// tick" contract for transient failures), and the same comment gets
// re-triaged on every tick — a deterministic retry storm that burns
// the triage quota and floods the replier with duplicate attempts.
//
// Clamping at the Triager boundary keeps the invariant simple: the
// agent never dispatches APPLY until a real fixer is wired. When a
// production CodeFixer replaces the placeholder, the wiring can drop
// this wrapper with a one-line edit and APPLY will flow end-to-end.
//
// The clamp is a strict demotion, not a silent drop: the wrapper
// preserves the LLM's reason / reply (when drafted) and constructs a
// DEFER verdict that still opens a follow-up ticket so the feedback
// isn't lost. The resulting verdict is fully valid (title + body non-
// empty) so handleDefer won't error out.
type DisableApplyTriager struct {
	// Inner is the wrapped Triager whose verdicts get clamped. Must
	// be non-nil — a nil Inner would silently drop every comment,
	// which is a harder failure mode than a misconfigured pipeline
	// surface at construction time.
	Inner Triager
	// Reason is the short string appended to the demoted verdict's
	// Reason so operators inspecting the audit log can trace why the
	// agent downgraded an APPLY. Defaults to a canonical explanation
	// when empty; callers can override it to reference a specific
	// config flag or issue number.
	Reason string
	// DefaultReply is the reply body used when the inner Triager's
	// APPLY verdict did not draft a ReplyBody of its own. Must leave
	// DEFER's invariant (non-empty reply body) holding; an empty
	// value here would make the demoted verdict fail the agent's
	// handleDefer validation and retry forever — the exact regression
	// this wrapper exists to prevent. A sensible default is used
	// when the field is empty.
	DefaultReply string
	// DefaultLabels applies to demoted tickets when the inner verdict
	// had no DeferLabels. Nil/empty is fine; the beads client treats
	// "no labels" uniformly.
	DefaultLabels []string
}

const (
	disableApplyDefaultReason = "APPLY demoted to DEFER; automated code-fixer is disabled"
	disableApplyDefaultReply  = "Thanks for the review. The automated code-fixer is not enabled in this deployment, so I'm tracking this as a follow-up rather than attempting to apply it directly."
)

// Triage delegates to Inner via a single-element TriageBatch and
// rewrites any APPLY verdict into an equivalent DEFER. Non-APPLY
// verdicts (REPLY / DEFER) pass through unchanged. An error from Inner
// also passes through so the outer fallback wiring (e.g. GenkitTriager
// → DeferTriager) still runs.
//
// Kept as a concrete-type method (not on the Triager interface) so the
// existing single-comment unit tests stay one-liners; production code
// paths route through TriageBatch instead.
func (d *DisableApplyTriager) Triage(ctx context.Context, req TriageRequest) (TriageVerdict, error) {
	if d.Inner == nil {
		return TriageVerdict{}, errors.New("disable-apply triager: inner is nil")
	}
	verdicts, err := d.Inner.TriageBatch(ctx, []TriageRequest{req})
	if err != nil {
		return TriageVerdict{}, err
	}
	if len(verdicts) != 1 {
		return TriageVerdict{}, fmt.Errorf("disable-apply triager: expected 1 verdict from inner, got %d", len(verdicts))
	}
	return d.demote(ctx, req, verdicts[0]), nil
}

// TriageBatch delegates to Inner.TriageBatch and clamps each APPLY
// verdict to DEFER on the way back out. Iterating after the inner
// batch call (rather than splitting requests apart) preserves the
// inner Triager's single-batch LLM call — the demotion is a pure
// post-processing rewrite per verdict.
func (d *DisableApplyTriager) TriageBatch(ctx context.Context, reqs []TriageRequest) ([]TriageVerdict, error) {
	if d.Inner == nil {
		return nil, errors.New("disable-apply triager: inner is nil")
	}
	verdicts, err := d.Inner.TriageBatch(ctx, reqs)
	if err != nil {
		return nil, err
	}
	if len(verdicts) != len(reqs) {
		return nil, fmt.Errorf("disable-apply triager: inner returned %d verdicts for %d requests", len(verdicts), len(reqs))
	}
	out := make([]TriageVerdict, len(verdicts))
	for i, v := range verdicts {
		out[i] = d.demote(ctx, reqs[i], v)
	}
	return out, nil
}

// demote applies the APPLY → DEFER rewrite for a single verdict + its
// originating request. Pure (no side effects beyond the demotion log
// line) so Triage and TriageBatch produce identical shapes without
// duplicating the rewrite rules.
func (d *DisableApplyTriager) demote(ctx context.Context, req TriageRequest, v TriageVerdict) TriageVerdict {
	if v.Action != TriageApply {
		return v
	}

	reason := strings.TrimSpace(d.Reason)
	if reason == "" {
		reason = disableApplyDefaultReason
	}
	innerReason := strings.TrimSpace(v.Reason)
	if innerReason != "" {
		reason = fmt.Sprintf("%s (original: %s)", reason, innerReason)
	}

	reply := strings.TrimSpace(v.ReplyBody)
	if reply == "" {
		reply = strings.TrimSpace(d.DefaultReply)
	}
	if reply == "" {
		reply = disableApplyDefaultReply
	}

	title := strings.TrimSpace(v.DeferTitle)
	if title == "" {
		title = disableApplyDemoteTitle(req)
	}

	labels := v.DeferLabels
	if len(labels) == 0 {
		labels = d.DefaultLabels
	}

	// Log the demotion at INFO — the operator should know the
	// automated apply path is being short-circuited, but the body of
	// the comment and the drafted fix-prompt stay at DEBUG level
	// (they may contain reviewer-provided snippets the operator
	// hasn't chosen to surface in structured logs). The metadata
	// here is already cleared by the translator's ID/anchor-only
	// shape, so naming the pr_number is safe at INFO.
	hclog.FromContext(ctx).InfoContext(ctx,
		"pr comments: demoting APPLY to DEFER (code-fixer disabled)",
		hclog.KeyRunID, req.RunID,
		hclog.KeyTicketID, req.TicketID,
		"pr_number", req.PRNumber,
		"comment_id", req.CommentID,
	)

	return TriageVerdict{
		Action:      TriageDefer,
		Reason:      reason,
		ReplyBody:   reply,
		DeferTitle:  title,
		DeferLabels: labels,
	}
}

// disableApplyDemoteTitle derives a follow-up ticket title for a
// demoted APPLY when the inner verdict did not supply one. Mirrors
// DeferTriager.Triage's anchor-aware formatting so the operator sees
// a consistent title shape across conservative and demoted paths.
func disableApplyDemoteTitle(req TriageRequest) string {
	commentPath := strings.TrimSpace(req.CommentPath)
	switch {
	case commentPath != "" && req.CommentLine > 0:
		return fmt.Sprintf("Follow up on PR #%d code fix at %s:%d", req.PRNumber, commentPath, req.CommentLine)
	case commentPath != "":
		return fmt.Sprintf("Follow up on PR #%d code fix at %s", req.PRNumber, commentPath)
	default:
		return fmt.Sprintf("Follow up on PR #%d code fix request", req.PRNumber)
	}
}

// guardDisableApplyTriagerSatisfiesTriager pins DisableApplyTriager
// against the Triager contract so a signature drift breaks here
// rather than at wiring time.
var _ Triager = (*DisableApplyTriager)(nil)

// embeddedCLITriagePromptPath is the path inside defaults.FS that
// holds the CLI-specific single-comment triage prompt. The CLI flow
// has no built-in tool-call wrapper, so the embedded prompt leans
// harder on "emit one bare JSON object, no fences, no preamble" than
// the GenkitTriager prompts do — see prompts/pr-comment-cli.md.
const embeddedCLITriagePromptPath = "prompts/pr-comment-cli.md"

// embeddedCLIBatchTriagePromptPath is the CLI-specific multi-comment
// counterpart to embeddedCLITriagePromptPath. Mirrors the
// embeddedBatchTriagePromptPath / embeddedTriagePromptPath pairing
// used by GenkitTriager.
const embeddedCLIBatchTriagePromptPath = "prompts/pr-comment-batch-cli.md"

// cliTriagePromptOverrideName is the on-disk override filename the
// ClaudeCLITriager looks for in the same .honeycomb/prompts/ directory
// the GenkitTriager uses. Storing the name in a constant keeps the
// override discovery rule consistent across triagers and lets future
// docs / migration tooling reference it without grepping path-builder
// code. The override applies to the single-comment path; the batch
// path uses cliBatchTriagePromptOverrideName.
const cliTriagePromptOverrideName = "pr-comment-cli.md"

// cliBatchTriagePromptOverrideName is the batch-prompt override
// filename (see cliTriagePromptOverrideName for the rationale).
const cliBatchTriagePromptOverrideName = "pr-comment-batch-cli.md"

// defaultCLITriageTimeout is used when a ClaudeCLITriager is
// constructed without an explicit Timeout. Larger than the
// GenkitTriager default (defaultTriageTimeout) because the CLI cold-
// starts a subprocess on every call and the operator's real Claude
// account routinely uses a heavier model than the cheap triage models
// operators wire for the Genkit path. Two minutes still bounds the
// failure mode (the agent's flush loop waits on this) without
// truncating a slow but otherwise successful triage.
const defaultCLITriageTimeout = 2 * time.Minute

// claudeCLIStdoutMaxBytes bounds the in-memory capture of the CLI's
// stdout. The verdict parser MUST see the FULL JSON object — not a
// trailing slice — to unmarshal a batch of up to ten verdicts plus
// any leading prose / fences the model may emit before the JSON. A
// truncated head means BatchTriageJSONParser is asked to unmarshal a
// fragment, and the entire batch routes to the fallback despite a
// successful CLI run. 1 MiB leaves generous headroom for the largest
// realistic batch (10 verdicts × a few KiB each, plus prose) while
// still defending against a runaway transcript that would otherwise
// pressure the broker's memory.
const claudeCLIStdoutMaxBytes = 1024 * 1024

// claudeCLIStdoutTailBytes is the trailing slice of captured stdout
// retained for failure diagnostics in error-message format strings.
// Smaller than the capture cap so wrapped errors stay readable in
// logs but big enough to keep a verdict-sized JSON object intact for
// post-mortem analysis.
const claudeCLIStdoutTailBytes = 8 * 1024

// ClaudeCLITriager is a Triager implementation that shells out to the
// `claude` CLI in print mode (`-p`) for each (batched) triage call,
// piping the rendered prompt to the CLI on stdin and parsing stdout
// via TriageJSONParser / BatchTriageJSONParser. Stdin transport (vs
// trailing argv) keeps the triager safe against ARG_MAX on the batch
// path, where the rendered prompt aggregates shared-article bodies
// and every queued comment body — see defaultRunClaudeCLITriager.
//
// Selected by operators who want triage to run under their existing
// Claude Code subscription instead of paying per-token via the
// Anthropic API directly. The flag set deliberately mirrors
// claudeCodeFixRunner so the triager shares the same keychain-OAuth
// auth path: `--dangerously-skip-permissions` is required because the
// daemon runs without a TTY to click through prompts; `--bare` is NOT
// used because it would skip the keychain read and force
// ANTHROPIC_API_KEY auth, which the daemon's environment does not
// carry by default.
//
// Fail-conservative posture mirrors GenkitTriager: any error along the
// way — binary missing, exec failure, parse error, count mismatch —
// resolves to N verdicts produced by the configured Fallback (default
// DeferTriager) rather than bubbling out, so the agent's flush step
// still has something to dispatch. EventTriagerFallback is emitted
// exactly once per failed call with FallbackReason set so operators
// can distinguish exec failures from parse errors without grepping
// WARN logs.
type ClaudeCLITriager struct {
	// Timeout bounds a single CLI invocation. Zero picks
	// defaultCLITriageTimeout so a half-configured triager still
	// behaves.
	Timeout time.Duration
	// PromptPath is the on-disk override path for the single-comment
	// prompt (typically `<repo_root>/.honeycomb/prompts/pr-comment-cli.md`).
	// Empty means "always use the embedded default". A non-empty path
	// that does not exist on disk transparently falls back to the
	// embedded default — same posture as GenkitTriager.PromptPath so
	// operators can add or remove overrides without restarting the
	// pipeline. The batch override is derived by swapping the filename
	// to cliBatchTriagePromptOverrideName so a single config knob
	// covers both paths.
	PromptPath string
	// Fallback is delegated to when the CLI path fails. Nil resolves
	// to a zero-value &DeferTriager{} via the fallback() helper so a
	// misconfigured triager still produces a safe verdict.
	Fallback Triager
	// Emit, when non-nil, is called with an EventTriagerFallback
	// BrokerEvent every time TriageBatch (or Triage) delegates to the
	// configured Fallback. Wired to broker.Broker.Emit at pipeline
	// construction time so observers see fallback events on the same
	// channel as stage and gate events.
	Emit func(BrokerEvent)
}

// guardClaudeCLITriagerSatisfiesTriager pins *ClaudeCLITriager against
// the Triager contract so a future signature drift breaks here rather
// than at the pipeline wiring site.
var _ Triager = (*ClaudeCLITriager)(nil)

// runClaudeCLITriager is the seam tests substitute to avoid spawning
// the real `claude` binary. Production wiring keeps it pointed at
// defaultRunClaudeCLITriager. The function returns the model's stdout
// (the JSON payload) on success, or a wrapped error on any failure
// mode (binary missing, non-zero exit, timeout). stderr is folded
// into the error so operators can see the cause without re-reading
// the transcript.
var runClaudeCLITriager = defaultRunClaudeCLITriager

// defaultRunClaudeCLITriager shells out to the real `claude` binary.
// Probes PATH up-front so a missing deployment prerequisite surfaces
// as a named error rather than the opaque
// `exec: "claude": executable file not found` exec.CommandContext
// would otherwise return — same pattern claudeCodeFixRunner uses for
// the fix path.
//
// The rendered prompt is piped to the CLI on stdin rather than passed
// as a positional argv element. Batch triage prompts include the full
// shared-articles bodies plus every comment body, so on a busy PR the
// rendered string can run to many tens of kilobytes — large enough to
// trip the OS argv-size limit (ARG_MAX) and surface as an opaque exec
// failure that would route every comment to the fallback. Sending on
// stdin matches the transport used by the Claude stage-agent runner
// in cmd/hc/agent.go (`--system-prompt-file` plus `cmd.Stdin`) and is
// effectively unbounded for our purposes.
//
// Stdout is captured into a bounded buffer (capped at
// claudeCLIStdoutMaxBytes) and returned IN FULL on success so the
// verdict parser sees the entire JSON object. An earlier revision
// captured only the trailing slice via TailWriter; that worked for
// the single-comment path (responses fit in a few hundred bytes) but
// truncated the LEADING bytes of a batch JSON whose body could
// exceed 8 KiB on a 10-comment flush, forcing the whole batch into
// the fallback despite a successful CLI run. The bounded buffer
// keeps the runner's memory footprint capped against a runaway
// transcript while still preserving the full payload the parser
// requires.
//
// On a non-zero exit the returned error embeds both stderr AND the
// trailing claudeCLIStdoutTailBytes of stdout so failures whose
// cause was printed to either stream remain diagnosable from logs
// without bloating the wrapped-error string.
func defaultRunClaudeCLITriager(ctx context.Context, prompt string) (string, error) {
	if _, err := exec.LookPath("claude"); err != nil {
		return "", fmt.Errorf("claude binary not on PATH: %w", err)
	}
	cmd := exec.CommandContext(ctx, "claude",
		"-p",
		"--dangerously-skip-permissions",
	)
	cmd.Stdin = strings.NewReader(prompt)
	stdout := newBoundedBuffer(claudeCLIStdoutMaxBytes)
	cmd.Stdout = stdout
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("claude: %w: stderr=%q stdout_tail=%q",
			err,
			strings.TrimSpace(stderr.String()),
			strings.TrimSpace(stdoutTailString(stdout.Bytes(), claudeCLIStdoutTailBytes, stdout.Truncated())),
		)
	}
	return stdout.String(), nil
}

// boundedBuffer is an io.Writer that captures up to max bytes into
// an internal bytes.Buffer. Writes that would push the buffer past
// max are clipped to the remaining capacity and the writer flips its
// truncated flag; subsequent writes succeed silently (returning the
// caller's full byte count) so the os/exec runtime never sees a
// short write. Distinct from TailWriter, which retains only the
// TRAILING slice — the triage path needs the LEADING bytes of stdout
// (the JSON object's opening brace) for parsing, so a head-bounded
// buffer is the correct shape here.
type boundedBuffer struct {
	buf       bytes.Buffer
	max       int
	truncated bool
}

// newBoundedBuffer constructs a boundedBuffer with the given byte
// cap. A non-positive cap panics — a zero-byte capture would defeat
// the entire purpose of capturing stdout, and silently substituting
// a default would mask the bug.
func newBoundedBuffer(max int) *boundedBuffer {
	if max <= 0 {
		panic("broker: newBoundedBuffer requires a positive max")
	}
	return &boundedBuffer{max: max}
}

// Write captures up to max - buf.Len() bytes from p into the
// underlying buffer; any overflow is dropped and the truncated flag
// is flipped. Always returns (len(p), nil) so the os/exec runtime
// doesn't observe a short write — short-write errors from os/exec
// would surface as confusing "io: short write" diagnostics that
// obscure the real (CLI-side) failure mode.
func (b *boundedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	remain := b.max - b.buf.Len()
	switch {
	case remain <= 0:
		b.truncated = true
	case n > remain:
		b.buf.Write(p[:remain])
		b.truncated = true
	default:
		b.buf.Write(p)
	}
	return n, nil
}

// Bytes returns the captured prefix as a byte slice. The returned
// slice aliases the underlying buffer; callers who need to retain
// the bytes past subsequent Writes must copy them.
func (b *boundedBuffer) Bytes() []byte { return b.buf.Bytes() }

// String returns the captured prefix as a string.
func (b *boundedBuffer) String() string { return b.buf.String() }

// Truncated reports whether any bytes were dropped by the cap.
func (b *boundedBuffer) Truncated() bool { return b.truncated }

// stdoutTailString returns the trailing n bytes of out as a string
// for use in wrapped-error format strings. When the underlying
// capture was truncated by the boundedBuffer cap, OR when out itself
// is longer than n, the result is prefixed with "..." so a log
// reader can tell the value is the trailing fragment of a larger
// payload — analogous to TailWriter.String()'s truncation marker.
func stdoutTailString(out []byte, n int, captureTruncated bool) string {
	if len(out) <= n {
		if captureTruncated {
			return "..." + string(out)
		}
		return string(out)
	}
	return "..." + string(out[len(out)-n:])
}

// fallback returns the configured Fallback or a default DeferTriager
// when none is set. Centralised so the nil check is in one place and
// matches GenkitTriager.fallback's posture.
func (t *ClaudeCLITriager) fallback() Triager {
	if t.Fallback != nil {
		return t.Fallback
	}
	return &DeferTriager{}
}

// Triage routes a single TriageRequest through the CLI as a one-element
// batch. Kept as a concrete-type method (not on the Triager interface)
// so direct unit tests stay one-liners; production code paths route
// through TriageBatch instead. On failure delegates to fallback exactly
// like GenkitTriager.Triage so the dispatch path always has a verdict.
func (t *ClaudeCLITriager) Triage(ctx context.Context, req TriageRequest) (TriageVerdict, error) {
	verdict, err := t.triage(ctx, req)
	if err == nil {
		return verdict, nil
	}
	fb := t.fallback()
	fallbackType := fmt.Sprintf("%T", fb)
	hclog.FromContext(ctx).WarnContext(ctx,
		"pr comments: claude-cli triage failed, falling back to configured triager",
		hclog.KeyError, err,
		hclog.KeyRunID, req.RunID,
		hclog.KeyTicketID, req.TicketID,
		"pr_number", req.PRNumber,
		"fallback_triager", fallbackType,
	)
	if t.Emit != nil {
		t.Emit(BrokerEvent{
			Type:           EventTriagerFallback,
			TaskID:         req.RunID,
			RunID:          req.RunID,
			TicketID:       req.TicketID,
			PRNumber:       req.PRNumber,
			FallbackReason: "cli error",
			FallbackError:  truncateFallbackError(err.Error()),
			FallbackType:   fallbackType,
			Timestamp:      time.Now(),
		})
	}
	verdicts, fbErr := fb.TriageBatch(ctx, []TriageRequest{req})
	if fbErr != nil {
		return TriageVerdict{}, fbErr
	}
	if len(verdicts) != 1 {
		return TriageVerdict{}, fmt.Errorf("triage fallback: expected 1 verdict, got %d", len(verdicts))
	}
	return verdicts[0], nil
}

// TriageBatch is the production path the PRCommentsAgent calls. Renders
// the multi-comment CLI prompt covering every entry in reqs, shells out
// to the claude binary, parses the response as a JSON object whose
// `verdicts` array holds one entry per request, and returns them in
// input order.
//
// An empty reqs slice short-circuits to (nil, nil) so callers don't
// have to guard the call site — matches GenkitTriager.TriageBatch's
// posture for the agent's flush helper, which may briefly hold an
// empty slot.
func (t *ClaudeCLITriager) TriageBatch(ctx context.Context, reqs []TriageRequest) ([]TriageVerdict, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	verdicts, reason, rawStdout, err := t.triageBatch(ctx, reqs)
	if err == nil {
		return verdicts, nil
	}
	fb := t.fallback()
	fallbackType := fmt.Sprintf("%T", fb)
	head := reqs[0]
	hclog.FromContext(ctx).WarnContext(ctx,
		"pr comments: claude-cli batch triage failed, falling back to configured triager",
		hclog.KeyError, err,
		hclog.KeyRunID, head.RunID,
		hclog.KeyTicketID, head.TicketID,
		"pr_number", head.PRNumber,
		"batch_size", len(reqs),
		"fallback_reason", reason,
		"fallback_triager", fallbackType,
	)
	if t.Emit != nil {
		t.Emit(BrokerEvent{
			Type:               EventTriagerFallback,
			TaskID:             head.RunID,
			RunID:              head.RunID,
			TicketID:           head.TicketID,
			PRNumber:           head.PRNumber,
			FallbackReason:     reason,
			FallbackError:      truncateFallbackError(err.Error()),
			FallbackType:       fallbackType,
			FallbackStdoutTail: truncateFallbackStdoutTail(rawStdout),
			BatchCount:         len(reqs),
			Timestamp:          time.Now(),
		})
	}
	return fb.TriageBatch(ctx, reqs)
}

// triage is the error-returning core of the single-comment path.
// Loads the CLI prompt template (override or embedded), renders it,
// invokes the CLI, and parses the response. Any error short-circuits
// the wrapper into the fallback delegation.
func (t *ClaudeCLITriager) triage(ctx context.Context, req TriageRequest) (TriageVerdict, error) {
	prompt, err := t.buildPrompt(req)
	if err != nil {
		return TriageVerdict{}, err
	}

	timeout := t.Timeout
	if timeout <= 0 {
		timeout = defaultCLITriageTimeout
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	out, err := runClaudeCLITriager(runCtx, prompt)
	if err != nil {
		return TriageVerdict{}, fmt.Errorf("triage cli: %w", err)
	}
	verdict, err := TriageJSONParser(out)
	if err != nil {
		return TriageVerdict{}, fmt.Errorf("triage cli parse: %w", err)
	}
	return verdict, nil
}

// triageBatch is the error-returning core of the batched CLI path.
// Mirrors GenkitTriager.triageBatch's reason-string contract so the
// public TriageBatch wrapper can layer the fallback delegation as a
// pure error-handling shell. The second return value classifies the
// failure ("prompt error", "cli error", "parse error", "count mismatch")
// for the EventTriagerFallback observer event.
//
// The third return value is the raw `claude` stdout, populated only
// on "parse error" / "count mismatch". Empty on every other path so
// the caller's truncation step does no work on success or on failure
// modes whose error string is already self-describing.
func (t *ClaudeCLITriager) triageBatch(ctx context.Context, reqs []TriageRequest) ([]TriageVerdict, string, string, error) {
	prompt, err := t.buildBatchPrompt(reqs)
	if err != nil {
		return nil, "prompt error", "", err
	}

	timeout := t.Timeout
	if timeout <= 0 {
		timeout = defaultCLITriageTimeout
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	out, err := runClaudeCLITriager(runCtx, prompt)
	if err != nil {
		return nil, "cli error", "", fmt.Errorf("triage cli batch: %w", err)
	}
	verdicts, err := BatchTriageJSONParser(out)
	if err != nil {
		return nil, "parse error", out, fmt.Errorf("triage cli batch parse: %w", err)
	}
	if len(verdicts) != len(reqs) {
		return nil, "count mismatch", out, fmt.Errorf("triage cli batch: expected %d verdicts, got %d", len(reqs), len(verdicts))
	}
	return verdicts, "", "", nil
}

// buildPrompt loads the single-comment CLI prompt template, renders it
// against TriagePromptData, and appends the deterministic Request
// Context block so the model sees the request fields even when the
// operator's override has no template directives. The Request Context
// block is shared with GenkitTriager (appendTriageContext) so the two
// triager flavours produce structurally identical context — only the
// instruction preamble differs.
func (t *ClaudeCLITriager) buildPrompt(req TriageRequest) (string, error) {
	tmplText, err := t.loadPromptText()
	if err != nil {
		return "", fmt.Errorf("load cli prompt: %w", err)
	}
	data := triagePromptData(req)
	rendered, err := renderTriageTemplate(tmplText, data)
	if err != nil {
		return "", fmt.Errorf("render cli prompt: %w", err)
	}
	return appendTriageContext(rendered, data), nil
}

// buildBatchPrompt is the multi-comment counterpart to buildPrompt.
// Reuses appendBatchTriageContext so the per-comment numbering and
// shared-articles block stay identical to the GenkitTriager batch path.
func (t *ClaudeCLITriager) buildBatchPrompt(reqs []TriageRequest) (string, error) {
	tmplText, err := t.loadBatchPromptText()
	if err != nil {
		return "", fmt.Errorf("load cli batch prompt: %w", err)
	}
	data := batchTriagePromptData(reqs)
	rendered, err := renderBatchTriageTemplate(tmplText, data)
	if err != nil {
		return "", fmt.Errorf("render cli batch prompt: %w", err)
	}
	return appendBatchTriageContext(rendered, data), nil
}

// loadPromptText reads the on-disk override first, falling back to the
// embedded CLI default when the override is missing. A non-NotExist
// error on the override is surfaced so the operator notices a real
// permissions / filesystem problem instead of silently getting the
// default — same posture as GenkitTriager.loadPromptText.
//
// PromptPath is interpreted as the single-comment override path; the
// batch override is derived by swapping the filename so operators
// configure one path and get both prompts.
func (t *ClaudeCLITriager) loadPromptText() (string, error) {
	if override := t.cliPromptOverridePath(); override != "" {
		data, err := os.ReadFile(override)
		if err == nil {
			return string(data), nil
		}
		if !os.IsNotExist(err) {
			return "", fmt.Errorf("read cli override %s: %w", override, err)
		}
	}
	data, err := defaults.FS.ReadFile(embeddedCLITriagePromptPath)
	if err != nil {
		return "", fmt.Errorf("read embedded cli default: %w", err)
	}
	return string(data), nil
}

// loadBatchPromptText reads the on-disk batch override first, falling
// back to the embedded CLI batch default when the override is missing.
// Mirrors loadPromptText for the batch path.
func (t *ClaudeCLITriager) loadBatchPromptText() (string, error) {
	if override := t.cliBatchPromptOverridePath(); override != "" {
		data, err := os.ReadFile(override)
		if err == nil {
			return string(data), nil
		}
		if !os.IsNotExist(err) {
			return "", fmt.Errorf("read cli batch override %s: %w", override, err)
		}
	}
	data, err := defaults.FS.ReadFile(embeddedCLIBatchTriagePromptPath)
	if err != nil {
		return "", fmt.Errorf("read embedded cli batch default: %w", err)
	}
	return string(data), nil
}

// cliPromptOverridePath returns the on-disk override path for the
// single-comment CLI prompt, or "" when no override is configured.
// Derives the path from PromptPath by swapping the filename so an
// operator pointing PromptPath at the GenkitTriager prompt directory
// (or anywhere else) gets the CLI override resolved consistently.
func (t *ClaudeCLITriager) cliPromptOverridePath() string {
	if strings.TrimSpace(t.PromptPath) == "" {
		return ""
	}
	dir := filepath.Dir(t.PromptPath)
	return filepath.Join(dir, cliTriagePromptOverrideName)
}

// cliBatchPromptOverridePath is the batch counterpart to
// cliPromptOverridePath.
func (t *ClaudeCLITriager) cliBatchPromptOverridePath() string {
	if strings.TrimSpace(t.PromptPath) == "" {
		return ""
	}
	dir := filepath.Dir(t.PromptPath)
	return filepath.Join(dir, cliBatchTriagePromptOverrideName)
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
