package protocol

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// Stage represents a pipeline stage.
type Stage string

const (
	StageRefine    Stage = "refine"
	StageAnalyze   Stage = "analyze"
	StageImplement Stage = "implement"
	StageReview    Stage = "review"
	StageCompound  Stage = "compound"
	// StageControl is the sentinel stage carried on daemon-control
	// articles (currently just RUN_REQUEST). It is NOT a pipeline stage
	// in the engine's DAG sense — control articles never feed a worker
	// agent — but FormatArticle/ParseArticle both require a Stage
	// header, so the control plane uses this dedicated value rather
	// than overloading a real pipeline stage. The ControlPoller filters
	// on Stage == StageControl + Status == StatusSubmitted to pick up
	// new run requests and ignores everything else.
	StageControl Stage = "control"
)

// validStages maps stage strings to their typed constant for validation.
var validStages = map[string]Stage{
	string(StageRefine):    StageRefine,
	string(StageAnalyze):   StageAnalyze,
	string(StageImplement): StageImplement,
	string(StageReview):    StageReview,
	string(StageCompound):  StageCompound,
	string(StageControl):   StageControl,
}

// StageKind classifies a pipeline stage by how the broker drives it. Two
// kinds are defined today:
//
//   - StageKindAgent (default) — the stage launches an agent process via the
//     stage's runner / prompt / command. This is the historical behaviour and
//     is what every stage in pipelines authored before the kind field existed
//     resolves to.
//   - StageKindObservation — the stage launches no process. The broker holds
//     the task in its in-flight state for the stage and advances when a
//     specific BrokerEvent fires (e.g. EventPROpened, EventPRMerged). The
//     broker treats observation stages as "wait for the substrate to report
//     this lifecycle moment", not "do work" — so they have no runner, prompt,
//     gate, or worktree of their own. This is the kind used by the post-merge
//     PR-lifecycle stages (pr_open, pr_review, pr_fix, pr_merge, pr_cleanup).
//
// The zero value is StageKindAgent on purpose: omitting `kind = "..."` in
// pipeline.toml must keep historical pipelines unchanged.
type StageKind string

const (
	// StageKindAgent is the default and matches every stage authored before
	// the kind field existed. The broker dispatches an agent process for
	// these stages.
	StageKindAgent StageKind = "agent"
	// StageKindObservation marks a stage that launches no process and is
	// satisfied by a BrokerEvent (PR lifecycle, run completion, etc.).
	StageKindObservation StageKind = "observation"
)

// validStageKinds maps the canonical lower-case spelling of each StageKind
// to its typed value. Keys mirror the constants verbatim so consumers can
// reuse this table for both validation and parsing.
var validStageKinds = map[string]StageKind{
	string(StageKindAgent):       StageKindAgent,
	string(StageKindObservation): StageKindObservation,
}

// ParseStageKind returns the typed StageKind for s. Empty (or whitespace-only)
// input resolves to StageKindAgent (the historical default) so pipelines
// authored before the kind field existed keep working without a TOML change.
// Unknown values return an error so a typo like `kind = "observe"` surfaces
// at parse time rather than being silently dropped.
func ParseStageKind(s string) (StageKind, error) {
	trimmed := strings.ToLower(strings.TrimSpace(s))
	if trimmed == "" {
		return StageKindAgent, nil
	}
	k, ok := validStageKinds[trimmed]
	if !ok {
		return "", fmt.Errorf("invalid stage kind %q: must be one of agent, observation, or omitted", s)
	}
	return k, nil
}

// IsObservation reports whether the kind is StageKindObservation. Helper for
// the broker's dispatch path which treats observation stages specially.
func (k StageKind) IsObservation() bool {
	return k == StageKindObservation
}

// Status represents the lifecycle state of a task or stage article.
type Status string

const (
	StatusComplete  Status = "complete"
	StatusFailed    Status = "failed"
	StatusAssigned  Status = "assigned"
	StatusSubmitted Status = "submitted"
)

// NNTP custom header names.
const (
	HeaderStage          = "X-Honeycomb-Stage"
	HeaderRun            = "X-Honeycomb-Run"
	HeaderTicket         = "X-Honeycomb-Ticket"
	HeaderStatus         = "X-Honeycomb-Status"
	HeaderParent         = "X-Honeycomb-Parent"
	HeaderRepo           = "X-Honeycomb-Repo"
	HeaderGateCategories = "X-Honeycomb-Gate-Categories"
)

const HeaderPrompt = "X-Honeycomb-Prompt"
const HeaderResultID = "X-Honeycomb-Result-ID"
const HeaderRunner = "X-Honeycomb-Runner"
const HeaderModel = "X-Honeycomb-Model"
const HeaderBranch = "X-Honeycomb-Branch"
const HeaderFeedback = "X-Honeycomb-Feedback"
const HeaderEndpoint = "X-Honeycomb-Endpoint"
const HeaderVerbose = "X-Honeycomb-Verbose"

// HeaderKnowledgeType tags a compound-knowledge article with one of the
// KnowledgeType* values. The compound stage emits this header so the
// broker's knowledge fetcher can filter recent articles by type without
// having to parse the body. Articles that predate the header still carry
// the classification in their Subject (e.g. "Pattern: ..."); callers that
// care about backward compatibility should fall back to the subject prefix.
const HeaderKnowledgeType = "X-Honeycomb-Knowledge-Type"

// Canonical values for HeaderKnowledgeType. Kept as strings (not a typed
// alias) because the compound prompt emits them verbatim and downstream
// filters compare case-insensitively.
const (
	KnowledgeTypePattern            = "Pattern"
	KnowledgeTypeTrap               = "Trap"
	KnowledgeTypeArchitecturalTruth = "ArchitecturalTruth"
)

// MessageIDDomain is the domain used for locally-generated NNTP Message-IDs.
const MessageIDDomain = "honeycomb.local"

// Article represents a parsed NNTP article with honeycomb routing headers.
type Article struct {
	// Standard headers
	From       string
	Newsgroups string
	Subject    string
	MessageID  string
	Date       string

	// Custom headers
	Stage      Stage
	RunID      string
	TicketID   string
	Status     Status
	Parent     string // may be empty (first stage in a run)
	Repo       string
	Categories []string // gate rejection categories (gate result articles only)
	Prompt     string   // prompt file path (assignment articles only)
	ResultID   string   // pre-generated message-ID for the result article (assignment articles only)
	Runner     string   // runner name (assignment articles only)
	Model      string   // model name override (assignment and result articles)
	Endpoint   string   // API endpoint for openai-compatible runners (assignment articles only)
	Branch     string   // worktree branch for the run, when applicable
	Feedback   string   // message-ID of feedback article (backward routing only)
	Verbose    bool     // optionally persist full agent stdout/stderr as a separate article (assignment articles only)

	// KnowledgeType classifies compound-knowledge articles as
	// Pattern / Trap / ArchitecturalTruth so downstream filters (e.g. the
	// broker's knowledge fetcher) can select articles by type without
	// parsing the body. Optional and only emitted when non-empty.
	KnowledgeType string

	// ControlKind classifies daemon-control articles (Stage == StageControl)
	// so the ControlPoller can dispatch without parsing the body. Only
	// "run_request" is defined today; the field stays empty on every
	// non-control article so existing producers/consumers are unaffected.
	ControlKind string

	// Standard RFC 5322 threading headers. Optional; emitted only when set.
	// Threading via these headers gives NNTP readers (and any downstream
	// federation) a conventional parent chain alongside the honeycomb-
	// specific X-Honeycomb-Parent — which is what the engine reads for
	// routing but not what stock readers know to thread against.
	InReplyTo  string // RFC 5322 "In-Reply-To" — typically immediate parent Message-ID
	References string // RFC 5322 "References" — space-separated ancestry Message-IDs

	// Body is the markdown content.
	Body string
}

// Verdict scans the article body for a VERDICT line and returns "PASS",
// "FAIL", or "" (empty, no verdict found). Only lines starting with
// "VERDICT:" (case-insensitive, after trimming) are recognized.
// Recognizes PASS/PASSED/APPROVED as passing and FAIL/FAILED/REJECT/REJECTED
// as failing. An explicit failure anywhere trumps any pass. Unknown verdict
// words and empty verdict values are treated as failures. No verdict line
// at all returns "".
func (a Article) Verdict() string {
	lines := strings.Split(a.Body, "\n")
	foundPass := false
	for _, line := range lines {
		upper := strings.ToUpper(strings.TrimSpace(line))

		if !strings.HasPrefix(upper, "VERDICT:") {
			continue
		}

		verdictPart := strings.TrimSpace(upper[len("VERDICT:"):])
		if verdictPart == "" {
			return "FAIL"
		}

		verdict := strings.Fields(verdictPart)[0]
		switch verdict {
		case "PASS", "PASSED", "APPROVED":
			foundPass = true
		case "FAIL", "FAILED", "REJECT", "REJECTED":
			return "FAIL"
		default:
			return "FAIL"
		}
	}

	if foundPass {
		return "PASS"
	}
	return ""
}

// ParseCategoriesFromBody scans a gate-result article body for a
// "CATEGORIES:" line and returns the comma-separated category tokens.
//
// This is the wire-format counterpart to X-Honeycomb-Gate-Categories:
// gate prompts (e.g. internal/defaults/prompts/review-gate.md) instruct
// the model to emit a `CATEGORIES: a, b, c` line on FAIL. Article
// producers call this helper on the body they are about to post and
// attach the result to Article.Categories so the broker's routing
// evaluator can match `gate_category:` rules.
//
// Matching is case-insensitive on the line prefix. Tokens are
// whitespace-trimmed and lowercased (matching the prompt vocabulary
// in review-gate.md). Empty tokens are skipped. Only the first
// CATEGORIES line in the body is honoured — downstream consumers
// use a single header, and a body with conflicting lines is a prompt
// bug rather than a routing concern. Returns nil when no line is
// present or the line has no non-empty tokens.
func ParseCategoriesFromBody(body string) []string {
	for line := range strings.SplitSeq(body, "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(strings.ToUpper(trimmed), "CATEGORIES:") {
			continue
		}
		rest := strings.TrimSpace(trimmed[len("CATEGORIES:"):])
		if rest == "" {
			return nil
		}
		var out []string
		for tok := range strings.SplitSeq(rest, ",") {
			tok = strings.ToLower(strings.TrimSpace(tok))
			if tok != "" {
				out = append(out, tok)
			}
		}
		if len(out) == 0 {
			return nil
		}
		return out
	}
	return nil
}

// ParseKnowledgeTypeFromBody scans a compound-stage article body for a
// "KNOWLEDGE_TYPE:" line and returns the canonical knowledge type
// (Pattern / Trap / ArchitecturalTruth) when present, or "" otherwise.
//
// This is the wire-format counterpart to X-Honeycomb-Knowledge-Type:
// compound prompts (internal/defaults/prompts/compound.md and
// .honeycomb/prompts/compound.md) instruct the model to emit a
// `KNOWLEDGE_TYPE: <type>` line at the top of each knowledge article.
// Article producers call this helper on the body they are about to post
// and attach the result to Article.KnowledgeType so FormatArticle writes
// the X-Honeycomb-Knowledge-Type header. Downstream, the broker's
// knowledge fetcher uses that header (via XHDR) to filter recent
// articles by type without parsing bodies.
//
// Matching is case-insensitive on the line prefix AND on the value:
// "Pattern", "PATTERN", and "pattern" all map to the canonical
// KnowledgeTypePattern string. Unknown values are rejected (return "")
// rather than passed through; an article that can't be classified
// should not carry a misleading header. Only the first KNOWLEDGE_TYPE
// line in the body is honoured — a compound output containing several
// knowledge articles headers the NNTP post with the first article's
// type (best-effort classification for XHDR filtering; consumers that
// need exact per-article types parse the body).
func ParseKnowledgeTypeFromBody(body string) string {
	for line := range strings.SplitSeq(body, "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(strings.ToUpper(trimmed), "KNOWLEDGE_TYPE:") {
			continue
		}
		rest := strings.TrimSpace(trimmed[len("KNOWLEDGE_TYPE:"):])
		if rest == "" {
			return ""
		}
		// Canonicalize to the exact KnowledgeType* constant spelling so
		// the emitted header value is always one of the three documented
		// tokens regardless of how the model capitalised it.
		switch strings.ToLower(rest) {
		case strings.ToLower(KnowledgeTypePattern):
			return KnowledgeTypePattern
		case strings.ToLower(KnowledgeTypeTrap):
			return KnowledgeTypeTrap
		case strings.ToLower(KnowledgeTypeArchitecturalTruth):
			return KnowledgeTypeArchitecturalTruth
		default:
			return ""
		}
	}
	return ""
}

// Newsgroup returns the newsgroup name for a repo and pipeline stage.
func Newsgroup(repo string, stage Stage) string {
	return fmt.Sprintf("honeycomb.%s.pipeline.%s", repo, stage)
}

// VerboseNewsgroup returns the newsgroup name for a repo and pipeline stage verbose output.
func VerboseNewsgroup(repo string, stage Stage) string {
	return fmt.Sprintf("honeycomb.%s.pipeline.verbose.%s", repo, stage)
}

// KnowledgeNewsgroup returns the knowledge newsgroup name for a repo.
func KnowledgeNewsgroup(repo string) string {
	return fmt.Sprintf("honeycomb.%s.knowledge", repo)
}

// ControlNewsgroup returns the daemon-control newsgroup for a repo.
// The daemon's ControlPoller watches this group for submitted RUN_REQUEST
// articles posted by thin-client `hc run` invocations. Kept at the same
// namespace level as pipeline groups so the hive-peering model (if any)
// can choose to federate or skip control traffic explicitly without
// name-pattern guesswork.
func ControlNewsgroup(repo string) string {
	return fmt.Sprintf("honeycomb.%s.control", repo)
}

// HeaderControlKind classifies daemon-control articles so the
// ControlPoller can dispatch on shape without parsing the body.
// Currently only one kind is defined ("run_request"); kept as a header
// rather than overloading Subject so body-only consumers (e.g. the TUI)
// can still filter cheaply via XHDR.
const HeaderControlKind = "X-Honeycomb-Control-Kind"

// ControlKindRunRequest is the only control-article kind defined so
// far. It carries a ticket id in the body and is posted by
// `hc run <ticket>` when running as a daemon client.
const ControlKindRunRequest = "run_request"

// NewMessageID generates a unique NNTP Message-ID.
func NewMessageID() string {
	return fmt.Sprintf("<%s@%s>", uuid.NewString(), MessageIDDomain)
}

// sanitize strips CR and LF characters to prevent protocol injection.
func sanitize(s string) string {
	s = strings.ReplaceAll(s, "\r", "")
	s = strings.ReplaceAll(s, "\n", "")
	return s
}
