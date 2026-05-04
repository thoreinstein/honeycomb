package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	hclog "github.com/theappiary/honeycomb/internal/log"

	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/coordinator"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/worktree"
)

// ErrBrokerAlreadyRun is returned from Broker.Run when the caller
// attempts to start a second event loop on the same Broker instance.
// The Broker's shutdown fence (doneCh) is allocated once per instance
// and closed on Run exit so late emit() senders unblock deterministically
// rather than leaking; that design intentionally makes Run single-use.
// Callers that want to run another pipeline must construct a fresh
// Broker via NewBroker.
var ErrBrokerAlreadyRun = errors.New("broker: Run may only be called once per Broker instance")

// ErrAlreadyInCohort is returned when an adoption call (AdoptRun or
// AdoptRunByID) targets a RunID that is already registered in the
// in-memory task cohort. Callers use errors.Is to distinguish a
// duplicate-adoption collision from genuine I/O or validation failures
// without depending on the exact wording of the wrapped message.
var ErrAlreadyInCohort = errors.New("run is already in active cohort")

// NNTPPoster posts articles to the NNTP substrate.
// Returns the message-ID on success.
type NNTPPoster interface {
	Post(ctx context.Context, article string) (string, error)
}

// NNTPFetcher retrieves articles from the NNTP substrate.
type NNTPFetcher interface {
	Fetch(ctx context.Context, messageID string) (protocol.Article, error)

	// FetchRecentKnowledge reads up to `limit` recent articles from the
	// repo's compound-knowledge newsgroup (honeycomb.<repo>.knowledge)
	// in reverse-chronological order (newest first).
	//
	// typeFilters optionally narrows results to a union of knowledge
	// types (protocol.KnowledgeTypePattern / Trap / ArchitecturalTruth).
	// Nil or empty returns all types. A non-empty slice returns any
	// article whose classification matches ANY of the listed types.
	// Matching is case-insensitive; articles that predate the
	// X-Honeycomb-Knowledge-Type header are classified by their
	// Subject-line prefix (e.g. "Pattern: ...").
	//
	// Returns a nil slice and nil error when the newsgroup is absent or
	// empty — the fetcher is advisory, not required, so pipelines should
	// degrade gracefully when the knowledge base has not been seeded yet.
	FetchRecentKnowledge(ctx context.Context, repo string, limit int, typeFilters []string) ([]protocol.Article, error)
}

// KnowledgeSearcher is the broker's narrow contract for semantic
// prior-art retrieval. The cmd/hc binary constructs the production
// implementation by composing a knowledge.Embedder with a
// knowledge.VectorStore; tests inject a fake that returns a scripted
// slice for a given query string.
//
// The contract:
//
//   - Search returns up to `limit` articles ranked by relevance to
//     query (highest first). The query is typically the ticket body
//     for the run being dispatched; the searcher is expected to embed
//     it internally.
//   - typeFilters mirrors NNTPFetcher.FetchRecentKnowledge: nil or
//     empty matches all types, otherwise the union of matching
//     KnowledgeType values.
//   - An empty / unseeded index returns (nil, nil) — semantic
//     retrieval is advisory, the same way the recency path is, so a
//     fresh repo with no compound output yet does not fail dispatch.
type KnowledgeSearcher interface {
	Search(ctx context.Context, query string, limit int, typeFilters []string) ([]protocol.Article, error)
}

// TicketContent holds the structured metadata for a ticket.
type TicketContent struct {
	ID                 string
	Title              string
	Description        string
	AcceptanceCriteria string
	Context            string
	Labels             []string
}

// TicketFetcher retrieves ticket metadata for task assignment bodies.
type TicketFetcher interface {
	Fetch(ctx context.Context, ticketID string) (TicketContent, error)
}

// TicketCloser closes a ticket in the backing ticket tracker. The
// MergeCleanupAgent uses it to close the issue associated with a run
// after its PR has merged. Implementations must be idempotent: calling
// Close on an already-closed ticket is a no-op (returns nil), not an
// error. The concrete implementation for GitHub Issues wraps
// `gh issue close`; the beads implementation wraps `bd close`. Both
// wrappers swallow the "already closed" shape and surface only genuine
// failures (missing CLI, auth error, unknown ticket) as errors.
type TicketCloser interface {
	Close(ctx context.Context, ticketID string) error
}

// TicketCreator opens a follow-up issue in the ticket tracker. Used
// when the Triager decides a comment is worth tracking but out of
// scope for the current PR. Narrow consumer-side interface so the
// comment agent doesn't pull in the whole beads / github client
// surface.
type TicketCreator interface {
	// Create opens a new ticket and returns its ID. The parentID
	// (when non-empty) is recorded as a discovered-from relationship
	// in an implementation-defined way so operators can trace which
	// PR surfaced the work.
	Create(ctx context.Context, req TicketCreateRequest) (string, error)
}

// TicketCreateRequest is the payload for TicketCreator.Create. Kept
// minimal so every tracker adapter can implement it; additional
// fields (priority, type) can be added without breaking callers.
type TicketCreateRequest struct {
	Title    string
	Body     string
	Labels   []string
	ParentID string
}

// StageCommand returns the command and args to run for a given stage and task.
// The default returns ["echo", "<stage>-<taskID>"] for testing.
type StageCommand func(stage protocol.Stage, taskID string) (string, []string)

// DefaultStageCommand returns a placeholder echo command.
func DefaultStageCommand(stage protocol.Stage, taskID string) (string, []string) {
	return "echo", []string{string(stage) + "-" + taskID}
}

// GateCommand returns the command and args to run for a gate review. The
// gateIndex is 0-based and identifies which gate in a stage's serial gate
// sequence is being dispatched. Returns ("", nil) when the stage has no
// gate at that index (auto-approve or end of sequence).
type GateCommand func(stage protocol.Stage, gateIndex int, taskID string) (string, []string)

// DefaultGateCommand returns no command (auto-approve all gates).
func DefaultGateCommand(_ protocol.Stage, _ int, _ string) (string, []string) {
	return "", nil
}

// RouteEvaluator evaluates deterministic routing rules for a failed stage.
// Returns the target stage and reason if a rule matched, or matched=false
// to fall through to the coordinator LLM.
type RouteEvaluator interface {
	Evaluate(stage protocol.Stage, exitCode int, categories []string) (target protocol.Stage, reason string, matched bool)
}

// SubstrateConfig holds substrate-scoped settings the broker derives
// newsgroup names from when posting stage and gate articles. Only the
// repo is required; stage processes resolve their own NNTP address via
// config cascade, not through the broker.
type SubstrateConfig struct {
	Repo string
}

// Broker is the core event loop that wires the task state machine to the
// process manager. It reacts to process exits and drives tasks through
// their pipeline stages.
type Broker struct {
	mu                           sync.RWMutex
	procMgr                      *process.Manager
	tasks                        map[string]*task.Task // keyed by task ID
	procs                        map[string]string     // process name → task ID
	stages                       []protocol.Stage
	entry                        protocol.Stage                    // starting stage
	successors                   map[protocol.Stage]protocol.Stage // on_success DAG edges
	stageCmd                     StageCommand
	gateCmd                      GateCommand
	store                        RunStore
	coord                        coordinator.Coordinator              // optional LLM routing on failure
	evaluator                    RouteEvaluator                       // optional deterministic routing rules
	submitCh                     chan struct{}                        // signals Run to dispatch newly queued tasks
	failed                       int                                  // count of tasks that reached FAILED state
	worktreeStages               map[protocol.Stage]bool              // stages with worktree = true
	worktreeMgr                  *worktree.Manager                    // optional worktree manager
	worktrees                    map[string]string                    // taskID → worktree branch (for cleanup)
	substrateConfig              SubstrateConfig                      // repo scope for stage/gate newsgroup derivation
	poster                       NNTPPoster                           // optional NNTP poster for initial task articles
	fetcher                      NNTPFetcher                          // optional NNTP fetcher for verdict-aware routing
	knowledgeSearcher            KnowledgeSearcher                    // optional semantic-similarity prior-art searcher
	ticketFetcher                TicketFetcher                        // optional ticket metadata fetcher
	maxRetries                   func(protocol.Stage) int             // optional: max gate retries per stage
	gateResultIDs                map[string]string                    // taskID → pre-generated result message-ID for current gate
	stageResultIDs               map[string]string                    // taskID → pre-generated result message-ID for current stage
	stageStartedAt               map[string]time.Time                 // taskID → wall-clock time of current stage's most recent dispatch
	stageInputIDs                map[string]map[protocol.Stage]string // taskID → stage → parent msg-ID used as input (first dispatch only)
	stageRunner                  func(protocol.Stage) string          // resolves runner name per stage
	stageModel                   func(protocol.Stage) string          // resolves model name per stage
	stageEndpoint                func(protocol.Stage) string          // resolves API endpoint per stage
	gateRunner                   func(protocol.Stage, int) string     // resolves gate runner per (stage, gateIndex)
	gateModel                    func(protocol.Stage, int) string     // resolves gate model per (stage, gateIndex)
	gateEndpoint                 func(protocol.Stage, int) string     // resolves gate API endpoint per (stage, gateIndex)
	stagePrompt                  func(protocol.Stage) string          // resolves prompt path per stage
	stageVerbose                 func(protocol.Stage) bool            // resolves verbose capture setting per stage
	gatePrompt                   func(protocol.Stage, int) string     // resolves gate prompt path per (stage, gateIndex)
	gateMode                     func(protocol.Stage, int) string     // resolves gate mode per (stage, gateIndex)
	gateCount                    func(protocol.Stage) int             // number of gates configured per stage
	stageKnowledge               func(protocol.Stage) StageKnowledge  // resolves prior-art injection settings per stage
	stageKind                    func(protocol.Stage) protocol.StageKind
	stageObsEvent                func(protocol.Stage) BrokerEventType
	observers                    []*Observer      // optional event observers for TUI
	worktreeTTL                  time.Duration    // age threshold for automated worktree reaping (0 disables)
	reapInterval                 time.Duration    // interval between reap cycles (0 uses defaultReapInterval)
	reapInFlight                 atomic.Bool      // guards against overlapping reaper goroutines
	dataDir                      string           // absolute path to honeycomb data dir; used to pin stage/gate GOCACHE/GOMODCACHE outside worktrees
	prPoller                     PRPoller         // optional poller that emits PR lifecycle events (hc-4ni.1)
	prPollInterval               time.Duration    // tick cadence for PR polling; clamped to prPollMinInterval
	prPollJitter                 time.Duration    // upper bound on per-tick uniform random jitter; 0 disables
	prPollInFlight               atomic.Bool      // guards against overlapping PR poll cycles
	prRateLimitProbe             PRRateLimitProbe // optional probe that surfaces gh API headroom for logging
	prPollRateLimitLogEvery      int              // emit an INFO heartbeat every N successful ticks; 0 disables INFO heartbeats (DEBUG and threshold-WARN logging are unaffected)
	prPollRateLimitHeadroomFloor int              // explicit floor for the threshold WARN; 0 means "auto" — derived as max(100, 0.02*limit) at probe time
	prPollRateLimitWarned        bool             // true when the broker has already emitted a low-headroom WARN; reset on recovery (one-shot hysteresis so the WARN can't spam each tick while remaining stays under the floor)
	prPollTickCount              int              // number of ticks fired since broker start (for log cadence)
	prPollRand                   *rand.Rand       // deterministic-in-test source for jitter; lazy-initialised
	internalEvents               chan BrokerEvent // internal loop signal for EventRunComplete
	autoCleanup                  bool             // if true, auto-emit EventRunComplete on final stage approval (for tests)
	doneCh                       chan struct{}    // closed when Run() returns; unblocks internalEvents senders after shutdown
	runStarted                   atomic.Bool      // guards against a second Run() call; see ErrBrokerAlreadyRun
	daemon                       bool             // if true, Run() does not exit when the task map empties — it waits for more Submit calls
}

// PRRateLimitProbe surfaces the broker-visible portion of GitHub's
// API rate limit so the poll loop can log a heartbeat. Implementations
// are expected to be cheap (one extra `gh api rate_limit` call per
// configured cadence, not per tick) and to never block longer than a
// poll interval. The default implementation is *github.RateLimitProbe;
// tests substitute a fake to assert on log cadence.
type PRRateLimitProbe interface {
	// RateLimit reports the GitHub API headroom remaining for the
	// authenticated identity. Implementations should bound their I/O
	// with the supplied context. An error here is non-fatal: the broker
	// logs a WARN and continues polling.
	RateLimit(ctx context.Context) (PRRateLimit, error)
}

// PRRateLimit captures the subset of GitHub's rate_limit response the
// broker logs. Remaining is the token bucket headroom; Limit is the
// total bucket size; ResetAt is the wall-clock time the bucket
// refills. Resource is the GitHub bucket name (e.g. "core",
// "graphql") so the heartbeat is unambiguous when multiple resources
// are surfaced.
type PRRateLimit struct {
	Resource  string
	Limit     int
	Remaining int
	ResetAt   time.Time
}

// PRPoller is the narrow interface the broker uses to drive PR
// polling. The default implementation is *github.Poller, but any
// source of PR lifecycle events can satisfy this — e.g. a future
// webhook-driven pusher. Poll(ctx) returns an error describing any
// per-run failures but does not stop the broker; the broker logs at
// WARN and continues its event loop.
type PRPoller interface {
	Poll(ctx context.Context) error
}

// prPollMinInterval is the floor on the PR poll tick cadence. GitHub's
// rate limit is 5000 req/hr per token; with N active runs and two gh
// invocations each (list + view), the worst case at 5s over 10 runs is
// ~7200 req/hr — still over budget but within the short-circuit fast
// path (list-only) that most ticks hit. Values below this floor are
// clamped up so an operator setting prPollInterval=100ms in config
// can't accidentally fire gh 10× per second.
const prPollMinInterval = 5 * time.Second

// prPollDefaultInterval is the cadence used when WithPRPollInterval is
// not set. 30 seconds balances "noticed within a minute" responsiveness
// against rate-limit headroom on real repos with a dozen active runs.
const prPollDefaultInterval = 30 * time.Second

// StageKnowledge is the broker-facing view of a stage's prior-art
// injection configuration. The engine translates its richer
// KnowledgeConfig into this flat shape so the broker package doesn't
// depend on engine types. Enabled=false (the zero value) disables
// injection entirely; Enabled=true with Limit <= 0 is also a no-op so
// a misconfigured stage can't silently post with no prior art when the
// author thought they'd enabled it. Types is a canonical slice of
// protocol.KnowledgeType* tokens (or nil for "all types").
//
// Method selects between the recency-based fetch (the only behaviour
// before this field was introduced) and a semantic-similarity fetch
// against the knowledge VectorStore. Empty / "recency" preserves the
// legacy path; "semantic" routes through the configured
// KnowledgeSearcher and falls back to recency if no searcher is
// wired (so a config that requests semantic on a deployment without
// an embedder degrades gracefully rather than dropping prior art).
type StageKnowledge struct {
	Enabled bool
	Types   []string
	Limit   int
	Method  string
}

// Knowledge methods. Use protocol-grade lowercase tokens because they
// flow through pipeline.toml verbatim; case-insensitive comparison
// happens at the resolution boundary (engine).
const (
	KnowledgeMethodRecency  = "recency"
	KnowledgeMethodSemantic = "semantic"
)

// defaultReapInterval is the default tick cadence of the automated worktree reaper.
const defaultReapInterval = 10 * time.Minute

// NewBroker creates a broker with the given process manager and pipeline stages.
// Panics if stages is empty — a pipeline must have at least one stage.
func NewBroker(procMgr *process.Manager, stages []protocol.Stage) *Broker {
	if len(stages) == 0 {
		panic("broker: stages cannot be empty")
	}
	return &Broker{
		procMgr:        procMgr,
		tasks:          make(map[string]*task.Task),
		procs:          make(map[string]string),
		stages:         append([]protocol.Stage(nil), stages...),
		entry:          stages[0],
		stageCmd:       DefaultStageCommand,
		gateCmd:        DefaultGateCommand,
		store:          &NoopRunStore{},
		submitCh:       make(chan struct{}, 1),
		worktrees:      make(map[string]string),
		gateResultIDs:  make(map[string]string),
		stageResultIDs: make(map[string]string),
		stageVerbose:   func(protocol.Stage) bool { return false },
		stageStartedAt: make(map[string]time.Time),
		stageInputIDs:  make(map[string]map[protocol.Stage]string),
		internalEvents: make(chan BrokerEvent, 128),
		doneCh:         make(chan struct{}),
	}
}

// WithStageCommand sets a custom stage command function (for testing).
func (b *Broker) WithStageCommand(fn StageCommand) *Broker {
	b.stageCmd = fn
	return b
}

// WithGateCommand sets a custom gate command function.
func (b *Broker) WithGateCommand(fn GateCommand) *Broker {
	b.gateCmd = fn
	return b
}

// WithCoordinator sets the coordinator used for LLM-driven failure routing.
func (b *Broker) WithCoordinator(c coordinator.Coordinator) *Broker {
	b.coord = c
	return b
}

// WithEntry sets the starting stage for new tasks.
// Panics if entry is not in the broker's stages list.
func (b *Broker) WithEntry(entry protocol.Stage) *Broker {
	for _, s := range b.stages {
		if s == entry {
			b.entry = entry
			return b
		}
	}
	panic(fmt.Sprintf("broker: entry stage %q not in stages", entry))
}

// WithSuccessors sets the DAG edge map for stage advancement.
// Each key maps to its on_success target. Stages not in the map are terminal.
// The map is defensively copied.
func (b *Broker) WithSuccessors(successors map[protocol.Stage]protocol.Stage) *Broker {
	if successors != nil {
		b.successors = make(map[protocol.Stage]protocol.Stage, len(successors))
		for k, v := range successors {
			b.successors[k] = v
		}
	}
	return b
}

// WithRunStore sets the RunStore used to persist pipeline run state.
// Passing nil falls back to NoopRunStore.
func (b *Broker) WithRunStore(store RunStore) *Broker {
	if store == nil {
		store = &NoopRunStore{}
	}
	b.store = store
	return b
}

// WithRouteEvaluator sets the deterministic routing rules evaluator.
// When set, routing rules are tried before the coordinator LLM on stage failure.
func (b *Broker) WithRouteEvaluator(eval RouteEvaluator) *Broker {
	b.evaluator = eval
	return b
}

// WithWorktreeStages sets the map of stages that require worktree isolation.
// The map is defensively copied.
func (b *Broker) WithWorktreeStages(stages map[protocol.Stage]bool) *Broker {
	if stages != nil {
		b.worktreeStages = make(map[protocol.Stage]bool, len(stages))
		for k, v := range stages {
			b.worktreeStages[k] = v
		}
	}
	return b
}

// WithWorktreeManager sets the worktree manager used to create and remove git worktrees.
func (b *Broker) WithWorktreeManager(mgr *worktree.Manager) *Broker {
	b.worktreeMgr = mgr
	return b
}

// WithRepo sets the repo scope used to derive stage/gate newsgroup
// names when the broker posts articles. Stage processes resolve their
// own NNTP address via the config cascade (`internal/config/`), so the
// broker does not thread an address through.
func (b *Broker) WithRepo(repo string) *Broker {
	b.substrateConfig = SubstrateConfig{Repo: repo}
	return b
}

// WithNNTPPoster sets the NNTP poster used to post initial task articles.
func (b *Broker) WithNNTPPoster(p NNTPPoster) *Broker {
	b.poster = p
	return b
}

// WithNNTPFetcher sets the NNTP fetcher used to retrieve articles for verdict checking.
func (b *Broker) WithNNTPFetcher(f NNTPFetcher) *Broker {
	b.fetcher = f
	return b
}

// WithKnowledgeSearcher sets the semantic-similarity searcher used by
// the prior-art injection path when a stage's knowledge.method is
// "semantic". Optional: when nil, semantic-method stages fall back to
// the recency-based path so a deployment without an embedder still
// gets prior art.
func (b *Broker) WithKnowledgeSearcher(s KnowledgeSearcher) *Broker {
	b.knowledgeSearcher = s
	return b
}

// WithTicketFetcher sets the ticket fetcher used to populate task assignment bodies.
func (b *Broker) WithTicketFetcher(f TicketFetcher) *Broker {
	b.ticketFetcher = f
	return b
}

// WithMaxRetries sets the function that returns max retry count per stage.
func (b *Broker) WithMaxRetries(fn func(protocol.Stage) int) *Broker {
	b.maxRetries = fn
	return b
}

// WithStageRunner sets the function that resolves the runner name per stage.
func (b *Broker) WithStageRunner(fn func(protocol.Stage) string) *Broker {
	b.stageRunner = fn
	return b
}

// WithStageModel sets the function that resolves the model name per stage.
func (b *Broker) WithStageModel(fn func(protocol.Stage) string) *Broker {
	b.stageModel = fn
	return b
}

// WithGateRunner sets the function that resolves the gate runner name per
// (stage, gateIndex). The gateIndex is 0-based; serial gate sequences ask
// for index 0, 1, 2, ... in dispatch order.
func (b *Broker) WithGateRunner(fn func(protocol.Stage, int) string) *Broker {
	b.gateRunner = fn
	return b
}

// WithGateModel sets the function that resolves the gate model name per
// (stage, gateIndex).
func (b *Broker) WithGateModel(fn func(protocol.Stage, int) string) *Broker {
	b.gateModel = fn
	return b
}

// WithStageEndpoint sets the function that resolves the API endpoint per stage.
func (b *Broker) WithStageEndpoint(fn func(protocol.Stage) string) *Broker {
	b.stageEndpoint = fn
	return b
}

// WithGateEndpoint sets the function that resolves the gate API endpoint
// per (stage, gateIndex).
func (b *Broker) WithGateEndpoint(fn func(protocol.Stage, int) string) *Broker {
	b.gateEndpoint = fn
	return b
}

// WithGateCount sets the function that reports the number of gates
// configured for a given stage. Defaults to zero (no gates) when unset,
// which preserves the old single-gate behaviour: if a GateCommand resolves
// a command, one gate runs; otherwise the stage auto-approves.
func (b *Broker) WithGateCount(fn func(protocol.Stage) int) *Broker {
	b.gateCount = fn
	return b
}

// WithStageKnowledge sets the function that resolves prior-art injection
// settings per stage. When unset (the default), postAssignment skips the
// knowledge fetch step entirely — preserving the legacy behaviour for
// callers that haven't wired this up yet. A configured fn may still
// return StageKnowledge{Enabled: false} for stages that opt out, so this
// setter toggles the "feature installed" bit, not "injection enabled
// for every stage".
func (b *Broker) WithStageKnowledge(fn func(protocol.Stage) StageKnowledge) *Broker {
	b.stageKnowledge = fn
	return b
}

// WithStageKind installs the resolver the dispatch path consults to
// classify a stage as agent vs. observation. When unset (the default),
// every stage is treated as agent — preserving the legacy behaviour for
// callers that haven't migrated to the kind-aware engine accessor yet.
// Observation stages launch no process; the broker holds the task in
// StateRunning until WithStageObservationEvent's resolved event fires.
func (b *Broker) WithStageKind(fn func(protocol.Stage) protocol.StageKind) *Broker {
	b.stageKind = fn
	return b
}

// WithStageObservationEvent installs the resolver that maps an
// observation stage to the BrokerEventType whose arrival advances the
// task. The empty BrokerEventType means "no event configured" — the
// broker logs a warning the first time it tries to dispatch the stage
// because that combination would wedge the run forever. Agent stages
// must always resolve to "" here; the engine enforces the cross-field
// invariant at parse time and the broker treats any leakage of a
// non-empty event for a non-observation stage as "ignore" rather than
// re-classifying the stage.
func (b *Broker) WithStageObservationEvent(fn func(protocol.Stage) BrokerEventType) *Broker {
	b.stageObsEvent = fn
	return b
}

// WithStagePrompt sets the function that resolves the prompt path per stage.
func (b *Broker) WithStagePrompt(fn func(protocol.Stage) string) *Broker {
	b.stagePrompt = fn
	return b
}

// WithStageVerbose sets the function that resolves the verbose capture setting per stage.
func (b *Broker) WithStageVerbose(fn func(protocol.Stage) bool) *Broker {
	b.stageVerbose = fn
	return b
}

// WithGatePrompt sets the function that resolves the gate prompt path per
// (stage, gateIndex).
func (b *Broker) WithGatePrompt(fn func(protocol.Stage, int) string) *Broker {
	b.gatePrompt = fn
	return b
}

// WithGateMode sets the function that resolves the gate mode per
// (stage, gateIndex).
func (b *Broker) WithGateMode(fn func(protocol.Stage, int) string) *Broker {
	b.gateMode = fn
	return b
}

// WithWorktreeTTL sets the age after which unreferenced Honeycomb worktrees
// are automatically pruned by the reaper during Run. A zero TTL disables the
// reaper entirely — worktrees remain on disk until the user runs `hc worktree gc`.
func (b *Broker) WithWorktreeTTL(ttl time.Duration) *Broker {
	b.worktreeTTL = ttl
	return b
}

// WithReapInterval overrides the reaper's tick interval. Test-only convenience;
// production callers should leave this zero to inherit defaultReapInterval.
func (b *Broker) WithReapInterval(d time.Duration) *Broker {
	b.reapInterval = d
	return b
}

// WithPRPoller registers a PR poller that runs on the broker's event
// loop. A nil poller is ignored — polling is optional and only
// meaningful for deployments with a GitHub ticket adapter configured.
// The broker owns the poll cadence; the poller is expected to be
// idempotent on repeated calls.
func (b *Broker) WithPRPoller(p PRPoller) *Broker {
	b.prPoller = p
	return b
}

// WithPRPollInterval overrides the PR poll tick cadence. Values below
// prPollMinInterval are clamped up in Run() rather than here so a
// test that wants to set 100ms still gets a deterministic floor.
// Zero (the default) inherits prPollDefaultInterval.
func (b *Broker) WithPRPollInterval(d time.Duration) *Broker {
	b.prPollInterval = d
	return b
}

// WithPRPollJitter sets the upper bound on per-tick random jitter
// added to the base PR-poll interval. Each tick adds a uniform random
// duration in [0, jitter). Zero disables jitter entirely. Helps
// desynchronize polls across multiple honeycomb instances sharing the
// same GitHub token (without jitter, every instance would tick on the
// same wall-clock cadence and burst-hit the rate limit simultaneously).
// Values larger than the base interval are clamped to the base
// interval so jitter never doubles the effective cadence.
func (b *Broker) WithPRPollJitter(d time.Duration) *Broker {
	if d < 0 {
		d = 0
	}
	b.prPollJitter = d
	return b
}

// WithPRPollRateLimitLogEvery configures the cadence at which the
// broker logs the observed GitHub rate-limit headroom. N=1 means every
// tick; N=10 means every 10th successful tick. Zero disables the
// heartbeat entirely (hard rate-limit failures are still logged via
// the poller's own error path). Negative values are coerced to zero.
func (b *Broker) WithPRPollRateLimitLogEvery(n int) *Broker {
	if n < 0 {
		n = 0
	}
	b.prPollRateLimitLogEvery = n
	return b
}

// WithPRPollProbe wires the rate-limit probe used to surface GitHub
// API headroom on the broker log. The default is nil — when no probe
// is set, no rate-limit heartbeat fires regardless of the
// RateLimitLogEvery setting (the poller's error path still surfaces
// hard rate-limit hits). A real probe is `*github.RateLimitProbe`
// from the github package, which shells out to `gh api rate_limit`;
// tests inject a fake to assert log-cadence behaviour.
func (b *Broker) WithPRPollProbe(p PRRateLimitProbe) *Broker {
	b.prRateLimitProbe = p
	return b
}

// WithPRPollRateLimitHeadroomFloor sets an explicit minimum-token
// floor for the threshold-triggered WARN. When the probe reports
// Remaining < n, the broker emits a one-shot WARN ("pr poll
// rate-limit headroom low") and clears the warned flag only when
// Remaining recovers back above the floor — so the WARN fires once
// per downward crossing rather than every tick while quota stays low.
//
// n=0 (the default) selects automatic mode: the floor is derived from
// the observed bucket size as max(100, 0.02 * Limit). 100 is the
// floor floor — small custom buckets shouldn't have us wait until 2
// tokens to warn; 2% of 5000 is 100, the same as the GitHub default.
// Negative values are coerced to 0 (auto).
func (b *Broker) WithPRPollRateLimitHeadroomFloor(n int) *Broker {
	if n < 0 {
		n = 0
	}
	b.prPollRateLimitHeadroomFloor = n
	return b
}

// WithDataDir sets the Honeycomb data directory used to pin the Go build
// and module caches for agent-spawned processes. When set (non-empty),
// every stage and gate dispatch receives GOCACHE=<dataDir>/gocache and
// GOMODCACHE=<dataDir>/gomodcache in its environment. This keeps caches
// outside per-task worktrees so `go build`, `go test`, and `go mod download`
// never pollute the worktree with a .gocache/ tree that would show up in
// `git status` and bleed into PR diffs.
//
// Relative paths are normalized to absolute paths before being stored —
// a relative GOCACHE would be interpreted relative to each stage's cwd
// (typically the worktree), which would reintroduce exactly the bug this
// setter is closing. config.Resolve generally returns an absolute path
// already, but user-supplied TOML could set a relative data_dir; this
// normalization guards against that failure mode. On the rare case where
// filepath.Abs errors (e.g. os.Getwd fails), the original string is kept
// — a pathological Getwd failure would surface at exec time rather than
// silently succeeding with a worktree-relative cache path.
//
// An empty dataDir disables injection, leaving stage processes to inherit
// the caller's GOCACHE/GOMODCACHE.
func (b *Broker) WithDataDir(dir string) *Broker {
	if dir != "" && !filepath.IsAbs(dir) {
		if absDir, err := filepath.Abs(dir); err == nil {
			dir = absDir
		}
	}
	b.dataDir = dir
	return b
}

// env returns the environment variables the broker injects into every
// stage and gate dispatch. Currently just the Go cache pinning pair —
// returned as a fresh slice each call so callers can append without
// aliasing broker state. Returns nil when dataDir is unset, which
// preserves the legacy behaviour of inheriting the parent's env only.
func (b *Broker) env() []string {
	if b.dataDir == "" {
		return nil
	}
	return []string{
		"GOCACHE=" + filepath.Join(b.dataDir, "gocache"),
		"GOMODCACHE=" + filepath.Join(b.dataDir, "gomodcache"),
	}
}

// WithObserver adds an event observer. Events are sent via non-blocking
// channel sends — slow consumers miss events. Nil observers are ignored.
func (b *Broker) WithObserver(o *Observer) *Broker {
	if o != nil {
		b.observers = append(b.observers, o)
	}
	return b
}

// WithAutoCleanup enables automated post-merge cleanup signaling.
// When enabled, the broker automatically emits EventRunComplete
// upon final stage approval (detected via the post-transition
// StatePendingMerge), causing the task to transition to
// StateCompleted and be pruned from memory.
//
// Use this option when a real MergeCleanupAgent isn't going to be
// wired — tests are the common case, but also legitimate deployments
// that don't track PRs (dry-run pipelines, offline mode, workflows
// that never produce a PR at all). Without it AND without a real
// MergeCleanupAgent, Broker.Run would block forever on the first
// PendingMerge task waiting for a cleanup signal nobody is going to
// deliver.
//
// Run() also auto-enables this guard at startup when the RunStore is
// NoopRunStore or no PRPoller is wired, both of which mean the
// cleanup chain can't function; explicit use of this option is still
// needed when both are wired but you want to bypass the real cleanup
// agent anyway (e.g., integration tests that drive the event loop
// directly).
func (b *Broker) WithAutoCleanup() *Broker {
	b.autoCleanup = true
	return b
}

// WithDaemonMode tells Run() to stay alive even when the task map
// empties, waiting for further Submit calls instead of exiting. This
// is the mode the `hc up` daemon runs in: the ControlPoller accepts
// RUN_REQUEST articles over time and submits tasks as they arrive, so
// the event loop must persist between requests rather than returning
// after the first run completes.
//
// In daemon mode, Run() returns only when ctx is cancelled. The final
// task-failure accounting is still surfaced via the returned error
// only when ctx cancellation finds `failed > 0`; a steady-state drain
// to zero tasks is not an exit condition.
//
// Foreground `hc run <ticket>` invocations leave this flag unset and
// retain the legacy exit-on-drain contract so scripts can treat the
// command's return code as a pipeline outcome.
func (b *Broker) WithDaemonMode() *Broker {
	b.daemon = true
	return b
}

// emit sends an event to all registered observers. Observer fan-out is
// non-blocking — slow observers miss events by design (see Observer).
//
// EventRunComplete additionally routes into the broker's internal
// event loop so the Run select can advance a task from
// StatePendingMerge to StateCompleted. That path uses a blocking send
// on purpose: losing the completion signal would wedge a run in
// pending_merge forever, which is exactly the failure mode a
// non-blocking drop reintroduces under load. Gating on EventRunComplete
// means only one rare event type can ever occupy the internal channel,
// so the send cannot be crowded out by ordinary stage/gate traffic.
//
// Blocking here is safe because every call site that emits
// EventRunComplete runs on a goroutine that does NOT hold b.mu:
//   - the auto-cleanup fan-out below spawns a fresh goroutine;
//   - external callers (MergeCleanupAgent, PR poller) invoke b.Emit
//     from their own goroutines outside the broker's event loop.
//
// The Run loop drains b.internalEvents as a first-class select case,
// so a blocked sender is unblocked as soon as Run releases b.mu from
// whatever handler it's currently executing.
//
// Shutdown safety: the send is additionally guarded by <-b.doneCh,
// which Run() closes on exit. Without this guard, a detached
// MergeCleanupAgent goroutine (running under context.WithoutCancel)
// that completes AFTER Run has returned would either wedge forever
// (once the 128-slot buffer fills) or silently park the event in a
// buffer nobody ever drains. Once doneCh is closed the broker is no
// longer managing the run's lifecycle, so dropping the signal is the
// correct behavior rather than a lost-signal bug.
func (b *Broker) emit(e BrokerEvent) {
	// Defensive RunID mirror: BrokerEvent.RunID is documented as a
	// mirror of TaskID (see observer.go), and downstream observers like
	// the TUI's Run Details view filter/group on RunID. Most emission
	// sites set both fields explicitly, but this guard ensures any
	// future callers — or any site we missed — still produce a
	// well-formed event. Only mirror when RunID is empty so any
	// caller that intentionally sets a different value (e.g., to
	// reference a different run from a fan-out event) is preserved.
	if e.RunID == "" && e.TaskID != "" {
		e.RunID = e.TaskID
	}

	// Route lifecycle events that may complete an observation stage (and
	// the legacy EventRunComplete that closes out StatePendingMerge) to
	// the internal loop. handleInternalEvent dispatches based on event
	// type and the task's current state, so the same channel covers
	// "advance an observation stage in StateRunning" and "promote a
	// PendingMerge task to Completed" without separate plumbing.
	//
	// Skip when the task ID is empty: events like EventTriagerFallback or
	// rate-limit heartbeats fan out without a task context, and forwarding
	// them to the internal loop would just be wasted work — handlers key
	// on TaskID lookup and would early-return anyway.
	if observationCompletes(e.Type) && e.TaskID != "" && b.internalEvents != nil {
		select {
		case b.internalEvents <- e:
		case <-b.doneCh:
			// Broker's Run loop has exited; dropping is correct —
			// there is no consumer left to advance the state machine,
			// and blocking here would leak the sender goroutine.
		}
	}

	// Auto-cleanup for tests: when enabled, automatically signal
	// EventRunComplete when the final stage is approved so the task
	// can transition to StateCompleted and be pruned from memory.
	// Spawned in a goroutine because this code path may be reached
	// while b.mu is held (via handleProcessExit) and the EventRunComplete
	// send above is blocking; a direct call would deadlock against the
	// Run loop that needs b.mu to drain the internal channel.
	// Trigger auto-cleanup off the post-transition state rather than a
	// slice-position check on e.Stage. Task.Transition's final-stage
	// special case routes the gate-approval into StatePendingMerge; if
	// that's the state we're fanning out, it IS the terminal gate
	// regardless of whether the pipeline is a linear slice (b.stages)
	// or a DAG (WithSuccessors). Keying on Stage would miss runs
	// whose terminal stage isn't at the slice tail.
	if b.autoCleanup && e.Type == EventGateApproved && e.State == task.StatePendingMerge {
		go b.Emit(BrokerEvent{
			Type:      EventRunComplete,
			TaskID:    e.TaskID,
			RunID:     e.TaskID,
			TicketID:  e.TicketID,
			Timestamp: time.Now(),
		})
	}

	for _, o := range b.observers {
		select {
		case o.ch <- e:
		default:
		}
	}
}

// Emit is the public entry point for PR-poller events (and any other
// out-of-band event source the caller wants observers to see). It
// forwards to the same non-blocking fan-out the internal event loop
// uses, so PR events appear on observer channels alongside
// stage/gate events without a separate subscription path. Exposed
// specifically for the github poller integration (hc-4ni.1) — stage
// and gate paths continue to use the unexported emit().
func (b *Broker) Emit(e BrokerEvent) {
	b.emit(e)
}

// Submit creates a new task for the given ticket and puts it in QUEUED state.
// Returns the generated task ID.
func (b *Broker) Submit(ctx context.Context, ticketID string) (string, error) {
	taskID := fmt.Sprintf("run-%s", uuid.New().String()[:8])

	t := task.NewTask(taskID, ticketID, b.entry, b.stages, b.successors)

	logger := hclog.FromContext(ctx)
	logger.InfoContext(ctx, "task submitted", hclog.KeyRunID, taskID, hclog.KeyTicketID, ticketID)

	// Fetch ticket content BEFORE acquiring the mutex — this may shell out
	// to a CLI tool and we don't want to block the event loop.
	ticketBody := fmt.Sprintf("# Task\n\nTicket: %s\n", ticketID)
	if b.ticketFetcher != nil {
		content, err := b.ticketFetcher.Fetch(ctx, ticketID)
		if err != nil {
			logger.WarnContext(ctx, "failed to fetch ticket content",
				hclog.KeyRunID, taskID, hclog.KeyTicketID, ticketID, hclog.KeyError, err)
		} else {
			ticketBody = formatTicketContent(content)
		}
	}
	t.TicketBody = ticketBody

	// Post seed article for task intake (distinct from stage assignments).
	if b.poster != nil && b.substrateConfig.Repo != "" {
		msgID := protocol.NewMessageID()
		article := protocol.Article{
			From:       fmt.Sprintf("broker@%s", protocol.MessageIDDomain),
			Newsgroups: protocol.Newsgroup(b.substrateConfig.Repo, b.entry),
			Subject:    fmt.Sprintf("Task %s: %s", taskID, ticketID),
			MessageID:  msgID,
			Date:       time.Now().Format(time.RFC1123Z),
			Stage:      b.entry,
			RunID:      taskID,
			TicketID:   ticketID,
			Status:     protocol.StatusSubmitted,
			Repo:       b.substrateConfig.Repo,
			Body:       ticketBody,
		}

		formatted, err := protocol.FormatArticle(article)
		if err != nil {
			logger.WarnContext(ctx, "failed to format initial article",
				hclog.KeyRunID, taskID, hclog.KeyError, err)
		} else if _, postErr := b.poster.Post(ctx, formatted); postErr != nil {
			logger.WarnContext(ctx, "failed to post initial article",
				hclog.KeyRunID, taskID, hclog.KeyError, postErr)
		} else {
			t.ParentMsgID = msgID
		}
	}

	now := time.Now()
	b.store.Upsert(ctx, RunRecord{ //nolint:errcheck
		RunID:     taskID,
		TicketID:  ticketID,
		State:     t.State,
		Stage:     t.Stage,
		CreatedAt: now,
		UpdatedAt: now,
	})

	b.mu.Lock()
	b.tasks[taskID] = t
	b.mu.Unlock()

	// Signal Run to dispatch the new task. Non-blocking so Submit
	// never stalls if Run isn't listening yet.
	select {
	case b.submitCh <- struct{}{}:
	default:
	}

	return taskID, nil
}

// AdoptRun reconstructs a task from a persisted RunRecord and
// registers it in the broker's in-memory maps. Used at daemon startup
// to rejoin runs that were active when the previous daemon process
// exited (or that were started in the foreground), so subsequent PR
// events / gate verdicts / cleanup signals continue to drive them
// forward instead of being silently dropped.
//
// Validation: r.Stage must be in this Broker's configured pipeline.
// A drift between persisted state and the current pipeline config
// (stage renamed, removed, or never registered) returns an error
// rather than silently coercing — the daemon's adoption pass treats
// that as fatal so an operator notices the misconfiguration before
// the system goes live in an inconsistent state.
//
// Restored state, after the lock is taken:
//   - b.tasks[runID]: a freshly-allocated Task with the persisted
//     State, Stage, GateIndex, RetryCount, CreatedAt, and UpdatedAt.
//     Stages and Successors are copied from the broker's live config
//     so Task.Transition evaluates hasStage / advanceStage / isFinalStage
//     against the current topology.
//   - b.stageResultIDs / b.gateResultIDs: from the persisted slot
//     columns (CurrentStageResultID / CurrentGateResultID). Empty
//     slots are skipped so observer fan-out doesn't advertise a
//     stale/unset Message-ID. NOTE: persisted StateRunning records
//     have their stage slot DROPPED (not seeded) because the previous
//     dispatch's process is dead and the next dispatch's
//     postAssignment will allocate a fresh slot — keeping the stale
//     ID would mis-attribute the new dispatch's history rows to the
//     dead process's article.
//   - b.stageStartedAt: seeded to the current time so a subsequent
//     stage exit records a non-zero StageRecord.StartedAt. The exact
//     wall-clock is unimportant — recordStageExit already substitutes
//     time.Now() on a zero — but seeding here keeps adopted runs'
//     history rows consistent with fresh-dispatch ones.
//   - b.worktrees[runID]: restored ONLY when the conventional branch
//     directory exists on disk. If the worktree was reaped or removed,
//     the entry stays off the map so ensureWorktree's next call
//     re-creates the worktree (worktree stage) or falls through to the
//     repo root (non-worktree stage) instead of dispatching with
//     cmd.Dir pointing at a missing path.
//
// Restart contract for StateRunning: a record persisted as Running
// describes a stage process that was alive when the previous daemon
// (or foreground invocation) exited and is therefore now dead — the
// process state lives in the OS, not in Dolt, and cannot survive a
// daemon restart. AdoptRun downgrades such records to StateQueued so
// dispatchQueued (called at the top of Broker.Run) re-spawns the
// stage instead of leaving an orphaned in-memory task that no event
// source can drive forward. The persisted CurrentStageResultID is
// also dropped on this path; the fresh dispatch's postAssignment
// allocates a new slot, and threading the stale slot through would
// mis-attribute the new dispatch's history row to the previous
// process's (orphan, possibly empty) article. Re-running a partially
// completed stage is the correct semantic — stages are designed to
// be re-runnable from a clean worktree, and the alternative
// (silently dropping the run) violates the systemic-integrity
// contract the adoption pass enforces.
//
// stageInputIDs is intentionally NOT restored — it is not persisted,
// and backward routing for an adopted run falls back to using the
// rejection/gate article as the parent for the target stage. This is
// documented as a known limitation of the adoption design.
//
// Optional ticket-body re-fetch happens when WithTicketFetcher is
// wired. A failure is logged at WARN and the empty body is left for
// the next dispatch to fill — the only stage visible to the operator
// is the one currently in flight, whose assignment article was already
// posted by the previous daemon and references its body via
// CurrentStageResultID.
//
// AdoptRun is safe to call on a running broker — b.mu guards the
// in-memory map insertions — but the daemon's adoption pass invokes
// it before Broker.Run() so the first dispatch tick observes the
// fully-rehydrated task cohort.
func (b *Broker) AdoptRun(ctx context.Context, r RunRecord) error {
	if r.RunID == "" {
		return fmt.Errorf("adopt run: empty RunID")
	}
	stageOK := false
	for _, s := range b.stages {
		if s == r.Stage {
			stageOK = true
			break
		}
	}
	if !stageOK {
		return fmt.Errorf("adopt run %s: stage %q not in pipeline %v", r.RunID, r.Stage, b.stages)
	}

	logger := hclog.FromContext(ctx)

	// Reconstruct the task. CreatedAt comes from the persisted record so
	// history references the original submit instant rather than the
	// adoption instant. UpdatedAt is also preserved; subsequent
	// transitions will refresh it.
	now := time.Now()
	createdAt := r.CreatedAt
	if createdAt.IsZero() {
		createdAt = now
	}
	updatedAt := r.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = now
	}
	stagesCopy := append([]protocol.Stage(nil), b.stages...)
	var succsCopy map[protocol.Stage]protocol.Stage
	if b.successors != nil {
		succsCopy = make(map[protocol.Stage]protocol.Stage, len(b.successors))
		for k, v := range b.successors {
			succsCopy[k] = v
		}
	}
	// StateRunning describes a dispatch whose process died with the
	// previous daemon. Downgrade to Queued so dispatchQueued re-spawns
	// the stage; without this, the task would sit in tasks forever with
	// no live process and no event source to drive it forward (the
	// reviewer's "orphaned in-memory task" finding). See the
	// "Restart contract for StateRunning" paragraph in the doc comment
	// for the full rationale.
	adoptState := r.State
	stageSlotIsStale := false
	if r.State == task.StateRunning {
		adoptState = task.StateQueued
		stageSlotIsStale = true
	}
	t := &task.Task{
		ID:         r.RunID,
		TicketID:   r.TicketID,
		State:      adoptState,
		Stage:      r.Stage,
		Stages:     stagesCopy,
		Successors: succsCopy,
		GateIndex:  r.GateIndex,
		RetryCount: r.RetryCount,
		CreatedAt:  createdAt,
		UpdatedAt:  updatedAt,
	}

	// Best-effort ticket body re-fetch. A failure here does not abort
	// adoption — the next dispatch (if any) will populate the body.
	if b.ticketFetcher != nil && r.TicketID != "" {
		content, err := b.ticketFetcher.Fetch(ctx, r.TicketID)
		if err != nil {
			logger.WarnContext(ctx, "adopt run: ticket re-fetch failed; body will be filled on next dispatch",
				hclog.KeyRunID, r.RunID, hclog.KeyTicketID, r.TicketID, hclog.KeyError, err)
		} else {
			t.TicketBody = formatTicketContent(content)
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	// Authoritative collision check: rejecting a duplicate RunID under
	// the write lock closes the AdoptRunByID TOCTOU window where two
	// concurrent callers could both pass the outer RLock check and
	// race to clobber each other's task in b.tasks. Anchoring the check
	// here means EVERY adoption path — boot-time bulk adoption,
	// targeted resurrection, future callers — gets the same atomic
	// guarantee without depending on each caller pre-checking under
	// the right lock.
	if _, exists := b.tasks[r.RunID]; exists {
		return fmt.Errorf("adopt run %s: %w", r.RunID, ErrAlreadyInCohort)
	}

	b.tasks[r.RunID] = t
	// Drop the stage slot for restart-bound runs: it points at the dead
	// dispatch's article and dispatchStage → postAssignment will mint a
	// fresh one on re-dispatch. Threading the stale slot through would
	// make the new dispatch's stage-history row reference the previous
	// process's (orphan) article. Gate slot is preserved because Gated
	// records do not get the restart treatment — their advancement is
	// driven by external verdicts (PR comments, manual reviews) whose
	// articles will land against the persisted slot.
	if r.CurrentStageResultID != "" && !stageSlotIsStale {
		b.stageResultIDs[r.RunID] = r.CurrentStageResultID
	}
	if r.CurrentGateResultID != "" {
		b.gateResultIDs[r.RunID] = r.CurrentGateResultID
	}
	b.stageStartedAt[r.RunID] = now

	// Restore worktree association ONLY when the conventional branch
	// directory exists on disk. ensureWorktree uses
	// fmt.Sprintf("honeycomb/%s", taskID) as the branch name, and the
	// manager's Path joins that with its baseDir. If the worktree was
	// reaped or manually removed, we leave the entry off the map so
	// ensureWorktree's next call recreates it (worktree stage) or falls
	// through to the repo root (non-worktree stage); mapping it without
	// the directory would dispatch the next process with cmd.Dir
	// pointing at a missing path.
	if b.worktreeMgr != nil {
		branch := fmt.Sprintf("honeycomb/%s", r.RunID)
		path := b.worktreeMgr.Path(branch)
		if _, err := os.Stat(path); err == nil {
			b.worktrees[r.RunID] = branch
		} else if !os.IsNotExist(err) {
			// A non-NotExist stat error (permission, IO, …) is logged
			// but does not abort adoption. The next stage that needs
			// the worktree will surface the same error via
			// ensureWorktree's path; failing adoption here would block
			// a daemon boot on a transient filesystem hiccup.
			logger.WarnContext(ctx, "adopt run: worktree stat failed; continuing without worktree association",
				hclog.KeyRunID, r.RunID, "branch", branch, hclog.KeyError, err)
		}
	}

	logger.InfoContext(ctx, "adopted run from persisted state",
		hclog.KeyRunID, r.RunID, hclog.KeyTicketID, r.TicketID,
		hclog.KeyStage, r.Stage,
		"persisted_state", string(r.State),
		"adopted_state", string(adoptState),
		"restart_scheduled", stageSlotIsStale,
		"gate_index", r.GateIndex, "retry_count", r.RetryCount,
		"has_stage_result_id", b.stageResultIDs[r.RunID] != "",
		"has_gate_result_id", b.gateResultIDs[r.RunID] != "",
		"worktree_attached", b.worktrees[r.RunID] != "")
	return nil
}

// AdoptRunByID rehydrates a single persisted run identified by runID
// back into the broker's in-memory task cohort. Used by RetryStage when
// the operator targets a run that has been pruned from memory (e.g. the
// daemon was restarted, or the run reached terminal failure long enough
// ago to be evicted) but still has a persisted RunRecord and — for
// worktree stages — an on-disk worktree.
//
// Differences from the boot-time bulk-adoption path (AdoptRun):
//
//   - Looks up the RunRecord from b.store rather than taking it as an
//     argument. Callers don't need RunStore access.
//   - Strict on existence: the in-memory map must NOT already contain
//     the run. A collision is reported as an error rather than coerced
//     into a re-adoption that would clobber live state. The
//     authoritative check is performed atomically inside AdoptRun
//     under b.mu.Lock(); the RLock pre-check below is a fail-fast
//     optimization that avoids unnecessary store I/O for the common
//     case where the run is already in the cohort, but it is NOT the
//     race-safe gate — two concurrent AdoptRunByID calls for the same
//     RunID can both pass the pre-check, and AdoptRun's locked check
//     is what guarantees exactly one wins.
//   - Strict on state: the persisted record MUST be in task.StateFailed.
//     Resurrection of completed / cancelled runs is not a supported
//     contract — the operator should start a new run instead.
//   - Strict on worktree when configured: if the persisted stage is
//     worktree-backed (per b.worktreeStages) AND b.worktreeMgr is
//     available, the conventional branch directory MUST exist on disk.
//     A missing worktree returns a structured error so the TUI can
//     surface a "start a new run" hint rather than silently succeeding
//     into a re-dispatch whose cmd.Dir points at nowhere. If no
//     worktree manager is configured, this existence check is skipped.
//   - Emits EventRunResurrected once the adoption commits so observers
//     (TUI / Events Log) see the rehydration land BEFORE any follow-up
//     retry transitions fire.
//
// Returns the adopted *task.Task on success so callers can adjust
// RetryCount or other fields before re-dispatching without a second
// map lookup.
func (b *Broker) AdoptRunByID(ctx context.Context, runID string) (*task.Task, error) {
	if runID == "" {
		return nil, fmt.Errorf("adopt run by id: empty runID")
	}
	if b.store == nil {
		return nil, fmt.Errorf("adopt run by id %s: no run store configured", runID)
	}

	// Fail-fast optimization: skip the store lookup + worktree stat for
	// runs that are already in the cohort. This is a performance hint,
	// NOT the safety gate — the authoritative check lives inside
	// AdoptRun under b.mu.Lock() so two concurrent callers for the same
	// RunID race-safely resolve to exactly one success.
	b.mu.RLock()
	_, exists := b.tasks[runID]
	b.mu.RUnlock()
	if exists {
		return nil, fmt.Errorf("adopt run by id %s: %w", runID, ErrAlreadyInCohort)
	}

	rec, err := b.store.Get(ctx, runID)
	if err != nil {
		return nil, fmt.Errorf("adopt run by id %s: %w", runID, err)
	}
	if rec.State != task.StateFailed {
		return nil, fmt.Errorf("adopt run by id %s: state %s is not eligible (only failed runs can be resurrected)", runID, rec.State)
	}

	// Worktree existence check for stages that operate inside a
	// worktree. AdoptRun is tolerant of a missing worktree (it logs at
	// WARN and lets ensureWorktree recreate it on next dispatch); for
	// resurrection we are stricter because the operator's intent is to
	// reuse the existing branch's state, not to start a fresh worktree.
	// Failing fast here lets the TUI surface a clear "start a new run"
	// hint instead of silently re-dispatching against an empty path.
	if b.worktreeStages != nil && b.worktreeStages[rec.Stage] && b.worktreeMgr != nil {
		branch := fmt.Sprintf("honeycomb/%s", runID)
		path := b.worktreeMgr.Path(branch)
		if _, statErr := os.Stat(path); statErr != nil {
			if os.IsNotExist(statErr) {
				return nil, fmt.Errorf("adopt run by id %s: worktree %s does not exist; start a new run instead", runID, path)
			}
			return nil, fmt.Errorf("adopt run by id %s: worktree stat: %w", runID, statErr)
		}
	}

	if err := b.AdoptRun(ctx, rec); err != nil {
		return nil, fmt.Errorf("adopt run by id %s: %w", runID, err)
	}

	b.emit(BrokerEvent{
		Type:      EventRunResurrected,
		TaskID:    rec.RunID,
		RunID:     rec.RunID,
		TicketID:  rec.TicketID,
		State:     rec.State,
		Stage:     rec.Stage,
		Timestamp: time.Now(),
	})

	b.mu.RLock()
	t := b.tasks[runID]
	b.mu.RUnlock()
	return t, nil
}

// maxRetriesFor returns the configured max-retries cap for the given
// stage, or 0 when no maxRetries function is wired. Mirrors the inline
// helper used inside handleProcessExit / RequestChanges so paths that
// need the cap from outside the event loop (resurrection, tests) can
// query the same value without duplicating the closure.
func (b *Broker) maxRetriesFor(stage protocol.Stage) int {
	if b.maxRetries == nil {
		return 0
	}
	return b.maxRetries(stage)
}

// TaskStatus is a read-only snapshot of a task's current state.
// Contains no shared slices — safe for concurrent access.
type TaskStatus struct {
	ID         string
	TicketID   string
	State      task.State
	Stage      protocol.Stage
	RetryCount int
}

// Tasks returns a snapshot of all in-flight tasks (not yet completed or failed).
// Safe to read from any goroutine without additional locking.
func (b *Broker) Tasks() []TaskStatus {
	b.mu.RLock()
	defer b.mu.RUnlock()

	result := make([]TaskStatus, 0, len(b.tasks))
	for _, t := range b.tasks {
		result = append(result, TaskStatus{
			ID:         t.ID,
			TicketID:   t.TicketID,
			State:      t.State,
			Stage:      t.Stage,
			RetryCount: t.RetryCount,
		})
	}
	return result
}

// Run is the main event loop. Blocks until all tasks reach terminal state
// or ctx is cancelled. Returns an error if any task failed.
//
// Run is single-use per Broker instance. The shutdown fence (b.doneCh)
// is allocated once in NewBroker and closed on the first Run exit; a
// second invocation would double-close that channel and panic. To make
// the single-use contract explicit rather than a latent runtime panic,
// the second caller receives ErrBrokerAlreadyRun. Callers that need to
// drive another pipeline must construct a fresh Broker.
func (b *Broker) Run(ctx context.Context) error {
	if !b.runStarted.CompareAndSwap(false, true) {
		return ErrBrokerAlreadyRun
	}

	b.mu.Lock()
	b.failed = 0
	b.mu.Unlock()

	// Signal shutdown to internalEvents senders on exit. Any emit()
	// goroutine that is blocked on b.internalEvents (or that races
	// the shutdown branch after Run returns) unblocks via the
	// select over <-b.doneCh in emit(). See emit() for the full
	// rationale on why this guard is required and not just a
	// defence in depth — MergeCleanupAgent runs on a detached
	// context and can genuinely emit EventRunComplete after Run
	// returns.
	defer close(b.doneCh)

	// Safety net for degenerate configurations. StatePendingMerge is
	// drained by EventRunComplete, which in production is emitted by
	// MergeCleanupAgent — but that agent requires a real RunStore for
	// its state machine and a PRPoller for its OPEN→MERGED trigger.
	// If either is missing, no completion signal will ever arrive and
	// Run would block forever on a PendingMerge task.
	//
	// NoopRunStore is the Dolt-unavailable fallback from SetupPipeline
	// (pipeline.go line ~45) and makes the cleanup agent's writes
	// no-ops; a nil prPoller means no PR events at all. In either case
	// we flip autoCleanup so the emit() path fires EventRunComplete
	// itself on final-stage approval, matching the test helper's
	// behaviour. An operator who explicitly wired WithAutoCleanup
	// already gets this, so the check only triggers when they haven't.
	if !b.autoCleanup {
		_, storeIsNoop := b.store.(*NoopRunStore)
		if storeIsNoop || b.prPoller == nil {
			hclog.FromContext(ctx).WarnContext(ctx,
				"broker: cleanup signalling not wired; auto-completing on final-stage approval so PendingMerge runs don't wedge Run()",
				"store_is_noop", storeIsNoop,
				"pr_poller_wired", b.prPoller != nil)
			b.autoCleanup = true
		}
	}

	b.dispatchQueued(ctx)

	// Spin up the worktree reaper only when TTL > 0 and a manager is wired.
	// A nil reaperTick channel is a no-op in the select below, so the old
	// code path (no reaping) costs nothing when TTL is disabled.
	var reaperTick <-chan time.Time
	if b.worktreeTTL > 0 && b.worktreeMgr != nil {
		interval := b.reapInterval
		if interval <= 0 {
			interval = defaultReapInterval
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		reaperTick = ticker.C
	}

	// Spin up the PR poller only when one is wired. Same nil-channel
	// pattern as the reaper so deployments without a github adapter
	// pay nothing. The floor (prPollMinInterval) prevents a misconfigured
	// 100ms interval from firing gh 10× per second.
	//
	// Unlike the reaper we use a one-shot Timer (not a Ticker) so the
	// per-tick interval can carry a fresh random jitter — important
	// when multiple honeycomb instances share a GitHub token, because
	// a fixed-period ticker would have every instance burst-hit the
	// rate limit on the same wall-clock cadence. After every tick the
	// timer is reset with a freshly-jittered duration; a nil channel
	// when the poller is not configured costs nothing in the select.
	var prPollC <-chan time.Time
	var prPollTimer *time.Timer
	prPollBaseInterval := b.prPollInterval
	if b.prPoller != nil {
		if prPollBaseInterval <= 0 {
			prPollBaseInterval = prPollDefaultInterval
		}
		if prPollBaseInterval < prPollMinInterval {
			prPollBaseInterval = prPollMinInterval
		}
		prPollTimer = time.NewTimer(b.nextPollDelay(prPollBaseInterval))
		defer prPollTimer.Stop()
		prPollC = prPollTimer.C
	}

	for {
		b.mu.RLock()
		empty := len(b.tasks) == 0
		failed := b.failed
		b.mu.RUnlock()
		// In daemon mode the broker persists between runs: an empty
		// task map is the steady state when no RUN_REQUEST is in
		// flight, and exiting here would tear down the substrate
		// seconds after startup. Only ctx cancellation (from SIGTERM
		// via `hc down`) returns from Run in daemon mode. Failure
		// accounting still flows out on the ctx.Done branch below so
		// operators get the count reflected in `hc up`'s exit code.
		if empty && !b.daemon {
			if failed > 0 {
				return fmt.Errorf("%d task(s) failed", failed)
			}
			return nil
		}

		select {
		case event := <-b.procMgr.Events():
			b.handleProcessExit(ctx, event)
		case e := <-b.internalEvents:
			b.handleInternalEvent(ctx, e)
		case <-b.submitCh:
			b.dispatchQueued(ctx)
		case <-reaperTick:
			// Run prune off the event loop. Git shell-outs (especially ls-remote
			// over the network) can take seconds; blocking here would back up
			// procMgr.Events() and stall stage handling. The atomic guard
			// prevents overlapping reaper goroutines if a prune outlives a tick.
			if b.reapInFlight.CompareAndSwap(false, true) {
				go func() {
					defer b.reapInFlight.Store(false)
					b.reapWorktrees(ctx)
				}()
			}
		case <-prPollC:
			// Same off-the-event-loop pattern as the reaper. Each poll
			// shells out to gh once per active run (plus one ViewPR for
			// each PR that moved), which can dwarf any latency-sensitive
			// work the event loop is doing. The atomic guard prevents a
			// slow poll from starting a second one when a tick fires
			// mid-cycle — overlap would double the rate-limit budget and
			// race on SaveState for the same run.
			if b.prPollInFlight.CompareAndSwap(false, true) {
				go func() {
					defer b.prPollInFlight.Store(false)
					b.runPRPoll(ctx)
				}()
			}
			// Re-arm the timer with a freshly-jittered delay so the
			// next tick lands at a non-deterministic instant within
			// [base, base+jitter). Drain isn't needed — we just
			// received from the channel.
			if prPollTimer != nil {
				prPollTimer.Reset(b.nextPollDelay(prPollBaseInterval))
			}
		case <-ctx.Done():
			stopErr := b.procMgr.StopAll()

			// Collect cancelled tasks under lock, then release for I/O.
			type cancelledTask struct {
				id         string
				ticketID   string
				state      task.State
				stage      protocol.Stage
				gateIndex  int
				retryCount int
				createdAt  time.Time
			}

			cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			var cancelled []cancelledTask
			b.mu.Lock()
			for id, t := range b.tasks {
				if err := t.Transition(task.EventCancel); err == nil {
					cancelled = append(cancelled, cancelledTask{
						id:         id,
						ticketID:   t.TicketID,
						state:      t.State,
						stage:      t.Stage,
						gateIndex:  t.GateIndex,
						retryCount: t.RetryCount,
						createdAt:  t.CreatedAt,
					})
					delete(b.tasks, id)
					delete(b.stageResultIDs, id)
					delete(b.gateResultIDs, id)
					delete(b.stageStartedAt, id)
					delete(b.stageInputIDs, id)
				}
			}
			b.mu.Unlock()

			for _, ct := range cancelled {
				now := time.Now()
				b.emit(BrokerEvent{
					Type:      EventTaskCancelled,
					TaskID:    ct.id,
					RunID:     ct.id,
					TicketID:  ct.ticketID,
					State:     ct.state,
					Stage:     ct.stage,
					GateIndex: ct.gateIndex,
					Timestamp: now,
				})
				b.cleanupWorktree(cleanupCtx, ct.id)
				b.store.Upsert(cleanupCtx, RunRecord{ //nolint:errcheck
					RunID:      ct.id,
					TicketID:   ct.ticketID,
					State:      ct.state,
					Stage:      ct.stage,
					GateIndex:  ct.gateIndex,
					RetryCount: ct.retryCount,
					CreatedAt:  ct.createdAt,
					UpdatedAt:  now,
				})
				b.mu.Lock()
				delete(b.worktrees, ct.id)
				b.mu.Unlock()
			}
			return stopErr
		}
	}
}

// priorArtFetchTimeout caps every knowledge-fetch attempt the broker
// makes during assignment dispatch. The fetcher itself enforces a 30s
// ceiling when no deadline is set; explicitly bounding it here keeps
// the whole prior-art path advisory — even a wedged substrate only
// costs one slow round-trip per stage, never blocks the dispatch
// indefinitely.
const priorArtFetchTimeout = 10 * time.Second

// fetchPriorArt returns a formatted "# Prior art" Markdown block for
// the stage, or "" when injection is disabled, no fetcher is wired, no
// relevant articles exist, or the fetch fails. Errors are intentionally
// non-fatal: the assignment still posts, just without prior art.
// Warnings are logged so operators can diagnose a misbehaving
// knowledge substrate.
//
// Method dispatch: when StageKnowledge.Method is "semantic" AND a
// KnowledgeSearcher is wired, the broker embeds the ticket body and
// queries the vector store for the top-k similar articles. Any other
// method value (or "semantic" without a searcher) falls back to the
// recency-based NNTPFetcher path.
func (b *Broker) fetchPriorArt(ctx context.Context, t *task.Task) string {
	// Feature not wired — preserve legacy behaviour.
	if b.stageKnowledge == nil {
		return ""
	}
	cfg := b.stageKnowledge(t.Stage)
	// Enabled=false or a non-positive limit means "don't inject". A
	// limit<=0 guard is intentional: if the author wrote
	// `enabled = true` but forgot `limit`, silently fetching zero
	// articles would still look like "injection happened" in logs.
	// Returning "" makes the no-op explicit.
	if !cfg.Enabled || cfg.Limit <= 0 {
		return ""
	}
	if b.substrateConfig.Repo == "" {
		return ""
	}

	// Independent timeout: if the caller's ctx is already short, we
	// respect the earlier deadline; otherwise we cap at the
	// prior-art default so one stage can't stall the pipeline on a
	// wedged substrate.
	fetchCtx, cancel := context.WithTimeout(ctx, priorArtFetchTimeout)
	defer cancel()

	arts := b.fetchPriorArtArticles(fetchCtx, t, cfg)
	if len(arts) == 0 {
		return ""
	}
	return formatPriorArt(arts)
}

// fetchPriorArtArticles dispatches to the configured retrieval method
// (semantic or recency) and returns the matching articles. A failure
// in semantic mode falls back to recency rather than dropping prior
// art entirely — the operator may have configured semantic without
// realising the embedder isn't reachable, and graceful degradation
// is preferable to a silent regression on a previously-working stage.
func (b *Broker) fetchPriorArtArticles(ctx context.Context, t *task.Task, cfg StageKnowledge) []protocol.Article {
	logger := hclog.FromContext(ctx).With(
		hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage)

	// Semantic path. We require BOTH the searcher AND a non-empty
	// ticket body — embedding an empty string would hand the searcher
	// a query with no signal, which the embedder layer rejects but
	// the cost of getting there is a wasted round-trip.
	if cfg.Method == KnowledgeMethodSemantic && b.knowledgeSearcher != nil && strings.TrimSpace(t.TicketBody) != "" {
		arts, err := b.knowledgeSearcher.Search(ctx, t.TicketBody, cfg.Limit, cfg.Types)
		if err == nil {
			return arts
		}
		logger.WarnContext(ctx, "semantic prior-art search failed; falling back to recency",
			hclog.KeyError, err)
		// Fall through to recency.
	}

	if b.fetcher == nil {
		return nil
	}
	arts, err := b.fetcher.FetchRecentKnowledge(ctx, b.substrateConfig.Repo, cfg.Limit, cfg.Types)
	if err != nil {
		logger.WarnContext(ctx, "prior-art fetch failed; proceeding without injection",
			hclog.KeyError, err)
		return nil
	}
	return arts
}

// formatPriorArt renders a slice of knowledge articles (newest-first)
// into a compact Markdown block to prepend to the stage assignment
// body. The format is deliberately self-describing — the agent sees
// a top-level "# Prior art" heading and per-article metadata so it
// can cite specific articles when the content influences its output.
//
// Each article is rendered as a second-level heading with its Subject
// and Message-ID, followed by its body. The Message-ID is included so
// agents can cite prior art verbatim; the heading makes the block
// visually distinct from the ticket body that follows.
func formatPriorArt(arts []protocol.Article) string {
	var sb strings.Builder
	sb.WriteString("# Prior art\n\n")
	sb.WriteString("The following compound-knowledge articles were extracted from previous pipeline runs. Read them before acting on the ticket and cite them by Message-ID when they influence your decisions.\n\n")
	for _, a := range arts {
		subject := strings.TrimSpace(a.Subject)
		if subject == "" {
			subject = "(no subject)"
		}
		fmt.Fprintf(&sb, "## %s\n\n", subject)
		if a.MessageID != "" {
			fmt.Fprintf(&sb, "Message-ID: %s\n\n", a.MessageID)
		}
		if a.KnowledgeType != "" {
			fmt.Fprintf(&sb, "Type: %s\n\n", a.KnowledgeType)
		}
		body := strings.TrimSpace(a.Body)
		if body != "" {
			sb.WriteString(body)
			sb.WriteString("\n\n")
		}
	}
	sb.WriteString("---\n\n")
	return sb.String()
}

// postAssignment posts an assignment article to NNTP and returns the
// assignment message-ID. Returns an error when no poster is configured.
func (b *Broker) postAssignment(ctx context.Context, t *task.Task) (string, error) {
	// Pre-generate a result message-ID for the stage agent to use.
	resultID := protocol.NewMessageID()
	b.stageResultIDs[t.ID] = resultID

	if b.poster == nil {
		return "", fmt.Errorf("no NNTP poster configured")
	}
	if b.substrateConfig.Repo == "" {
		return "", fmt.Errorf("no repo configured for assignment posting")
	}

	// Resolve runner and prompt for this stage.
	runner := ""
	if b.stageRunner != nil {
		runner = b.stageRunner(t.Stage)
	}
	if runner == "" {
		return "", fmt.Errorf("no runner configured for stage %s", t.Stage)
	}

	model := ""
	if b.stageModel != nil {
		model = b.stageModel(t.Stage)
	}

	endpoint := ""
	if b.stageEndpoint != nil {
		endpoint = b.stageEndpoint(t.Stage)
	}

	prompt := ""
	if b.stagePrompt != nil {
		prompt = b.stagePrompt(t.Stage)
	}
	if prompt == "" {
		return "", fmt.Errorf("no prompt configured for stage %s", t.Stage)
	}

	verbose := false
	if b.stageVerbose != nil {
		verbose = b.stageVerbose(t.Stage)
	}

	branch := ""
	if wt, ok := b.worktrees[t.ID]; ok {
		branch = wt
	}

	body := t.TicketBody // set during Submit, before task enters broker maps

	// Prepend prior art if knowledge injection is enabled for this
	// stage. The fetch is advisory: any error is logged as a warning
	// and the assignment is posted unchanged. Rationale: a knowledge
	// fetch failure is a soft degradation (the pipeline still works;
	// the stage just doesn't see prior art), whereas failing the
	// assignment post would stall the whole run. We *don't* swallow
	// the error silently — the WARN log carries the error and stage
	// name so operators can diagnose a wedged substrate.
	if priorArt := b.fetchPriorArt(ctx, t); priorArt != "" {
		body = priorArt + body
	}

	// Record what input this stage was first dispatched with, so backward
	// routing can restore the original input instead of threading feedback.
	if b.stageInputIDs[t.ID] == nil {
		b.stageInputIDs[t.ID] = make(map[protocol.Stage]string)
	}
	if _, exists := b.stageInputIDs[t.ID][t.Stage]; !exists {
		b.stageInputIDs[t.ID][t.Stage] = t.ParentMsgID
	}

	article := protocol.Article{
		From:       fmt.Sprintf("broker@%s", protocol.MessageIDDomain),
		Newsgroups: protocol.Newsgroup(b.substrateConfig.Repo, t.Stage),
		Subject:    fmt.Sprintf("[%s] %s assigned", t.Stage, t.ID),
		MessageID:  protocol.NewMessageID(),
		Date:       time.Now().Format(time.RFC1123Z),
		Stage:      t.Stage,
		RunID:      t.ID,
		TicketID:   t.TicketID,
		Status:     protocol.StatusAssigned,
		Parent:     t.ParentMsgID,
		Repo:       b.substrateConfig.Repo,
		Prompt:     prompt,
		ResultID:   resultID,
		Runner:     runner,
		Model:      model,
		Endpoint:   endpoint,
		Branch:     branch,
		Feedback:   t.FeedbackMsgID,
		Verbose:    verbose,
		Body:       body,
	}

	formatted, err := protocol.FormatArticle(article)
	if err != nil {
		return "", fmt.Errorf("format assignment article: %w", err)
	}

	assignmentMsgID, postErr := b.poster.Post(ctx, formatted)
	if postErr != nil {
		return "", fmt.Errorf("post assignment article: %w", postErr)
	}

	// Clear single-use feedback only after successful post.
	t.FeedbackMsgID = ""

	return assignmentMsgID, nil
}

// restoreStageInput sets the task's ParentMsgID to the target stage's original
// input (from stageInputIDs) and carries the rejection/feedback article as
// FeedbackMsgID. If no recorded input exists for the target stage, the feedback
// article becomes the parent (first-time dispatch, no original to restore).
// Must be called with b.mu held.
func (b *Broker) restoreStageInput(t *task.Task, target protocol.Stage, feedbackID string) {
	if inputs, ok := b.stageInputIDs[t.ID]; ok {
		if origInput, ok := inputs[target]; ok {
			t.ParentMsgID = origInput
			t.FeedbackMsgID = feedbackID
			return
		}
	}
	// No recorded input — first time this stage runs via routing.
	t.ParentMsgID = feedbackID
	t.FeedbackMsgID = ""
}

// formatTicketContent generates a human-readable Markdown body from ticket metadata.
func formatTicketContent(c TicketContent) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "# %s\n\n", c.Title)
	fmt.Fprintf(&sb, "## Description\n\n%s\n", c.Description)
	if c.AcceptanceCriteria != "" {
		fmt.Fprintf(&sb, "\n## Acceptance Criteria\n\n%s\n", c.AcceptanceCriteria)
	}
	if c.Context != "" {
		fmt.Fprintf(&sb, "\n## Context\n\n%s\n", c.Context)
	}
	if len(c.Labels) > 0 {
		fmt.Fprintf(&sb, "\n## Labels\n\n%s\n", strings.Join(c.Labels, ", "))
	}
	return sb.String()
}

// ensureWorktree creates or reuses a worktree for the given task, or
// resolves the repo-root fallback when the stage does not want isolation.
//
// On success (second return value true) the returned directory is always
// non-empty — every process dispatch must launch with an explicit working
// directory (see process.Manager.Start). Resolution order on success:
//  1. Task already has a tracked worktree → its path.
//  2. Stage opted into worktree isolation and a manager is configured →
//     create a new worktree under "honeycomb/<taskID>".
//  3. No worktree: fall back to the manager's repo root.
//  4. No manager at all (test-only path): "." as a last-resort safe default.
//
// On failure (second return value false) the returned directory is "" and
// must not be forwarded to process.Manager.Start — the worktree creation
// failed and the task has been transitioned to FAILED. Callers must check
// the boolean before using the directory.
func (b *Broker) ensureWorktree(ctx context.Context, t *task.Task) (string, bool) {
	if branch, ok := b.worktrees[t.ID]; ok && b.worktreeMgr != nil {
		return b.worktreeMgr.Path(branch), true
	}
	if b.worktreeStages[t.Stage] && b.worktreeMgr != nil {
		branch := fmt.Sprintf("honeycomb/%s", t.ID)
		wtPath, err := b.worktreeMgr.Create(ctx, branch)
		if err != nil {
			hclog.FromContext(ctx).ErrorContext(ctx, "worktree creation failed",
				hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, err)
			t.Transition(task.EventStageFailed) //nolint:errcheck
			b.emit(BrokerEvent{Type: EventStageFailed, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, MessageID: b.stageResultIDs[t.ID], Timestamp: time.Now()})
			return "", false
		}
		b.worktrees[t.ID] = branch
		return wtPath, true
	}
	if b.worktreeMgr != nil {
		return b.worktreeMgr.RepoRoot(), true
	}
	// Test-only path: broker constructed without a worktree manager.
	// Production always configures one (see cmd/hc/pipeline.go). "." keeps
	// these tests compatible while still satisfying the process manager's
	// non-empty-dir requirement.
	return ".", true
}

// processName returns a unique name for a stage process.
func processName(taskID string, stage protocol.Stage) string {
	return fmt.Sprintf("%s-%s", string(stage), taskID)
}

// gateProcessName returns a unique name for a gate review process.
func gateProcessName(taskID string, stage protocol.Stage) string {
	return fmt.Sprintf("gate-%s-%s", string(stage), taskID)
}

// totalGatesFor returns the number of gates configured for a stage. Returns
// 0 when no gateCount resolver was supplied, which keeps the legacy
// single-gate path: Transition without WithTotalGates advances the stage on
// the first approval.
func (b *Broker) totalGatesFor(stage protocol.Stage) int {
	if b.gateCount == nil {
		return 0
	}
	return b.gateCount(stage)
}

// gateParentMsgID returns the stage's result message-ID for the gate's parent.
// Falls back to the task's current parent if no stage result was recorded
// (e.g., the stage used an explicit command instead of hc-agent).
func gateParentMsgID(stageResult, taskParent string) string {
	if stageResult != "" {
		return stageResult
	}
	return taskParent
}

// recordRun persists the task's current in-memory snapshot to the RunStore.
// Populates CurrentStageResultID and CurrentGateResultID from the broker's
// pre-generated NNTP slot maps so observers can locate the in-flight stage
// and gate result articles without consulting b.stageResultIDs directly.
// Must be called with b.mu held.
//
// Persistence failures are logged at WARN and not returned: a failed
// snapshot write shouldn't stop the event loop, but it also shouldn't
// vanish — operators need to see schema/DB issues when they occur. This
// matches the pattern in recordStageExit and recordGateVerdict.
//
// CurrentGateResultID is only populated when the task is actively awaiting
// a gate review (StateGated). The gate approval/rejection paths each clear
// b.gateResultIDs[t.ID] once the verdict is durable, so this is redundant
// belt-and-suspenders — but a future caller that forgets the clear would
// otherwise silently leak a stale gate ID onto post-approval rows, which
// is exactly the regression this guard prevents.
func (b *Broker) recordRun(ctx context.Context, t *task.Task) {
	currentGateID := ""
	if t.State == task.StateGated {
		currentGateID = b.gateResultIDs[t.ID]
	}
	if err := b.store.Upsert(ctx, RunRecord{
		RunID:                t.ID,
		TicketID:             t.TicketID,
		State:                t.State,
		Stage:                t.Stage,
		GateIndex:            t.GateIndex,
		RetryCount:           t.RetryCount,
		CurrentStageResultID: b.stageResultIDs[t.ID],
		CurrentGateResultID:  currentGateID,
		CreatedAt:            t.CreatedAt,
		UpdatedAt:            time.Now(),
	}); err != nil {
		hclog.FromContext(ctx).WarnContext(ctx, "record run snapshot failed",
			hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, err)
	}
}

// recordStageExit appends a StageRecord for a just-completed stage dispatch.
// Reads stageStartedAt (populated in dispatchStage) for the dispatch's start
// time, falling back to now if the start wasn't tracked — that shouldn't
// happen in steady state, but guarding prevents a zero timestamp from
// making the row unsortable. Called with b.mu held.
//
// stage and gateIndex are passed explicitly (rather than read from t) because
// the caller runs this helper AFTER t.Transition has already mutated task
// state — by the time we're here, t.Stage and t.GateIndex reflect the task's
// next position, not the stage/gate that just exited. The gate verdict
// helper uses the same capture-before-transition pattern for the same reason.
//
// Persistence failures are logged at WARN and not returned: a failed
// history write shouldn't stop the event loop, but it also shouldn't
// vanish — operators need to see schema/DB issues when they occur.
func (b *Broker) recordStageExit(ctx context.Context, t *task.Task, stage protocol.Stage, gateIndex int, exitCode int) {
	startedAt, ok := b.stageStartedAt[t.ID]
	if !ok || startedAt.IsZero() {
		// Missing start time means the stage bypassed the normal dispatch
		// path (e.g., an error in postAssignment before the process ran).
		// Record something rather than silently dropping the event so the
		// history still reflects the exit signal.
		startedAt = time.Now()
	}
	if err := b.store.RecordStage(ctx, StageRecord{
		RunID:           t.ID,
		Stage:           stage,
		GateIndex:       gateIndex,
		ResultMessageID: b.stageResultIDs[t.ID],
		ExitCode:        exitCode,
		StartedAt:       startedAt,
		EndedAt:         time.Now(),
	}); err != nil {
		hclog.FromContext(ctx).WarnContext(ctx, "record stage exit failed",
			hclog.KeyRunID, t.ID, hclog.KeyStage, stage, hclog.KeyError, err)
	}
	// Clear the per-dispatch start time so a later retry gets its own row.
	delete(b.stageStartedAt, t.ID)
}

// recordGateVerdict appends a Verdict for a just-concluded gate. stage,
// gateIndex, and resultMessageID are passed explicitly because gate
// transitions may mutate t.Stage/t.GateIndex before this helper fires
// (final-gate approvals advance the stage; multi-gate approvals bump
// the index), and b.gateResultIDs[t.ID] can hold a previous gate's ID
// when auto-approvals cascade from a real gate dispatch. result is the
// normalized PASS/FAIL string (or empty when no verdict was observed);
// rationale is operator-supplied free text or the parsed body from the
// gate article. Called with b.mu held.
//
// Persistence failures are logged at WARN and not returned: see
// recordStageExit for the rationale.
func (b *Broker) recordGateVerdict(ctx context.Context, t *task.Task, stage protocol.Stage, gateIndex int, resultMessageID, result, rationale string) {
	if err := b.store.RecordVerdict(ctx, Verdict{
		RunID:           t.ID,
		Stage:           stage,
		GateIndex:       gateIndex,
		ResultMessageID: resultMessageID,
		Result:          result,
		Rationale:       rationale,
		RecordedAt:      time.Now(),
	}); err != nil {
		hclog.FromContext(ctx).WarnContext(ctx, "record gate verdict failed",
			hclog.KeyRunID, t.ID, hclog.KeyStage, stage, hclog.KeyError, err)
	}
}

// parseVerdictRationale pulls everything other than the VERDICT: line out
// of a gate article body so the rationale column captures the reviewer's
// commentary without the structured verdict header.
//
// Handles the common markdown variations seen in the existing agent
// prompts: a single VERDICT: line anywhere in the body, possibly
// surrounded by blank lines, and possibly inside a code fence that the
// prompt templates occasionally wrap it in. The returned string is
// trimmed but line breaks inside the rationale are preserved so future
// renderers can keep the reviewer's structure.
func parseVerdictRationale(body string) string {
	var out []string
	for _, line := range strings.Split(body, "\n") {
		upper := strings.ToUpper(strings.TrimSpace(line))
		if strings.HasPrefix(upper, "VERDICT:") {
			continue
		}
		out = append(out, line)
	}
	return strings.TrimSpace(strings.Join(out, "\n"))
}

// driveGates advances a task through its stage's serial gate sequence,
// auto-approving any gate whose gateCmd returns "" and dispatching the
// first gate that requires a real process. Must be called with b.mu held
// and t.State == StateGated.
//
// This is the single source of truth for "what happens next after entering
// StateGated": it resolves the entire chain of auto-approved gates in one
// go instead of relying on the event loop to re-visit the task between
// each auto-approval. Without this loop, a sequence like "manual gate
// approved, then auto-approved gate" would leave the task stranded in
// StateGated because submitCh only wakes dispatchQueued, which skips
// gated tasks.
func (b *Broker) driveGates(ctx context.Context, t *task.Task, event process.Event, logger *slog.Logger) {
	totalGates := b.totalGatesFor(t.Stage)
	for t.State == task.StateGated {
		cmd, cmdArgs := b.gateCmd(t.Stage, t.GateIndex, t.ID)
		if cmd != "" {
			b.dispatchGate(ctx, t, cmd, cmdArgs, event, logger)
			return
		}
		// Auto-approve: thread parent chain to stage result only on the final
		// gate of the sequence. Intermediate gates leave ParentMsgID alone so
		// the next gate still chains off the stage output rather than its
		// sibling gate's (non-existent) feedback.
		if totalGates <= 1 || t.GateIndex+1 >= totalGates {
			if resultID, ok := b.stageResultIDs[t.ID]; ok {
				t.ParentMsgID = resultID
			}
		}
		approvedStage := t.Stage
		approvedIndex := t.GateIndex
		var transitionErr error
		if totalGates > 1 {
			transitionErr = t.Transition(task.EventGateApproved, task.WithTotalGates(totalGates))
		} else {
			transitionErr = t.Transition(task.EventGateApproved)
		}
		if transitionErr != nil {
			logger.ErrorContext(ctx, "gate auto-approve transition failed",
				hclog.KeyRunID, t.ID, hclog.KeyStage, approvedStage, hclog.KeyError, transitionErr)
			return
		}
		b.emit(BrokerEvent{
			Type:       EventGateApproved,
			TaskID:     t.ID,
			RunID:      t.ID,
			TicketID:   t.TicketID,
			State:      t.State,
			Stage:      approvedStage,
			GateIndex:  approvedIndex,
			GateResult: "auto-approved",
			Timestamp:  time.Now(),
		})
		// Auto-approvals never post a gate article, so the ResultMessageID
		// and rationale stay empty — there is nothing for a reviewer to have
		// written. Pass "" explicitly rather than b.gateResultIDs[t.ID]
		// because a previous real gate in the same stage may have left its
		// ID in the map; reading it would mis-attribute its article to this
		// auto-approved sibling. Pass approvedStage explicitly because
		// Transition(EventGateApproved) has already moved t.Stage on to the
		// successor when this is the final gate in the sequence.
		b.recordGateVerdict(ctx, t, approvedStage, approvedIndex, "", "PASS", "")
		// Clear any lingering gate slot from the prior real dispatch so
		// recordRun below (in the caller) doesn't advertise a stale gate
		// ID as the task's current in-flight gate. A fresh dispatch in
		// this loop will re-populate before it's read.
		delete(b.gateResultIDs, t.ID)
		logger.InfoContext(ctx, "gate auto-approved",
			hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, approvedStage,
			"gate_index", approvedIndex)
	}
}

// dispatchGate handles the gate dispatch logic: validates runner/prompt,
// posts assignment article, and starts the gate process. Reads t.GateIndex
// to resolve which gate in a serial sequence is being dispatched.
func (b *Broker) dispatchGate(ctx context.Context, t *task.Task, cmd string, cmdArgs []string, event process.Event, logger *slog.Logger) {
	resultID := protocol.NewMessageID()
	b.gateResultIDs[t.ID] = resultID

	gateIndex := t.GateIndex

	// Resolve gate runner, model, and endpoint.
	// The engine's Gate* functions handle fallback to pipeline defaults —
	// gates never inherit from the stage they review.
	gateRunner := ""
	if b.gateRunner != nil {
		gateRunner = b.gateRunner(t.Stage, gateIndex)
	}
	gateModel := ""
	if b.gateModel != nil {
		gateModel = b.gateModel(t.Stage, gateIndex)
	}
	gateEndpoint := ""
	if b.gateEndpoint != nil {
		gateEndpoint = b.gateEndpoint(t.Stage, gateIndex)
	}
	gatePromptPath := ""
	if b.gatePrompt != nil {
		gatePromptPath = b.gatePrompt(t.Stage, gateIndex)
	}
	gateMode := ""
	if b.gateMode != nil {
		gateMode = b.gateMode(t.Stage, gateIndex)
	}

	if gateMode == "manual" {
		logger.InfoContext(ctx, "manual gate started, waiting for operator",
			hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage,
			"gate_index", gateIndex)
		b.emit(BrokerEvent{
			Type:          EventGateStarted,
			TaskID:        t.ID,
			RunID:         t.ID,
			TicketID:      t.TicketID,
			State:         t.State,
			Stage:         t.Stage,
			GateIndex:     gateIndex,
			GateMode:      "manual",
			GateMessageID: resultID,
			Timestamp:     time.Now(),
		})
		return
	}

	isAgent := cmd == "@hc-agent" || filepath.Base(cmd) == "hc-agent"

	// Validate: hc-agent gates require both runner and prompt.
	if isAgent && (gateRunner == "" || gatePromptPath == "") {
		logger.ErrorContext(ctx, "gate missing runner or prompt",
			hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, "gate_index", gateIndex,
			"runner", gateRunner, "prompt", gatePromptPath)
		event.ExitCode = -1
		delete(b.gateResultIDs, t.ID)
		t.Transition(task.EventGateRejected) //nolint:errcheck
		b.emit(BrokerEvent{Type: EventGateRejected, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, GateIndex: gateIndex, GateResult: "rejected", ExitCode: event.ExitCode, Timestamp: time.Now()})
		return
	}

	// Post gate assignment article.
	gateAssignMsgID := ""
	if b.poster != nil && b.substrateConfig.Repo != "" {
		gateArticle := protocol.Article{
			From:       fmt.Sprintf("broker@%s", protocol.MessageIDDomain),
			Newsgroups: protocol.Newsgroup(b.substrateConfig.Repo, t.Stage),
			Subject:    fmt.Sprintf("[%s] %s gate-review", t.Stage, t.ID),
			MessageID:  protocol.NewMessageID(),
			Date:       time.Now().Format(time.RFC1123Z),
			Stage:      t.Stage,
			RunID:      t.ID,
			TicketID:   t.TicketID,
			Status:     protocol.StatusAssigned,
			Parent:     gateParentMsgID(b.stageResultIDs[t.ID], t.ParentMsgID),
			Repo:       b.substrateConfig.Repo,
			Prompt:     gatePromptPath,
			ResultID:   resultID,
			Runner:     gateRunner,
			Model:      gateModel,
			Endpoint:   gateEndpoint,
			Body:       "",
		}

		formatted, fmtErr := protocol.FormatArticle(gateArticle)
		if fmtErr == nil {
			if msgID, postErr := b.poster.Post(ctx, formatted); postErr == nil {
				gateAssignMsgID = msgID
			} else {
				logger.ErrorContext(ctx, "gate assignment posting failed",
					hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, postErr)
			}
		} else {
			logger.ErrorContext(ctx, "gate assignment format failed",
				hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, fmtErr)
		}
	}

	// If gate uses hc-agent and assignment posting failed, reject.
	if isAgent && gateAssignMsgID == "" {
		logger.ErrorContext(ctx, "gate assignment unavailable, rejecting gate",
			hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, "gate_index", gateIndex)
		event.ExitCode = -1
		delete(b.gateResultIDs, t.ID)
		t.Transition(task.EventGateRejected) //nolint:errcheck
		b.emit(BrokerEvent{Type: EventGateRejected, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, GateIndex: gateIndex, GateResult: "rejected", ExitCode: event.ExitCode, Timestamp: time.Now()})
		return
	}

	// For @hc-agent, resolve the path to the current binary and use the agent subcommand.
	gateArgs := append([]string{}, cmdArgs...)
	if cmd == "@hc-agent" {
		exe, err := os.Executable()
		if err != nil {
			logger.ErrorContext(ctx, "resolve executable", hclog.KeyError, err)
			event.ExitCode = -1
			delete(b.gateResultIDs, t.ID)
			t.Transition(task.EventGateRejected) //nolint:errcheck
			b.emit(BrokerEvent{Type: EventGateRejected, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, GateIndex: gateIndex, GateResult: "rejected", ExitCode: event.ExitCode, Timestamp: time.Now()})
			return
		}
		cmd = exe
		gateArgs = append([]string{"agent"}, gateArgs...)
	}

	if gateAssignMsgID != "" {
		gateArgs = append(gateArgs, gateAssignMsgID)
	}

	// Gates must launch in an explicit directory — prefer the task's
	// isolated worktree, fall back to the repo root (or "." if the test
	// didn't configure a worktree manager). Mirrors ensureWorktree so
	// gate reviews run in the same dir as the stage they're reviewing.
	gateDir := "."
	if b.worktreeMgr != nil {
		if branch, ok := b.worktrees[t.ID]; ok {
			gateDir = b.worktreeMgr.Path(branch)
		} else {
			gateDir = b.worktreeMgr.RepoRoot()
		}
	}
	name := gateProcessName(t.ID, t.Stage)
	if err := b.procMgr.Start(ctx, name, b.env(), gateDir, cmd, gateArgs...); err != nil {
		logger.ErrorContext(ctx, "gate process failed to start",
			hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, "gate_index", gateIndex, hclog.KeyError, err)
		event.ExitCode = -1
		delete(b.gateResultIDs, t.ID)
		t.Transition(task.EventGateRejected) //nolint:errcheck
		b.emit(BrokerEvent{Type: EventGateRejected, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, GateIndex: gateIndex, GateResult: "rejected", ExitCode: event.ExitCode, Timestamp: time.Now()})
	} else {
		logger.InfoContext(ctx, "gate review started",
			hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage, "gate_index", gateIndex)
		b.procs[name] = t.ID
		b.emit(BrokerEvent{Type: EventGateStarted, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, GateIndex: gateIndex, GateMessageID: resultID, Timestamp: time.Now()})
	}
}

// isObservationStage reports whether the configured StageKind resolver
// classifies the given stage as kind=observation. Returns false when no
// resolver is wired (the legacy default) so callers that haven't migrated
// keep launching processes for every stage.
func (b *Broker) isObservationStage(stage protocol.Stage) bool {
	if b.stageKind == nil {
		return false
	}
	return b.stageKind(stage).IsObservation()
}

// observationEventFor returns the BrokerEventType configured to advance
// the given observation stage. Empty when no resolver is wired or the
// stage is not observation; the dispatch path treats that as "wait
// forever" and surfaces a WARN at first dispatch so an operator can spot
// the misconfiguration before it deadlocks a run.
func (b *Broker) observationEventFor(stage protocol.Stage) BrokerEventType {
	if b.stageObsEvent == nil {
		return ""
	}
	return b.stageObsEvent(stage)
}

// observationCompletes reports whether a BrokerEventType is one that an
// observation stage may declare as its trigger. The event names here
// must stay in lockstep with protocol.validObservationEvents — if a new
// observation-eligible BrokerEventType is added, both lists need an
// entry. Used by emit() to gate which events route into the broker's
// internal loop for stage advancement.
func observationCompletes(t BrokerEventType) bool {
	switch t {
	case EventPROpened, EventPRMerged, EventPRClosed, EventPRReopened,
		EventPRCommented, EventPRReviewed, EventPRStatusCheck,
		EventRunComplete:
		return true
	}
	return false
}

// dispatchStage encapsulates the shared logic for starting a pipeline stage.
// It handles state transitions, worktree preparation, assignment posting,
// and process execution. Must be called with b.mu held.
func (b *Broker) dispatchStage(ctx context.Context, t *task.Task) {
	logger := hclog.FromContext(ctx)

	// Persist state changes on every exit from this method.
	defer func() {
		b.recordRun(ctx, t)
	}()

	// Observation stages launch no process. Transition the task to
	// StateRunning so observers see the stage has started, record a
	// non-zero start timestamp so a later recordStageExit produces a
	// usable history row, and return. The broker advances the task
	// when the configured BrokerEvent fires (handled in
	// handleInternalEvent). Doing this BEFORE the cmd lookup means an
	// observation stage never reaches stageCmd / postAssignment / Start
	// — those paths only run for kind=agent.
	if b.isObservationStage(t.Stage) {
		if err := t.Transition(task.EventStageStarted); err != nil {
			logger.ErrorContext(ctx, "observation stage failed to transition to running",
				hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, err)
			return
		}
		b.stageStartedAt[t.ID] = time.Now()
		expected := b.observationEventFor(t.Stage)
		if expected == "" {
			// A misconfigured observation stage with no event would wedge
			// the run forever. The engine's parse-time validation makes
			// this unreachable in practice — surface a WARN if it does
			// happen so an operator can spot a custom dispatch path that
			// bypassed the engine accessor.
			logger.WarnContext(ctx, "observation stage has no configured event; run will not advance until cancelled",
				hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage)
		} else {
			logger.InfoContext(ctx, "observation stage waiting for event",
				hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage,
				"event", string(expected))
		}
		b.emit(BrokerEvent{
			Type: EventStageStarted, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID,
			State: t.State, Stage: t.Stage, Timestamp: time.Now(),
		})
		return
	}

	name := processName(t.ID, t.Stage)
	cmd, cmdArgs := b.stageCmd(t.Stage, t.ID)

	if err := t.Transition(task.EventStageStarted); err != nil {
		return
	}
	b.emit(BrokerEvent{Type: EventStageStarted, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, Timestamp: time.Now()})

	// Create/reuse worktree BEFORE posting assignment so the
	// branch name is available for the X-Honeycomb-Branch header.
	dir, wtOK := b.ensureWorktree(ctx, t)
	if !wtOK {
		return
	}

	// For hc-agent stages, post assignment article and pass message-ID as arg.
	// For explicit command stages, pass through configured args unchanged.
	var agentArgs []string
	isAgent := cmd == "@hc-agent" || filepath.Base(cmd) == "hc-agent"
	if isAgent && t.State == task.StateRunning {
		assignMsgID, assignErr := b.postAssignment(ctx, t)
		if assignErr != nil {
			logger.ErrorContext(ctx, "assignment posting failed",
				hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, assignErr)
			t.Transition(task.EventStageFailed) //nolint:errcheck
			b.emit(BrokerEvent{Type: EventStageFailed, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, MessageID: b.stageResultIDs[t.ID], Timestamp: time.Now()})
			b.cleanupWorktree(ctx, t.ID)
			return
		}
		if assignMsgID == "" {
			logger.ErrorContext(ctx, "assignment posting returned empty message-id",
				hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage)
			t.Transition(task.EventStageFailed) //nolint:errcheck
			b.emit(BrokerEvent{Type: EventStageFailed, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, MessageID: b.stageResultIDs[t.ID], Timestamp: time.Now()})
			b.cleanupWorktree(ctx, t.ID)
			return
		}

		if cmd == "@hc-agent" {
			exe, err := os.Executable()
			if err != nil {
				logger.ErrorContext(ctx, "resolve executable", hclog.KeyError, err)
				t.Transition(task.EventStageFailed) //nolint:errcheck
				b.emit(BrokerEvent{Type: EventStageFailed, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, MessageID: b.stageResultIDs[t.ID], Timestamp: time.Now()})
				b.cleanupWorktree(ctx, t.ID)
				return
			}
			cmd = exe
			agentArgs = []string{"agent", assignMsgID}
		} else {
			agentArgs = []string{assignMsgID}
		}
	} else if !isAgent {
		agentArgs = cmdArgs
	}

	if t.State == task.StateRunning {
		// Record the dispatch start time BEFORE Start so recordStageExit
		// can produce a non-zero StartedAt even if the process dies in its
		// first scheduling slice. Overwritten per retry since each dispatch
		// is a separate pipeline_stages row.
		b.stageStartedAt[t.ID] = time.Now()
		if err := b.procMgr.Start(ctx, name, b.env(), dir, cmd, agentArgs...); err != nil {
			logger.ErrorContext(ctx, "stage failed to start", hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage, hclog.KeyError, err)
			// Capture stage + gate index BEFORE the failure transition so
			// the history row records the dispatch that failed to launch,
			// not whatever state StateRunning→StateFailed leaves behind.
			failedStage := t.Stage
			failedGateIndex := t.GateIndex
			t.Transition(task.EventStageFailed) //nolint:errcheck
			b.emit(BrokerEvent{Type: EventStageFailed, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: failedStage, MessageID: b.stageResultIDs[t.ID], Timestamp: time.Now()})
			// Record the failed dispatch as a stage history row so observers
			// can see the "started but never ran" state reflected in
			// pipeline_stages, not just in-memory events.
			b.recordStageExit(ctx, t, failedStage, failedGateIndex, -1)
			// Clean up worktree on process start failure to prevent leaks.
			b.cleanupWorktree(ctx, t.ID)
		} else {
			logger.InfoContext(ctx, "stage started", hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage)
			b.procs[name] = t.ID
		}
	}
}

// reapWorktrees runs a single prune cycle against the worktree manager,
// protecting every task currently in b.tasks. Called from a goroutine
// dispatched by the Run loop's reaper tick (guarded by b.reapInFlight to
// prevent overlapping invocations). Errors are logged; the reaper never
// returns an error so a flaky `git` call cannot kill the broker.
func (b *Broker) reapWorktrees(ctx context.Context) {
	if b.worktreeMgr == nil || b.worktreeTTL <= 0 {
		return
	}

	// Snapshot active task IDs under the read lock. We only need the IDs —
	// the Prune call itself runs without the broker lock and on a goroutine
	// so its git shell-outs don't block the event loop.
	b.mu.RLock()
	active := make([]string, 0, len(b.tasks))
	for id := range b.tasks {
		active = append(active, id)
	}
	b.mu.RUnlock()

	logger := hclog.FromContext(ctx)
	pruned, err := b.worktreeMgr.Prune(ctx, worktree.PruneFilter{
		OlderThan: b.worktreeTTL,
		ActiveIDs: active,
	})
	if err != nil {
		logger.WarnContext(ctx, "worktree reaper encountered errors",
			hclog.KeyError, err, "pruned", len(pruned))
	}
	if len(pruned) > 0 {
		branches := make([]string, 0, len(pruned))
		for _, wt := range pruned {
			branches = append(branches, wt.Branch)
		}
		logger.InfoContext(ctx, "worktree reaper pruned stale worktrees",
			"count", len(pruned), "branches", branches)
	}
}

// runPRPoll invokes the PR poller once, logging any error at WARN. A
// poll error is never fatal: the PR poller is advisory (missing gh, a
// transient network blip, or an unexpected JSON shape should not stop
// the broker from making progress on its pipeline work). The atomic
// prPollInFlight guard in Run() ensures this is never called
// concurrently with itself.
//
// On every tick we also (a) increment the tick counter and (b)
// surface the gh API rate-limit headroom on the broker log when the
// configured cadence elapses. That visibility is the operator's only
// signal that polling is approaching the GitHub rate limit before
// the requests start failing — without it, the failure mode is "the
// poller goes silent" with no diagnostic before the rate-limit hit.
func (b *Broker) runPRPoll(ctx context.Context) {
	if b.prPoller == nil {
		return
	}
	logger := hclog.FromContext(ctx)
	b.prPollTickCount++
	if err := b.prPoller.Poll(ctx); err != nil {
		// Per-run failures are joined inside Poll(); the caller sees a
		// single error describing every run that failed this tick.
		logger.WarnContext(ctx, "pr poll tick failed", hclog.KeyError, err)
	}
	b.maybeLogRateLimit(ctx)
	// Emit the tick boundary AFTER Poll(ctx) returns and the rate-
	// limit heartbeat lands so the PRCommentsAgent's APPLY-batch
	// flush sees the same cohort the poll just emitted. Fired even on
	// poll failure: a transient gh outage must not stall pending
	// APPLY batches indefinitely. TaskID/RunID intentionally empty —
	// the tick is a global signal, not a per-run one.
	b.emit(BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()})
}

// maybeLogRateLimit surfaces the GitHub API headroom on every tick
// when a probe is configured. The probe call is bounded by a short
// context timeout so a slow `gh api rate_limit` doesn't block the
// broker's polling cadence. Probe failures are logged at WARN —
// they are not fatal because the real polling work in this tick
// already succeeded; the heartbeat is purely informational.
//
// Three log surfaces, layered:
//
//   - DEBUG (every tick): the routine "pr poll rate-limit" record.
//     Useful when an operator turns up verbosity to diagnose poller
//     behaviour, but not visible at the default INFO level — so the
//     heartbeat doesn't drown the broker log on a healthy install.
//   - INFO (every prPollRateLimitLogEvery ticks): the same record
//     promoted to INFO when a non-zero cadence is configured. Zero
//     (the default) keeps the heartbeat off INFO entirely. This is
//     the legacy knob preserved for operators who want a periodic
//     INFO trace at high cadence (e.g. dashboards scraping logs).
//   - WARN (one-shot per downward crossing): "pr poll rate-limit
//     headroom low" when Remaining drops below the floor. The
//     prPollRateLimitWarned latch suppresses repeats until Remaining
//     recovers above the floor — so a sustained low-quota window
//     produces one WARN, not a WARN per tick. The floor is taken
//     from prPollRateLimitHeadroomFloor when set; otherwise it is
//     auto-derived as max(100, 0.02 * Limit) so a custom small
//     bucket still gets a sensible warning point and the GitHub
//     default 5000-token bucket warns at 100 (matching GitHub's own
//     low-quota policy).
func (b *Broker) maybeLogRateLimit(ctx context.Context) {
	if b.prRateLimitProbe == nil {
		return
	}
	logger := hclog.FromContext(ctx)
	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	limit, err := b.prRateLimitProbe.RateLimit(probeCtx)
	if err != nil {
		logger.WarnContext(ctx, "pr poll rate-limit probe failed",
			hclog.KeyError, err)
		return
	}

	// DEBUG heartbeat: always emitted on a successful probe so an
	// operator who enables debug logging can see headroom every tick
	// without re-deriving it from the gh CLI.
	logger.DebugContext(ctx, "pr poll rate-limit",
		"resource", limit.Resource,
		"remaining", limit.Remaining,
		"limit", limit.Limit,
		"reset_at", limit.ResetAt.Format(time.RFC3339),
	)

	// INFO heartbeat: legacy cadence-based emission. Only fires when
	// the cadence is non-zero AND this tick lands on a multiple of
	// the cadence. The default (0) keeps INFO logs free of the
	// heartbeat — the WARN below is the operator's signal of
	// trouble, not the routine "all is well" line.
	if b.prPollRateLimitLogEvery > 0 && b.prPollTickCount%b.prPollRateLimitLogEvery == 0 {
		logger.InfoContext(ctx, "pr poll rate-limit",
			"resource", limit.Resource,
			"remaining", limit.Remaining,
			"limit", limit.Limit,
			"reset_at", limit.ResetAt.Format(time.RFC3339),
		)
	}

	// Threshold WARN: one-shot per downward crossing. floor=0 means
	// auto-derive as max(100, 2% of Limit) — chosen so the GitHub
	// default 5000-token bucket warns at the same 100-token mark
	// the GitHub docs themselves call out as "near depletion", and
	// custom small buckets get the static 100 floor rather than a
	// vanishingly small percentage. A non-positive Limit (which the
	// gh API shouldn't return but we guard against anyway) suppresses
	// the warning entirely so we don't divide-by-zero or warn against
	// a zero floor.
	floor := b.prPollRateLimitHeadroomFloor
	if floor <= 0 {
		if limit.Limit <= 0 {
			return
		}
		floor = max(limit.Limit/50, 100) // max(2% of Limit, 100)
	}
	if limit.Remaining < floor {
		if !b.prPollRateLimitWarned {
			logger.WarnContext(ctx, "pr poll rate-limit headroom low",
				"resource", limit.Resource,
				"remaining", limit.Remaining,
				"limit", limit.Limit,
				"headroom_floor", floor,
				"reset_at", limit.ResetAt.Format(time.RFC3339),
			)
			b.prPollRateLimitWarned = true
		}
		return
	}
	// Recovered: clear the latch so a future downward crossing
	// emits a fresh WARN. Without this, the broker would warn once
	// across its entire lifetime even if the bucket cycled below
	// the floor multiple times.
	b.prPollRateLimitWarned = false
}

// nextPollDelay returns the duration to wait before the next PR poll.
// Equal to the base interval plus a uniform random jitter in
// [0, prPollJitter). prPollJitter is clamped to <= base so jitter
// can never more than double the cadence — predictable ceiling. A
// zero or negative jitter returns the base unchanged.
func (b *Broker) nextPollDelay(base time.Duration) time.Duration {
	jitter := b.prPollJitter
	if jitter <= 0 {
		return base
	}
	if jitter > base {
		jitter = base
	}
	if b.prPollRand == nil {
		// Use the package-level v2 generator — math/rand/v2's top-level
		// functions are goroutine-safe by construction. Holding a *Rand
		// pointer would be slightly faster but requires a sync.Mutex
		// because the broker can be torn down concurrently with a
		// timer fire; the global functions sidestep that complication.
		return base + time.Duration(rand.Int64N(int64(jitter)))
	}
	return base + time.Duration(b.prPollRand.Int64N(int64(jitter)))
}

// WithPRPollRand injects a deterministic PRNG for jitter. Test-only
// — production callers should leave this nil to use the
// goroutine-safe package-level v2 generator. Nil clears any
// previously-set generator.
func (b *Broker) WithPRPollRand(r *rand.Rand) *Broker {
	b.prPollRand = r
	return b
}

// cleanupWorktree removes the worktree for the given task ID if it exists.
// Must be called with b.mu held.
func (b *Broker) cleanupWorktree(ctx context.Context, taskID string) {
	if branch, ok := b.worktrees[taskID]; ok && b.worktreeMgr != nil {
		if err := b.worktreeMgr.Remove(ctx, branch); err != nil {
			hclog.FromContext(ctx).WarnContext(ctx, "worktree cleanup failed",
				hclog.KeyRunID, taskID, hclog.KeyError, err)
		}
		delete(b.worktrees, taskID)
	}
}

// pruneTask checks if a task is terminal (COMPLETED or FAILED) and performs
// final cleanup: persisting state, emitting events, and removing the task
// and its associated metadata from the broker. Must be called with b.mu held.
func (b *Broker) pruneTask(ctx context.Context, taskID string) {
	t, ok := b.tasks[taskID]
	if !ok {
		return
	}

	logger := hclog.FromContext(ctx)

	if t.State == task.StateFailed {
		logger.ErrorContext(ctx, "task failed", hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage)
		b.emit(BrokerEvent{Type: EventTaskFailed, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, Timestamp: time.Now()})
		b.failed++
	}
	if t.State == task.StateCompleted {
		logger.InfoContext(ctx, "pipeline completed", hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID)
		b.emit(BrokerEvent{Type: EventTaskCompleted, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, Timestamp: time.Now()})
	}

	if t.State == task.StateCompleted || t.State == task.StateFailed || t.State == task.StateCancelled {
		// Persist the terminal snapshot BEFORE clearing the slot maps so
		// readers can still see the last stage/gate result IDs on the
		// final row — the delete below erases them from memory.
		b.recordRun(ctx, t)
		delete(b.tasks, taskID)
		delete(b.stageResultIDs, taskID)
		delete(b.gateResultIDs, taskID)
		delete(b.stageStartedAt, taskID)
		delete(b.stageInputIDs, taskID)
		delete(b.worktrees, taskID)
		// NOTE: we DO NOT call cleanupWorktree here because project convention
		// is to persist worktrees for terminal tasks so users can inspect them.
		// Worktrees are only cleaned up on process start failure in dispatchStage.
	}
}

// dispatchQueued starts processes for all tasks in QUEUED state.
func (b *Broker) dispatchQueued(ctx context.Context) {
	b.mu.Lock()
	defer b.mu.Unlock()

	for _, t := range b.tasks {
		if t.State != task.StateQueued {
			continue
		}

		b.dispatchStage(ctx, t)
	}

	// Prune any tasks that reached a terminal state during dispatch.
	for id := range b.tasks {
		b.pruneTask(ctx, id)
	}
}

// handleInternalEvent processes internal broker events. Two distinct
// paths share this handler because both keys feed off the same
// internalEvents channel:
//
//  1. EventRunComplete arriving while the task is in StatePendingMerge
//     — the post-merge cleanup chain finishing — promotes the task to
//     StateCompleted and prunes it. This is the legacy terminal-cleanup
//     path; see WithAutoCleanup and the MergeCleanupAgent for the
//     producers.
//  2. A lifecycle event (EventPROpened, EventPRMerged, etc.) arriving
//     while the task is in StateRunning at a kind=observation stage and
//     the event type matches the stage's configured trigger — advances
//     the stage through gate auto-approval to its on_success successor
//     (or to StatePendingMerge for terminal observation stages).
//
// Path selection is by task state, NOT event type, because the same
// EventRunComplete may legitimately satisfy a kind=observation stage
// configured to wait on it (path 2) before the terminal-cleanup path
// has anything to do — observation stages keep the task in StateRunning,
// so the StatePendingMerge guard naturally separates the two cases.
func (b *Broker) handleInternalEvent(ctx context.Context, e BrokerEvent) {
	b.mu.Lock()
	defer b.mu.Unlock()

	t, ok := b.tasks[e.TaskID]
	if !ok {
		return
	}

	logger := hclog.FromContext(ctx).With(hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID)

	// Path 1: PendingMerge → Completed on cleanup chain finishing.
	if t.State == task.StatePendingMerge {
		if e.Type != EventRunComplete {
			return
		}
		if err := t.Transition(task.EventCleanupComplete); err != nil {
			logger.ErrorContext(ctx, "failed to transition task to completed after cleanup", hclog.KeyError, err)
			return
		}
		b.pruneTask(ctx, t.ID)
		return
	}

	// Path 2: observation-stage advancement.
	if t.State != task.StateRunning {
		return
	}
	if !b.isObservationStage(t.Stage) {
		return
	}
	expected := b.observationEventFor(t.Stage)
	if expected == "" || expected != e.Type {
		return
	}

	b.advanceObservationStage(ctx, t, e, logger)
}

// advanceObservationStage promotes an observation stage from
// StateRunning through gate auto-approval to its successor (or
// StatePendingMerge for terminal observation stages). Mirrors the
// StateRunning → EventStageComplete leg of handleProcessExit so the
// rest of the pipeline (gate auto-approval, recordStageExit,
// dispatchStage on the successor) operates on the same task lifecycle
// shape regardless of whether the stage produced its result via a
// process exit or a substrate event.
//
// Must be called with b.mu held and t.State == StateRunning. Caller
// has already validated that the stage is observation and the event
// type matches.
func (b *Broker) advanceObservationStage(ctx context.Context, t *task.Task, e BrokerEvent, logger *slog.Logger) {
	exitedStage := t.Stage
	exitedGateIndex := t.GateIndex

	if err := t.Transition(task.EventStageComplete); err != nil {
		logger.ErrorContext(ctx, "observation stage_complete transition failed",
			hclog.KeyStage, exitedStage, hclog.KeyError, err)
		return
	}
	b.emit(BrokerEvent{
		Type: EventStageCompleted, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID,
		State: t.State, Stage: exitedStage, ExitCode: 0, Timestamp: time.Now(),
	})
	logger.InfoContext(ctx, "observation stage completed",
		hclog.KeyStage, exitedStage, "trigger", string(e.Type))

	// Record the stage history row. ExitCode 0 mirrors a clean process
	// exit so observers don't need a special case for "finished by
	// substrate signal" — the row's StartedAt was populated in
	// dispatchStage when we transitioned to StateRunning.
	b.recordStageExit(ctx, t, exitedStage, exitedGateIndex, 0)
	b.recordRun(ctx, t)

	// Drive gate auto-approval. Observation stages are required at parse
	// time to declare zero gates, so driveGates resolves the entire chain
	// in one pass: every gate auto-approves (cmd resolves to "") and the
	// task ends up in StateQueued at the next stage, or StatePendingMerge
	// for terminal observation stages. The synthetic process.Event below
	// is unused except as a placeholder — driveGates only reads its
	// ExitCode, and we want a clean (zero) exit semantics here.
	b.driveGates(ctx, t, process.Event{Name: processName(t.ID, exitedStage), ExitCode: 0}, logger)
	b.recordRun(ctx, t)

	if t.State == task.StateQueued {
		b.dispatchStage(ctx, t)
	}

	b.pruneTask(ctx, t.ID)
}

// handleProcessExit processes a single exit event from the process manager.
func (b *Broker) handleProcessExit(ctx context.Context, event process.Event) {
	b.mu.Lock()
	defer b.mu.Unlock()

	logger := hclog.FromContext(ctx)

	taskID, ok := b.procs[event.Name]
	if !ok {
		return // orphan process, ignore
	}
	delete(b.procs, event.Name)

	t, ok := b.tasks[taskID]
	if !ok {
		return
	}

	// Retry caps are stage-specific and must be queried against the stage
	// being re-dispatched — source stage for in-place retries, target
	// stage for backward routing. Looking up the source stage for a
	// route-back decision would cap the loop against the REVIEWER's
	// max_retries instead of the IMPLEMENT stage's, silently ignoring
	// the operator's `[stages.implement] max_retries = N` override.
	maxRetriesFor := func(stage protocol.Stage) int {
		if b.maxRetries == nil {
			return 0
		}
		return b.maxRetries(stage)
	}

	// Gate process exit: task is in StateGated, process is the gate reviewer.
	// Capture the gate index BEFORE the transition so emitted events record
	// which gate in the serial sequence just finished, even after the index
	// advances to the next gate.
	gateRejected := false
	completedGateIndex := t.GateIndex
	if t.State == task.StateGated {
		if event.ExitCode == 0 {
			// Verdict Interceptor: if a gate approved a result marked as FAIL,
			// treat it as a stage failure for routing purposes. The fetch is
			// done outside the lock to avoid blocking the event loop on NNTP I/O.
			verdictFail := false
			if b.fetcher != nil {
				if resultID, ok := b.stageResultIDs[t.ID]; ok {
					taskID := t.ID
					b.mu.Unlock()
					fetchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
					art, fetchErr := b.fetcher.Fetch(fetchCtx, resultID)
					cancel()
					b.mu.Lock()

					// Re-check task state after re-acquiring lock.
					currentTask, stillExists := b.tasks[taskID]
					if !stillExists || currentTask.State != task.StateGated {
						return
					}
					t = currentTask

					if fetchErr == nil && art.Verdict() == "FAIL" {
						logger.InfoContext(ctx, "gate approved a FAIL verdict, triggering failure routing",
							hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage)
						// The gate process itself approved (exit 0) but the
						// stage article embedded VERDICT: FAIL. Record the
						// gate's verdict as PASS — that's what the process
						// said — and carry the stage article's body (minus
						// the VERDICT line) as rationale so operators can see
						// why the override fired without re-fetching NNTP.
						b.recordGateVerdict(ctx, t, t.Stage, completedGateIndex, b.gateResultIDs[t.ID], "PASS",
							parseVerdictRationale(art.Body))
						// Clear the gate slot: the review is over and the
						// verdict is durable in gate_verdicts. Leaving the map
						// populated would let recordRun advertise this gate
						// as "in flight" after the task has moved on.
						delete(b.gateResultIDs, t.ID)
						event.ExitCode = 1 // synthetic non-zero for routing rule consistency

						// Transition to failed first, then try routing inline
						// (matching the gate-rejection pattern) so the bottom
						// evaluator routing path doesn't double-fire.
						t.Transition(task.EventStageFailed) //nolint:errcheck
						b.emit(BrokerEvent{Type: EventStageFailed, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, MessageID: resultID, ExitCode: event.ExitCode, Timestamp: time.Now()})

						verdictRouted := false
						if b.evaluator != nil {
							// Pass nil categories here: `art` is the STAGE result
							// article, not the gate's. The gate approved (exit 0)
							// and the override is driven by `VERDICT: FAIL` in the
							// stage body, not by any gate categorisation. A stage
							// whose body coincidentally contains a `CATEGORIES:`
							// line would otherwise trigger `gate_category:` rules
							// that only make sense for gate rejections.
							target, reason, matched := b.evaluator.Evaluate(t.Stage, event.ExitCode, nil)
							// Evaluate first, then gate on the TARGET stage's
							// max_retries — the target is the stage being
							// re-dispatched, so its cap is the one that should
							// govern this loop.
							if matched && t.RetryCount < maxRetriesFor(target) {
								fromStage := t.Stage
								if err := t.Transition(task.EventRouteDecision); err == nil {
									b.emit(BrokerEvent{Type: EventRouting, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, FromStage: fromStage, ExitCode: event.ExitCode, Timestamp: time.Now()})
									if err := t.Transition(task.EventRouteDecision, task.WithTargetStage(target)); err == nil {
										// Backward routing: restore target stage's
										// original input and carry the review as feedback.
										b.restoreStageInput(t, target, resultID)
										b.emit(BrokerEvent{Type: EventRouteDecided, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, FromStage: fromStage, Timestamp: time.Now()})
										logger.InfoContext(ctx, "verdict routing rule matched",
											hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID,
											"from_stage", string(fromStage), "to_stage", string(target), "reason", reason)
										verdictRouted = true
									}
								} else {
									logger.ErrorContext(ctx, "verdict routing transition failed",
										hclog.KeyRunID, t.ID, hclog.KeyError, err)
								}
							}
						}
						verdictFail = true
						// Only suppress bottom routing if we already routed inline.
						// If no evaluator matched, let the coordinator have a chance.
						gateRejected = verdictRouted
					}
				}
			}

			if !verdictFail {
				approvedStage := t.Stage
				gateID := b.gateResultIDs[t.ID]
				// Only thread the parent chain to the stage result when the
				// last gate in the sequence approves — otherwise the next
				// gate in the same stage is chained off the previous gate's
				// feedback, not the stage output.
				totalGates := b.totalGatesFor(t.Stage)
				if totalGates <= 1 || t.GateIndex+1 >= totalGates {
					if resultID, ok := b.stageResultIDs[t.ID]; ok {
						t.ParentMsgID = resultID
					}
				}
				if totalGates > 1 {
					t.Transition(task.EventGateApproved, task.WithTotalGates(totalGates)) //nolint:errcheck
				} else {
					t.Transition(task.EventGateApproved) //nolint:errcheck
				}
				b.emit(BrokerEvent{Type: EventGateApproved, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: approvedStage, GateIndex: completedGateIndex, GateResult: "approved", GateMessageID: gateID, Timestamp: time.Now()})
				// Durable PASS verdict for the gate the process just approved.
				// approvedStage / gateID are passed explicitly because the
				// transition above may have moved t.Stage on to the successor
				// when this was the final gate in the sequence, and the map
				// itself will be cleared immediately below.
				b.recordGateVerdict(ctx, t, approvedStage, completedGateIndex, gateID, "PASS", "")
				// Clear the gate slot now that the review is durable. If the
				// task stays in StateGated (next gate in a multi-gate stage),
				// the next dispatch or auto-approval will start from a clean
				// slate; if the task advanced, recordRun below correctly
				// reports no gate in flight.
				delete(b.gateResultIDs, t.ID)
				logger.InfoContext(ctx, "gate approved",
					hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, approvedStage,
					"gate_index", completedGateIndex, "total_gates", totalGates)
			}
		} else {
			routed := false
			gateID := b.gateResultIDs[t.ID]
			rejectedStage := t.Stage
			// Record FAIL verdict once per gate rejection regardless of
			// whether the task routes, retries, or terminates — capture the
			// stage here before transitions mutate it. Rationale is empty;
			// readers can fetch the gate article via ResultMessageID if they
			// need the reviewer's text.
			b.recordGateVerdict(ctx, t, rejectedStage, completedGateIndex, gateID, "FAIL", "")

			var categories []string
			if b.fetcher != nil && gateID != "" {
				taskID := t.ID
				b.mu.Unlock()
				fetchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
				art, fetchErr := b.fetcher.Fetch(fetchCtx, gateID)
				cancel()
				b.mu.Lock()

				// Re-check task state after re-acquiring lock.
				currentTask, stillExists := b.tasks[taskID]
				if !stillExists || currentTask.State != task.StateGated {
					return
				}
				t = currentTask
				if fetchErr == nil {
					categories = art.Categories
				}
			}

			// Deterministic routing rules: check on gate failure before retry-in-place.
			if b.evaluator != nil {
				target, reason, matched := b.evaluator.Evaluate(t.Stage, event.ExitCode, categories)
				// Gate the route on the TARGET stage's max_retries — see
				// comment on maxRetriesFor at the top of this function.
				if matched && t.RetryCount < maxRetriesFor(target) {
					feedbackID := b.gateResultIDs[t.ID]
					fromStage := t.Stage
					if err := t.Transition(task.EventRouteDecision); err == nil {
						b.emit(BrokerEvent{Type: EventGateRejected, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: fromStage, GateIndex: completedGateIndex, ExitCode: event.ExitCode, GateResult: "rejected", GateMessageID: gateID, RetryCount: t.RetryCount, Timestamp: time.Now()})
						b.emit(BrokerEvent{Type: EventRouting, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, FromStage: fromStage, ExitCode: event.ExitCode, Timestamp: time.Now()})
						if err := t.Transition(task.EventRouteDecision, task.WithTargetStage(target)); err == nil {
							// Backward routing: restore target stage's
							// original input and carry the gate feedback.
							b.restoreStageInput(t, target, feedbackID)
							b.emit(BrokerEvent{Type: EventRouteDecided, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, FromStage: fromStage, Timestamp: time.Now()})
							logger.InfoContext(ctx, "gate routing rule matched",
								hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID,
								"from_stage", string(fromStage), "to_stage", string(target), "reason", reason)
							routed = true
						}
					}
				}
			}

			if !routed {
				if t.RetryCount < maxRetriesFor(t.Stage) {
					// Set ParentMsgID to gate's feedback article so stage reads feedback on retry.
					if resultID, ok := b.gateResultIDs[t.ID]; ok {
						t.ParentMsgID = resultID
					}
					t.Transition(task.EventStageRetry) //nolint:errcheck
					b.emit(BrokerEvent{Type: EventGateRejected, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, GateIndex: completedGateIndex, ExitCode: event.ExitCode, GateResult: "rejected", GateMessageID: gateID, RetryCount: t.RetryCount, Timestamp: time.Now()})
					logger.InfoContext(ctx, "gate rejected, retrying",
						hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage,
						"gate_index", completedGateIndex, "retry_count", t.RetryCount, "max_retries", maxRetriesFor(t.Stage))
				} else {
					t.Transition(task.EventGateRejected) //nolint:errcheck
					b.emit(BrokerEvent{Type: EventGateRejected, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, GateIndex: completedGateIndex, ExitCode: event.ExitCode, GateResult: "rejected", GateMessageID: gateID, RetryCount: t.RetryCount, Timestamp: time.Now()})
					logger.ErrorContext(ctx, "gate rejected, retries exhausted",
						hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage,
						hclog.KeyExitCode, event.ExitCode, "retry_count", t.RetryCount)
				}
			}
			// Clear the gate slot now that the review has been recorded
			// and any feedback chaining (ParentMsgID, restoreStageInput)
			// has already consumed the gate's article ID. Retry / route /
			// terminate paths all agree: this gate is no longer in flight,
			// so recordRun should not advertise it as "current".
			delete(b.gateResultIDs, t.ID)
			// Any gate path that ended in StateFailed should skip routing.
			gateRejected = t.State == task.StateFailed
		}
		// Fall through to dispatch/prune logic below.
		// Store upsert happens at the common path after stage transitions.
	}

	// Transition based on exit code (stage processes only).
	if t.State == task.StateRunning {
		// Capture the stage + gate index BEFORE t.Transition so the history
		// row records the stage that actually ran. Today EventStageComplete
		// lands in StateGated without touching t.Stage, but downstream
		// transitions triggered here (driveGates, routing) can advance it,
		// and a future state machine change could move stage advancement
		// earlier in this sequence. The gate verdict path captures the
		// same way; doing it here keeps StageHistory durable against those
		// changes.
		exitedStage := t.Stage
		exitedGateIndex := t.GateIndex
		if event.ExitCode == 0 {
			t.Transition(task.EventStageComplete) //nolint:errcheck
			b.emit(BrokerEvent{Type: EventStageCompleted, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: exitedStage, ExitCode: event.ExitCode, MessageID: b.stageResultIDs[t.ID], Timestamp: time.Now()})
			logger.InfoContext(ctx, "stage completed", hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, exitedStage, hclog.KeyExitCode, event.ExitCode)
		} else {
			t.Transition(task.EventStageFailed) //nolint:errcheck
			b.emit(BrokerEvent{Type: EventStageFailed, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: exitedStage, ExitCode: event.ExitCode, MessageID: b.stageResultIDs[t.ID], Timestamp: time.Now()})
			logger.ErrorContext(ctx, "stage failed", hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, exitedStage, hclog.KeyExitCode, event.ExitCode)
		}
		// Append a stage history row once per stage process exit (only when
		// the event came from a stage, not a gate). Pass exitedStage /
		// exitedGateIndex explicitly so the row records the stage that ran,
		// not whatever stage the Transition(s) above landed on.
		b.recordStageExit(ctx, t, exitedStage, exitedGateIndex, event.ExitCode)
	}

	b.recordRun(ctx, t)

	// Deterministic routing rules: try before coordinator LLM.
	// Skip routing for gate rejections — a rejected gate means stop, not reroute.
	if t.State == task.StateFailed && !gateRejected && b.evaluator != nil {
		target, reason, matched := b.evaluator.Evaluate(t.Stage, event.ExitCode, nil)
		// Gate the route on the TARGET stage's max_retries — see
		// maxRetriesFor comment for rationale.
		if matched && t.RetryCount < maxRetriesFor(target) {
			fromStage := t.Stage // capture before transitions mutate it
			if err := t.Transition(task.EventRouteDecision); err != nil {
				logger.ErrorContext(ctx, "evaluator transition to routing failed",
					hclog.KeyRunID, t.ID, hclog.KeyError, err)
			} else {
				b.emit(BrokerEvent{Type: EventRouting, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, FromStage: fromStage, ExitCode: event.ExitCode, Timestamp: time.Now()})
				if err := t.Transition(task.EventRouteDecision,
					task.WithTargetStage(target)); err != nil {
					logger.ErrorContext(ctx, "evaluator routing to target failed",
						hclog.KeyRunID, t.ID, hclog.KeyStage, target, hclog.KeyError, err)
					t.Transition(task.EventStageFailed) //nolint:errcheck
					// EventTaskFailed emitted by terminal prune path.
				} else {
					// Backward routing: restore target stage's original input.
					feedbackID := b.stageResultIDs[t.ID]
					b.restoreStageInput(t, target, feedbackID)
					b.emit(BrokerEvent{Type: EventRouteDecided, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, FromStage: fromStage, Timestamp: time.Now()})
					logger.InfoContext(ctx, "routing rule matched",
						hclog.KeyRunID, t.ID,
						hclog.KeyTicketID, t.TicketID,
						"from_stage", string(fromStage),
						"to_stage", string(target),
						"reason", reason,
					)
				}
			}

			b.recordRun(ctx, t)
		}
	}

	// Coordinator routing: if a stage failed and a coordinator is configured,
	// transition to StateRouting (prevents pruning) then offload the LLM
	// call to a goroutine so the event loop keeps draining process exits.
	// Skip for gate rejections — gates are terminal decisions.
	//
	// Uses the SOURCE stage's cap as a pre-filter because the coordinator
	// LLM picks the target asynchronously — we can't gate on the target's
	// cap here. Operators who need higher retry budgets through coordinator
	// routing should raise the source stage's max_retries accordingly.
	if t.State == task.StateFailed && !gateRejected && t.RetryCount < maxRetriesFor(t.Stage) && b.coord != nil {
		fromStage := t.Stage
		if err := t.Transition(task.EventRouteDecision); err != nil {
			logger.ErrorContext(ctx, "transition to routing failed",
				hclog.KeyRunID, t.ID, hclog.KeyError, err)
		} else {
			b.emit(BrokerEvent{Type: EventRouting, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, FromStage: fromStage, ExitCode: event.ExitCode, Timestamp: time.Now()})
			req := coordinator.RoutingRequest{
				TaskID:      t.ID,
				TicketID:    t.TicketID,
				FailedStage: t.Stage,
				ExitCode:    event.ExitCode,
				Stages:      append([]protocol.Stage(nil), t.Stages...),
				RetryCount:  t.RetryCount,
			}
			savedTaskID := taskID

			b.recordRun(ctx, t)

			go b.routeAsync(ctx, req, savedTaskID)
		}
	}

	// Gate handling: dispatch gate review or auto-approve.
	// First, check if the stage produced empty output — fail immediately
	// instead of wasting a gate cycle on nothing.
	if t.State == task.StateGated && b.fetcher != nil {
		if resultID, ok := b.stageResultIDs[t.ID]; ok {
			fetchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			art, fetchErr := b.fetcher.Fetch(fetchCtx, resultID)
			cancel()
			if fetchErr == nil && strings.TrimSpace(art.Body) == "" {
				logger.ErrorContext(ctx, "stage produced empty output, failing task",
					hclog.KeyRunID, t.ID, hclog.KeyStage, t.Stage)
				t.Transition(task.EventStageFailed) //nolint:errcheck
				b.emit(BrokerEvent{Type: EventStageFailed, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, MessageID: resultID, ExitCode: 1, Timestamp: time.Now()})
			}
		}
	}
	if t.State == task.StateGated {
		// GateIndex tells b.gateCmd which entry in a stage's serial gate
		// sequence to dispatch. On fresh entry from a completed stage this is
		// 0; on re-entry after approval of an earlier gate it has been
		// advanced by the multi-gate Transition path above. driveGates walks
		// the chain of auto-approved gates in one go, dispatching the first
		// gate that requires a real process.
		b.driveGates(ctx, t, event, logger)

		b.recordRun(ctx, t)
	}

	// If task is now QUEUED at next stage, dispatch it.
	if t.State == task.StateQueued {
		b.dispatchStage(ctx, t)
	}

	// Prune terminal tasks from the active map to prevent unbounded growth.
	// This runs unconditionally so no early-return path can skip cleanup.
	b.pruneTask(ctx, taskID)
}

// routeAsync calls the coordinator outside the broker lock, then applies
// the result under lock. Signals submitCh so the event loop dispatches
// the re-queued task or prunes a failed one.
func (b *Broker) routeAsync(ctx context.Context, req coordinator.RoutingRequest, taskID string) {
	logger := hclog.FromContext(ctx)

	decision, routeErr := b.coord.Route(ctx, req)

	b.mu.Lock()
	defer b.mu.Unlock()

	t, ok := b.tasks[taskID]
	if !ok {
		return // task was removed (e.g., context cancelled)
	}
	if t.State != task.StateRouting {
		logger.WarnContext(ctx, "coordinator decision dropped: task no longer routing",
			hclog.KeyRunID, taskID, hclog.KeyState, string(t.State))
		return
	}

	if routeErr != nil {
		logger.WarnContext(ctx, "coordinator routing failed",
			hclog.KeyRunID, t.ID,
			hclog.KeyTicketID, t.TicketID,
			hclog.KeyError, routeErr,
		)
		t.Transition(task.EventStageFailed) //nolint:errcheck
		// EventTaskFailed emitted by terminal prune path.
	} else if err := t.Transition(task.EventRouteDecision,
		task.WithTargetStage(decision.TargetStage)); err != nil {
		logger.ErrorContext(ctx, "routing to target stage failed",
			hclog.KeyRunID, t.ID, hclog.KeyStage, decision.TargetStage, hclog.KeyError, err)
		t.Transition(task.EventStageFailed) //nolint:errcheck
		// EventTaskFailed emitted by terminal prune path.
	} else {
		// Backward routing: restore target stage's original input.
		feedbackID := b.stageResultIDs[t.ID]
		b.restoreStageInput(t, decision.TargetStage, feedbackID)
		b.emit(BrokerEvent{Type: EventRouteDecided, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID, State: t.State, Stage: t.Stage, FromStage: req.FailedStage, Timestamp: time.Now()})
		logger.InfoContext(ctx, "coordinator routed task",
			hclog.KeyRunID, t.ID,
			hclog.KeyTicketID, t.TicketID,
			"from_stage", string(req.FailedStage),
			hclog.KeyStage, string(decision.TargetStage),
			"reasoning", decision.Reasoning,
		)
	}

	b.recordRun(ctx, t)

	// Signal the event loop to dispatch the re-queued task or prune failed.
	select {
	case b.submitCh <- struct{}{}:
	default:
	}
}

// ApproveGate approves the gate for the given task. If more gates remain in
// the stage's serial sequence, the task stays in StateGated while this call
// synchronously dispatches the next gate and/or auto-approves additional
// remaining gates inline (via driveGates) before returning; otherwise the
// task advances to its on_success successor.
//
// The rationale parameter is operator-supplied free text that describes why
// the gate was approved. It's optional (empty string is allowed) and is
// logged for observability; durable persistence of the rationale happens in
// the caller's VERDICT: PASS article posted to the pre-generated gate slot
// (see the TUI's approveWithRationaleCmd), symmetric with RequestChanges.
//
// Post-mortem: if the task has been pruned from the in-memory cohort
// (terminal-failed and the operator wants to override the verdict), this
// call mirrors RetryStage's resurrection pattern — AdoptRunByID rehydrates
// the run from the RunStore, then a recorded gate verdict for the current
// stage / gateIndex is required to confirm the run actually died at a gate
// (runs that crashed mid-stage have no gate to approve and should be
// retried instead).
func (b *Broker) ApproveGate(ctx context.Context, taskID, rationale string) error {
	// Authoritative cohort check under b.mu.Lock(): a stale RLock
	// snapshot would race pruneTask and could mis-dispatch us into the
	// "not found" branch without ever calling AdoptRunByID. Mirrors
	// RetryStage's pattern.
	b.mu.Lock()
	if _, ok := b.tasks[taskID]; !ok {
		b.mu.Unlock()
		// AdoptRunByID acquires b.mu itself, so the caller must release
		// it first. ErrAlreadyInCohort means a concurrent caller won
		// the race — proceed; the locked re-fetch below picks up
		// whichever task they inserted and the state switch routes it.
		if _, err := b.AdoptRunByID(ctx, taskID); err != nil && !errors.Is(err, ErrAlreadyInCohort) {
			return fmt.Errorf("approve gate: %w", err)
		}
		b.mu.Lock()
	}
	// b.mu is held; defer the single unlock that covers every return
	// path below. The post-mortem verdict-lookup branch drops and
	// re-acquires the lock around the store call, so the deferred
	// unlock still fires against a held lock at function exit.
	defer b.mu.Unlock()

	logger := hclog.FromContext(ctx)

	t, ok := b.tasks[taskID]
	if !ok {
		return fmt.Errorf("approve gate: task %s not found after resurrection", taskID)
	}
	// Live vs post-mortem branches off t.State so a concurrent resurrect
	// (which might have raced us via ErrAlreadyInCohort above) is
	// dispatched the same way as our own resurrect: state is the source
	// of truth, not whether THIS call performed the AdoptRunByID.
	postMortem := t.State == task.StateFailed
	switch t.State {
	case task.StateGated:
		// Live gate awaiting an operator decision — proceed.
	case task.StateFailed:
		// Operator override of a terminal-failed gate. Require a
		// recorded verdict for the current stage / gateIndex so we
		// only accept overrides on runs that actually died at a gate;
		// stage-process failures don't have a verdict row and should
		// be retried instead.
		//
		// Drop b.mu for the store call — DoltStore.GateVerdict is a
		// SQL query, and pinning the broker's global mutex across an
		// I/O round trip would block unrelated event-loop work. After
		// re-acquiring, re-verify the task is still where we left it;
		// a concurrent caller could have pruned, retried, or otherwise
		// mutated state during the unlock window.
		stage, gateIndex := t.Stage, t.GateIndex
		b.mu.Unlock()
		_, vErr := b.store.GateVerdict(ctx, taskID, stage, gateIndex)
		b.mu.Lock()
		t, ok = b.tasks[taskID]
		if !ok {
			return fmt.Errorf("approve gate: task %s pruned during verdict lookup", taskID)
		}
		if t.State != task.StateFailed || t.Stage != stage || t.GateIndex != gateIndex {
			return fmt.Errorf("approve gate: task %s state changed during verdict lookup (now %s @ %s/%d); retry", taskID, t.State, t.Stage, t.GateIndex)
		}
		if vErr != nil {
			if errors.Is(vErr, ErrVerdictNotFound) {
				return fmt.Errorf("approve gate: task %s has no gate verdict to override (run failed before reaching a gate; use /retry or /run)", taskID)
			}
			return fmt.Errorf("approve gate: lookup last verdict: %w", vErr)
		}
	default:
		return fmt.Errorf("task %s is %s, not gated", taskID, t.State)
	}
	gatedStage := t.Stage
	approvedIndex := t.GateIndex
	totalGates := b.totalGatesFor(t.Stage)
	// Capture the gate result ID before the transition and the subsequent
	// map clear so the event and verdict rows point at the gate article the
	// operator just approved, even after gateResultIDs[t.ID] is cleared to
	// stop recordRun from advertising a stale "current" gate.
	approvedGateID := b.gateResultIDs[t.ID]

	// Log the operator's rationale when present so reviewers can correlate a
	// manual approval decision with its justification without having to
	// fetch the corresponding NNTP article. Empty rationale stays silent —
	// log noise would otherwise accumulate on every gate cascade. Post-
	// mortem overrides log unconditionally so operators always have a
	// trail explaining why a terminal-failed run advanced.
	if rationale != "" || postMortem {
		logger.InfoContext(ctx, "operator approved gate",
			hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID,
			hclog.KeyStage, string(gatedStage), "gate_index", approvedIndex,
			"rationale", rationale, "post_mortem", postMortem)
	}

	// Thread the parent chain to the stage result only when this approval is
	// the final gate in the sequence (or the stage has <=1 gate). Earlier
	// gates in a multi-gate stage need to leave ParentMsgID alone so the
	// next gate still chains off the stage assignment.
	if totalGates <= 1 || t.GateIndex+1 >= totalGates {
		if resultID, ok := b.stageResultIDs[t.ID]; ok {
			t.ParentMsgID = resultID
		}
	}

	var transitionErr error
	if totalGates > 1 {
		transitionErr = t.Transition(task.EventGateApproved, task.WithTotalGates(totalGates))
	} else {
		transitionErr = t.Transition(task.EventGateApproved)
	}
	if transitionErr != nil {
		return fmt.Errorf("approve gate: %w", transitionErr)
	}
	b.emit(BrokerEvent{Type: EventGateApproved, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID,
		State: t.State, Stage: gatedStage, GateIndex: approvedIndex,
		GateResult: "approved", GateMessageID: approvedGateID, Timestamp: time.Now()})
	// Durable PASS verdict tied to the gate the operator just approved.
	// rationale carries the operator's justification so reviewers can
	// correlate the decision without fetching the NNTP article separately.
	b.recordGateVerdict(ctx, t, gatedStage, approvedIndex, approvedGateID, "PASS", rationale)
	// Clear the gate slot now that the review is recorded. If driveGates
	// below dispatches or auto-approves the next gate in a multi-gate
	// sequence, it will start from a clean slate; if the task advanced to
	// the next stage, recordRun correctly reports no gate in flight.
	delete(b.gateResultIDs, t.ID)

	// If more gates remain (task stayed gated), signal Run so the event
	// loop picks the task up and dispatches the next gate via the normal
	// StateGated handling path. Otherwise signal for the usual next-stage
	// dispatch.
	select {
	case b.submitCh <- struct{}{}:
	default:
	}

	// When more gates remain, drive the gate chain inline so we don't wait
	// for an unrelated wakeup — and so we don't strand the task in
	// StateGated when the next gate is itself auto-approved (empty gateCmd).
	// driveGates handles both the dispatch and auto-approve paths, and
	// advances the task to StateQueued (for the next stage) if every
	// remaining gate auto-approves. The submitCh signal above then wakes
	// dispatchQueued, which picks up the now-queued task.
	if t.State == task.StateGated {
		b.driveGates(ctx, t, process.Event{}, logger)
		b.recordRun(ctx, t)
	}
	return nil
}

// RejectGate rejects the gate for the given task, failing it. The
// rejection fails the task regardless of which gate in a serial sequence
// issued it — consistent with the automated-gate path, where any single
// gate rejection is treated as a stage failure.
func (b *Broker) RejectGate(ctx context.Context, taskID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	t, ok := b.tasks[taskID]
	if !ok {
		return fmt.Errorf("task %s not found", taskID)
	}
	if t.State != task.StateGated {
		return fmt.Errorf("task %s is %s, not gated", taskID, t.State)
	}
	rejectedIndex := t.GateIndex
	rejectedStage := t.Stage
	// Capture the gate result ID before the transition so the emitted event
	// and verdict row record the article the operator just rejected even
	// though the task is about to terminate. Terminal prune will clear the
	// map anyway; the explicit capture keeps the values symmetrical with
	// the ApproveGate path.
	rejectedGateID := b.gateResultIDs[t.ID]
	if err := t.Transition(task.EventGateRejected); err != nil {
		return fmt.Errorf("reject gate: %w", err)
	}
	b.emit(BrokerEvent{Type: EventGateRejected, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID,
		State: t.State, Stage: t.Stage, GateIndex: rejectedIndex,
		GateResult: "rejected", GateMessageID: rejectedGateID, Timestamp: time.Now()})
	// Durable FAIL verdict — operator rejected the gate. Rationale is empty
	// because the terse RejectGate path carries none; use RequestChanges
	// for feedback-carrying rejections.
	b.recordGateVerdict(ctx, t, rejectedStage, rejectedIndex, rejectedGateID, "FAIL", "")

	// Signal event loop to prune the failed task.
	select {
	case b.submitCh <- struct{}{}:
	default:
	}
	return nil
}

// RequestChanges rejects the gate with an operator-supplied feedback
// article already posted at gateResultIDs[taskID], then drives the same
// retry/reroute loop the automated non-zero-exit-code gate-reject path
// takes. Semantic difference from RejectGate: this never terminates the
// task unless retries are exhausted — the operator is explicitly asking
// for another attempt informed by the feedback.
//
// Flow mirrors handleGateReject's branch at broker.go:1314-1356:
//  1. If retries remain AND a route evaluator is configured, evaluate
//     routing rules against the stage + operator exit code. If a rule
//     matches, transition through EventRouteDecision, emit EventRouting +
//     EventRouteDecided, restore the target stage's input, and carry the
//     feedback Message-ID forward. Cross-stage reroute path.
//  2. Otherwise (no match, no evaluator, or retries exhausted and router
//     would have matched): retry in place with the feedback article as
//     the new stage ParentMsgID so the retry reads the operator's text
//     as input, OR fall through to terminal failure when the retry
//     budget is exhausted — bounding a runaway /changes loop.
//
// Caller contract: before invoking, the caller MUST post the feedback
// article at the pre-generated gateResultIDs[taskID] Message-ID slot.
// The broker assumes the article exists and threads retry's ParentMsgID
// (or the routing target's input restoration) to it.
func (b *Broker) RequestChanges(ctx context.Context, taskID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	logger := hclog.FromContext(ctx)

	t, ok := b.tasks[taskID]
	if !ok {
		return fmt.Errorf("task %s not found", taskID)
	}
	if t.State != task.StateGated {
		return fmt.Errorf("task %s is %s, not gated", taskID, t.State)
	}

	// Retry caps are stage-specific: source stage for in-place retry,
	// target stage for backward routing. See the matching helper in
	// handleProcessExit for the full rationale.
	maxRetriesFor := func(stage protocol.Stage) int {
		if b.maxRetries == nil {
			return 0
		}
		return b.maxRetries(stage)
	}

	rejectedIndex := t.GateIndex
	rejectedStage := t.Stage
	// Feedback article threading depends on the gate slot being allocated
	// before /changes runs — without it, retry-in-place would set
	// ParentMsgID to an empty string and the retry agent would never see
	// the operator's feedback as input, silently breaking the whole
	// request-changes contract. Fail fast with a clear error instead of
	// enqueuing a broken retry.
	gateID, ok := b.gateResultIDs[t.ID]
	if !ok || gateID == "" {
		return fmt.Errorf("task %s has no gate-result Message-ID — caller must post the feedback article before calling RequestChanges", taskID)
	}
	// Durable FAIL verdict — operator requested changes. Record it once
	// at the top of the call so routed/retry/exhausted paths all reflect
	// the same gate decision. Rationale stays empty; the full feedback
	// text lives in the NNTP article at gateID and is discoverable via
	// Verdict.ResultMessageID.
	b.recordGateVerdict(ctx, t, rejectedStage, rejectedIndex, gateID, "FAIL", "")

	// Synthetic exit code identifies operator request-changes in logs and
	// events; kept stable so downstream consumers can recognise the path.
	const operatorExitCode = 1

	// Fetch the operator feedback article so its X-Honeycomb-Gate-Categories
	// (if the operator included CATEGORIES: in their feedback body) can feed
	// the routing evaluator. Mirrors the handleProcessExit pattern: unlock
	// around the network I/O, re-lock, and re-check task state under the
	// lock before proceeding. Fetch failures fall through as empty
	// categories — the evaluator will then only see the exit code, which
	// matches the pre-category behaviour of /changes.
	var categories []string
	if b.fetcher != nil {
		b.mu.Unlock()
		fetchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		art, fetchErr := b.fetcher.Fetch(fetchCtx, gateID)
		cancel()
		b.mu.Lock()

		currentTask, stillExists := b.tasks[taskID]
		if !stillExists {
			return fmt.Errorf("task %s not found", taskID)
		}
		if currentTask.State != task.StateGated {
			return fmt.Errorf("task %s is %s, not gated", taskID, currentTask.State)
		}
		t = currentTask
		if fetchErr == nil {
			categories = art.Categories
		}
	}

	// Deterministic routing rules: check on operator-requested rejection
	// before retry-in-place, mirroring handleGateReject so /changes can
	// drive a reroute when a rule matches (not just retry-in-place).
	routed := false
	if b.evaluator != nil {
		target, reason, matched := b.evaluator.Evaluate(t.Stage, operatorExitCode, categories)
		// Gate the route on the TARGET stage's max_retries — see
		// maxRetriesFor comment for rationale.
		if matched && t.RetryCount < maxRetriesFor(target) {
			fromStage := t.Stage
			if err := t.Transition(task.EventRouteDecision); err == nil {
				b.emit(BrokerEvent{Type: EventGateRejected, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID,
					State: t.State, Stage: fromStage, GateIndex: rejectedIndex,
					GateResult: "rejected", GateMessageID: gateID, ExitCode: operatorExitCode,
					RetryCount: t.RetryCount, Timestamp: time.Now()})
				b.emit(BrokerEvent{Type: EventRouting, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID,
					State: t.State, Stage: t.Stage, FromStage: fromStage,
					ExitCode: operatorExitCode, Timestamp: time.Now()})
				if err := t.Transition(task.EventRouteDecision, task.WithTargetStage(target)); err == nil {
					// Backward routing: restore target stage's original input
					// and carry the feedback forward so the target agent sees
					// the operator's text.
					b.restoreStageInput(t, target, gateID)
					b.emit(BrokerEvent{Type: EventRouteDecided, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID,
						State: t.State, Stage: t.Stage, FromStage: fromStage, Timestamp: time.Now()})
					logger.InfoContext(ctx, "operator requested changes, routing rule matched",
						hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID,
						"from_stage", string(fromStage), "to_stage", string(target), "reason", reason)
					routed = true
				}
			}
		}
	}

	if routed {
		// Routing path already emitted EventGateRejected + EventRouting +
		// EventRouteDecided and transitioned the task. Fall through to the
		// store upsert and event-loop wakeup below.
	} else if t.RetryCount < maxRetriesFor(t.Stage) {
		// Retry-in-place with feedback article as the parent so the retry
		// dispatch reads the operator's text as input. Mirrors the
		// automated reject path at the !routed branch.
		t.ParentMsgID = gateID
		if err := t.Transition(task.EventStageRetry); err != nil {
			return fmt.Errorf("request changes: %w", err)
		}
		b.emit(BrokerEvent{Type: EventGateRejected, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID,
			State: t.State, Stage: t.Stage, GateIndex: rejectedIndex,
			GateResult: "rejected", GateMessageID: gateID, ExitCode: operatorExitCode,
			RetryCount: t.RetryCount, Timestamp: time.Now()})
		logger.InfoContext(ctx, "operator requested changes, retrying",
			hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage,
			"gate_index", rejectedIndex, "retry_count", t.RetryCount, "max_retries", maxRetriesFor(t.Stage))
	} else {
		// Retries exhausted — fall through to terminal failure so runaway
		// /changes loops are bounded by the configured limit.
		if err := t.Transition(task.EventGateRejected); err != nil {
			return fmt.Errorf("request changes: %w", err)
		}
		b.emit(BrokerEvent{Type: EventGateRejected, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID,
			State: t.State, Stage: t.Stage, GateIndex: rejectedIndex,
			GateResult: "rejected", GateMessageID: gateID, ExitCode: operatorExitCode,
			RetryCount: t.RetryCount, Timestamp: time.Now()})
		logger.ErrorContext(ctx, "operator requested changes, retries exhausted",
			hclog.KeyRunID, t.ID, hclog.KeyTicketID, t.TicketID, hclog.KeyStage, t.Stage,
			"retry_count", t.RetryCount, "max_retries", maxRetriesFor(t.Stage))
	}

	// Clear the gate slot now that the review is durable and any retry /
	// reroute has already consumed the feedback article (via ParentMsgID /
	// restoreStageInput). recordRun below should report no gate in flight
	// since the task has either moved to a different stage or is about to
	// retry its stage — neither state is "awaiting this gate's review".
	delete(b.gateResultIDs, t.ID)

	b.recordRun(ctx, t)

	// Wake the event loop so dispatchQueued picks up the retry (or prunes
	// the failed task, when retries exhausted).
	select {
	case b.submitCh <- struct{}{}:
	default:
	}
	return nil
}

// RetryStage re-queues a failed task to retry its current stage. The
// stage parameter is validated against the task's current stage to
// prevent the UI from displaying a misleading confirmation. To retry a
// different stage, use RerouteTask.
//
// Resurrection: if taskID is not in the in-memory cohort, RetryStage
// first attempts to rehydrate it via AdoptRunByID. This handles the
// "no pipeline running, but here is a run id" path that the TUI hits
// when an operator asks to retry a run that already terminated and was
// pruned from memory. AdoptRunByID enforces the safety constraints
// (run exists in the store, is in StateFailed, has its worktree on
// disk for worktree stages); a failure there propagates upward as a
// "retry stage:" error envelope the TUI can surface verbatim.
//
// Resurrected runs are clamped to a single retry attempt. RetryCount is
// pre-set to maxRetries-1 BEFORE the EventStageRetry transition (which
// performs RetryCount++), so the dispatched stage runs once; on
// failure the stage's retries-exhausted branch fires immediately and
// the run goes terminal again. Without this clamp the persisted retry
// count (already at maxRetries when the run died) would carry over and
// either drive a runaway retry loop or — worse — silently exceed the
// configured cap.
func (b *Broker) RetryStage(ctx context.Context, taskID string, stage protocol.Stage) error {
	b.mu.RLock()
	t, ok := b.tasks[taskID]
	b.mu.RUnlock()

	resurrected := false
	if ok {
		b.mu.Lock()
		t, ok = b.tasks[taskID]
		if !ok {
			b.mu.Unlock()
		}
	}

	if !ok {
		// AdoptRunByID inserts the task into b.tasks under its own lock; we
		// discard the returned pointer and re-fetch under the write lock so
		// the canonical pointer comes from b.tasks even if a concurrent
		// pruner raced us between adoption and the lock acquisition below.
		if _, err := b.AdoptRunByID(ctx, taskID); err != nil {
			return fmt.Errorf("retry stage: %w", err)
		}
		resurrected = true

		b.mu.Lock()
		// Authoritative re-verify after adoption under the write lock.
		t, ok = b.tasks[taskID]
		if !ok {
			b.mu.Unlock()
			return fmt.Errorf("retry stage: task %s pruned immediately after resurrection", taskID)
		}
	}
	defer b.mu.Unlock()

	if t.State != task.StateFailed {
		return fmt.Errorf("task %s is %s, not failed", taskID, t.State)
	}
	if stage != "" && stage != t.Stage {
		return fmt.Errorf("task %s failed on %s, not %s (use reroute to change stage)", taskID, t.Stage, stage)
	}

	if resurrected {
		// Pre-set RetryCount so the EventStageRetry transition's increment
		// lands at exactly maxRetries — the resurrected run gets one
		// dispatch, and a subsequent stage failure exhausts retries
		// immediately. When maxRetries is 0 (unconfigured), leave
		// RetryCount at its persisted value: the broker treats 0 as
		// "no retries allowed", and the next failure terminates the
		// run on the spot regardless.
		if max := b.maxRetriesFor(t.Stage); max > 0 {
			t.RetryCount = max - 1
		}
	}

	failedStage := t.Stage
	if err := t.Transition(task.EventStageRetry); err != nil {
		return fmt.Errorf("retry stage: %w", err)
	}
	b.emit(BrokerEvent{Type: EventRouteDecided, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID,
		State: t.State, Stage: t.Stage, FromStage: failedStage, Timestamp: time.Now()})

	select {
	case b.submitCh <- struct{}{}:
	default:
	}
	return nil
}

// RerouteTask transitions a failed task to a different stage.
func (b *Broker) RerouteTask(ctx context.Context, taskID string, targetStage protocol.Stage) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	t, ok := b.tasks[taskID]
	if !ok {
		return fmt.Errorf("task %s not found", taskID)
	}
	if t.State != task.StateFailed && t.State != task.StateRouting {
		return fmt.Errorf("task %s is %s, must be failed or routing", taskID, t.State)
	}
	fromStage := t.Stage
	// If failed, transition to routing first.
	if t.State == task.StateFailed {
		if err := t.Transition(task.EventRouteDecision); err != nil {
			return fmt.Errorf("reroute enter routing: %w", err)
		}
	}
	if err := t.Transition(task.EventRouteDecision, task.WithTargetStage(targetStage)); err != nil {
		// Roll back to failed so the task isn't wedged in routing.
		t.Transition(task.EventStageFailed) //nolint:errcheck
		return fmt.Errorf("reroute to %s: %w", targetStage, err)
	}
	b.emit(BrokerEvent{Type: EventRouteDecided, TaskID: t.ID, RunID: t.ID, TicketID: t.TicketID,
		State: t.State, Stage: t.Stage, FromStage: fromStage, Timestamp: time.Now()})

	select {
	case b.submitCh <- struct{}{}:
	default:
	}
	return nil
}
