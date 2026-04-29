package config

import (
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// CoordinatorConfig holds settings for the coordinator LLM.
//
// MaxToolRounds and ToolCallTimeoutSeconds expose the chatter's tool-loop
// budget so an operator can grow it for legitimately complex multi-step
// prompts (compound knowledge synthesis, deep run audits) without editing
// the binary. Both knobs are validated to a sane range during Resolve so a
// misconfigured value can never start the daemon with a hung-tool budget
// or a one-round limit that effectively disables tool use.
//
// MaxToolRounds bounds the number of generate/tool-call iterations per
// chat turn — beyond this the chatter refuses to keep calling tools.
// Allowed range: 1..200.
//
// ToolCallTimeoutSeconds bounds each individual tool invocation,
// separately from the overall chat timeout (TimeoutSeconds). Allowed
// range: 1..300.
type CoordinatorConfig struct {
	Model                  string
	Endpoint               string
	APIKey                 string
	TimeoutSeconds         int
	SystemPromptPath       string
	ChatPromptPath         string
	MaxToolRounds          int
	ToolCallTimeoutSeconds int
}

// Coordinator validation bounds. Exported as constants so the wiring
// layer (cmd/hc) can reuse them in error messages and so tests can pin
// behaviour at the edges.
const (
	// MinCoordinatorMaxToolRounds is the smallest legal MaxToolRounds.
	// One round = one generate + one tool execution; lower than this
	// would never invoke a tool at all.
	MinCoordinatorMaxToolRounds = 1
	// MaxCoordinatorMaxToolRounds caps how generous the tool-loop budget
	// can grow before we treat it as a misconfiguration. Real prompts
	// settle well under this number; values above 200 almost always
	// indicate a typo or a model loop the operator wants to cap, not
	// uncap.
	MaxCoordinatorMaxToolRounds = 200
	// MinCoordinatorToolCallTimeoutSeconds is the smallest legal per-tool
	// timeout. Anything lower than 1s would race the tool start and
	// produce flaky deadline errors before the call can do useful work.
	MinCoordinatorToolCallTimeoutSeconds = 1
	// MaxCoordinatorToolCallTimeoutSeconds caps the per-tool timeout at
	// 5 minutes. The overall chat timeout (TimeoutSeconds) bounds total
	// turn duration; allowing a single tool to hold the budget for
	// longer would starve the rest of the conversation.
	MaxCoordinatorToolCallTimeoutSeconds = 300
)

// GitHubConfig holds settings for the local-first GitHub PR poller
// (hc-4ni.1). PollIntervalSeconds is the broker's nominal tick cadence;
// a hard floor is re-applied in the broker so a misconfigured value (0,
// negative, or sub-floor) cannot fire gh 10× per second. Zero means
// "use the broker's built-in default".
type GitHubConfig struct {
	// PollIntervalSeconds is the cadence between PR poll ticks. The
	// broker clamps values below its floor (5s) and substitutes a
	// 30s default when this is zero.
	PollIntervalSeconds int
	// JitterSeconds is the maximum per-tick random jitter added to the
	// base interval. Helps desynchronize polls when multiple honeycomb
	// instances share a GitHub token; zero disables jitter.
	JitterSeconds int
	// RateLimitLogEvery N means "emit an INFO heartbeat once per N
	// successful PR-poll ticks." Zero disables the INFO heartbeat
	// entirely — the default, because the broker now always emits a
	// per-tick DEBUG heartbeat (visible at -v / debug log level) and
	// a one-shot WARN when remaining headroom drops below a derived
	// floor, so the legacy INFO chatter is no longer needed for
	// operator awareness. Set this to N>0 only when you want a
	// periodic INFO trace at a specific cadence (e.g. for log
	// dashboards). Hard rate-limit failures continue to surface via
	// the poller's own error path regardless of this setting.
	RateLimitLogEvery int
}

// KnowledgeConfig holds substrate-level settings for the
// semantic-similarity prior-art retrieval feature. The per-stage
// "method" / "limit" / "types" knobs live in pipeline.toml; this
// section governs the substrate-shared embedding service and vector
// store location, which are not stage-specific.
//
// All fields are optional — an empty KnowledgeConfig leaves semantic
// retrieval disabled and the broker continues to use the recency
// path. Setting Endpoint and Model alone is enough to enable an
// OpenAI-compatible embedder (Ollama, LM Studio, OpenAI, Fireworks,
// …); StoreFile defaults to a sidecar under DataDir.
type KnowledgeConfig struct {
	// EmbedderEndpoint is the HTTP base URL of the embedding service.
	// Empty means "no embedder configured" — the searcher is not
	// constructed and semantic-method stages fall back to recency.
	// The pipeline wiring appends the standard "/v1/embeddings" path
	// when the operator supplies a host-only base URL (e.g.
	// "http://127.0.0.1:11434"); operators who need a non-standard
	// path can encode it directly in the URL and the embedder will
	// honour it verbatim.
	EmbedderEndpoint string
	// EmbedderModel is the embedding model name (e.g.
	// "nomic-embed-text", "text-embedding-3-small"). Empty disables
	// the searcher even when an endpoint is configured — operators
	// must opt into a specific model so a deployment never silently
	// picks one up the runtime happens to expose.
	EmbedderModel string
	// EmbedderAPIKey is the static bearer token sent in the
	// Authorization header on every embedding request. Optional:
	// local backends (Ollama, LM Studio) typically ignore the header,
	// while hosted providers (OpenAI, Fireworks) require it. When
	// EmbedderAPIKeyHelper is also set the helper takes precedence;
	// see KnowledgeConfig's package doc for the resolution order.
	EmbedderAPIKey string
	// EmbedderAPIKeyHelper is a shell command string used to obtain the API key. The embedder executes it once at construction time via sh -c <string> and trims trailing whitespace from stdout before use. This expects a POSIX-style shell environment; an empty helper falls back to EmbedderAPIKey. Because the helper is only evaluated once, rotated or expiring credentials are not refreshed automatically; refreshing requires restarting the process or changing the implementation. Helper output overrides the static key.
	EmbedderAPIKeyHelper string
	// StoreFile is the absolute path to the vector store's JSON
	// sidecar. Empty resolves to <DataDir>/knowledge/vectors.json.
	StoreFile string
}

// TicketConfig holds settings for the pluggable ticket-tracker
// backend. Backend selects which adapter the pipeline wires for
// ticket Fetch / Close / Create operations. Recognised values
// (case-insensitive, trimmed):
//
//   - "" (empty) — pipeline default. Today: "beads".
//   - "beads" — wrap the local `bd` CLI; ticket IDs are bd-shaped
//     (e.g. "hc-4ni.7").
//   - "github" — wrap the local `gh` CLI; ticket IDs are GitHub
//     issue numbers, prefixed with "gh-" (e.g. "gh-42") so the
//     pipeline's slug-based newsgroup naming and worktree paths
//     stay consistent across backends.
//
// Unknown values cause Resolve to return an error so a typo in
// config refuses to boot the daemon — selecting the wrong tracker
// would dispatch IDs at the wrong CLI and corrupt run state, which
// is worse than refusing to start.
type TicketConfig struct {
	// Backend names the ticket-tracker adapter the pipeline wires.
	// Empty falls back to the default at resolution time. See the
	// type-level doc for the recognised vocabulary.
	Backend string
}

// Recognised ticket backend identifiers. Exported so the wiring
// layer (cmd/hc) can branch on them without re-typing the strings,
// and so tests can pin behaviour to the canonical names.
const (
	// TicketBackendBeads selects the beads (`bd` CLI) adapter. This
	// is the historical default; an empty Backend resolves here.
	TicketBackendBeads = "beads"
	// TicketBackendGitHub selects the GitHub Issues (`gh` CLI)
	// adapter. Requires gh on PATH and an authenticated session.
	TicketBackendGitHub = "github"
)

// PRCommentsConfig holds settings for the PR Comments Agent's intake
// gates. Today the baseline-cutoff gate and the triager selector are
// configurable; future per-repo knobs (max iterations, label allow-lists)
// can extend this section without renaming.
type PRCommentsConfig struct {
	// BaselineCutoffWindow caps how far back a baseline-reset cohort
	// event may reach before the agent drops it on intake. Events
	// flagged BaselineResetCohort whose Timestamp predates the agent's
	// process start by more than this window are skipped with an INFO
	// log; non-cohort events and cohort events newer than the window
	// are unaffected. Zero disables the gate entirely (every cohort
	// event flows through), which an operator can opt into when they
	// want the agent to catch up after a long offline period. See
	// hc-4ni.20 for the production motivation: hc-4ni.17's gh-id
	// parser fix made the first successful poll re-emit every
	// historical comment on every still-tracked run.
	BaselineCutoffWindow time.Duration
	// Triager selects the Triager implementation the PR Comments
	// Agent uses to classify reviewer comments. Recognised values
	// (case-insensitive, trimmed):
	//
	//   - "" (empty) — pipeline default. Today: GenkitTriager when a
	//     coordinator model is configured, DeferTriager otherwise.
	//   - "genkit" — explicitly request the GenkitTriager. Falls back
	//     to DeferTriager when no coordinator model is configured.
	//   - "claude-cli" — shell out to the operator's `claude` CLI for
	//     each triage call. Requires the `claude` binary on PATH and an
	//     active Claude Code login. Selected when the operator wants
	//     subscription-billed triage instead of per-token API billing.
	//   - "defer" — force the conservative DeferTriager regardless of
	//     coordinator wiring. Useful for dry-runs.
	//
	// Unknown values fall back to the pipeline default at construction
	// time and surface a WARN in the startup log so operators notice the
	// typo without a hard boot failure.
	Triager string
}

// Config holds all settings for honeycomb services.
type Config struct {
	DataDir  string // Base directory for runtime data (~/.honeycomb)
	NNTPPort int    // Embedded NNTP server listen port
	DoltPort int    // Dolt SQL server listen port
	User     string // OS username (retained for legacy spool compat)
	DoltBin  string // Path to dolt binary
	// RepoRoot is the absolute path to the repository root — the directory
	// containing the .honeycomb/config.toml that was merged, or empty when
	// the resolver didn't find one (tests, greenfield invocations). Stored
	// so downstream consumers (the TUI header bar, for one) can derive a
	// display-worthy repo name without re-walking the filesystem.
	RepoRoot    string
	Coordinator CoordinatorConfig
	GitHub      GitHubConfig
	PRComments  PRCommentsConfig
	Knowledge   KnowledgeConfig
	Ticket      TicketConfig
}

// EnsureDataDirs creates the runtime data directory tree.
//
// The NNTP spool still lives at <DataDir>/leafnode/spool so existing
// installations keep working untouched — the embedded server walks the
// same layout on startup. The leafnode-specific bookkeeping dirs
// (leaf.node/, message.id/, interesting.groups/, …) and the seeded
// groupinfo file are no longer created; they were artefacts of the
// external daemon and the in-process server doesn't need them.
//
// The gocache/ and gomodcache/ subdirectories hold the Go build and
// module caches for agent-spawned processes. The broker pins GOCACHE
// and GOMODCACHE to these paths so stage processes never scribble a
// .gocache/ into the task's worktree — the worktree must stay clean so
// `git status` reflects only intentional code changes.
func (c *Config) EnsureDataDirs() error {
	dirs := []string{
		c.DataDir,
		filepath.Join(c.DataDir, "leafnode"),
		filepath.Join(c.DataDir, "leafnode", "spool"),
		filepath.Join(c.DataDir, "dolt", "data"),
		filepath.Join(c.DataDir, "gocache"),
		filepath.Join(c.DataDir, "gomodcache"),
	}
	for _, d := range dirs {
		if err := os.MkdirAll(d, 0700); err != nil {
			return fmt.Errorf("create dir %s: %w", d, err)
		}
	}
	return nil
}

type options struct {
	homeDir string
	workDir string
	envFunc func(string) string
}

// Option configures Resolve behavior.
type Option func(*options)

// WithHomeDir overrides the home directory (for testing).
func WithHomeDir(dir string) Option {
	return func(o *options) { o.homeDir = dir }
}

// WithWorkDir overrides the working directory for the parent walk (for testing).
func WithWorkDir(dir string) Option {
	return func(o *options) { o.workDir = dir }
}

// WithEnvFunc overrides os.Getenv (for testing).
func WithEnvFunc(fn func(string) string) Option {
	return func(o *options) { o.envFunc = fn }
}

// Resolve loads config from the cascade: defaults -> user TOML -> repo TOML -> env vars.
// Missing files at any layer are silently skipped.
func Resolve(opts ...Option) (*Config, error) {
	o := &options{envFunc: os.Getenv}
	for _, opt := range opts {
		opt(o)
	}

	home := o.homeDir
	if home == "" {
		var err error
		home, err = os.UserHomeDir()
		if err != nil {
			return nil, fmt.Errorf("resolve home dir: %w", err)
		}
	}

	workDir := o.workDir
	if workDir == "" {
		var err error
		workDir, err = os.Getwd()
		if err != nil {
			return nil, fmt.Errorf("resolve working dir: %w", err)
		}
	}

	// Layer 1: Go defaults.
	u, err := user.Current()
	if err != nil {
		return nil, fmt.Errorf("get current user: %w", err)
	}

	cfg := &Config{
		DataDir:  filepath.Join(home, ".honeycomb"),
		NNTPPort: 1119,
		DoltPort: 3307,
		User:     u.Username,
	}
	cfg.Coordinator.TimeoutSeconds = 30
	// Coordinator tool-loop budget defaults. Twenty rounds is enough
	// headroom for legitimately complex multi-step turns (compound
	// knowledge synthesis, deep run audits) while still catching a
	// runaway model loop in the same turn. Five seconds per tool keeps
	// pace with local NNTP/Dolt reads; operators with slower backends
	// can lift it via TOML/env, validated against the bounds above.
	cfg.Coordinator.MaxToolRounds = 20
	cfg.Coordinator.ToolCallTimeoutSeconds = 5
	// Rate-limit INFO heartbeat is OFF by default (N=0). The broker
	// always logs a per-tick DEBUG heartbeat and a one-shot WARN
	// when headroom dips below the auto-derived floor, so the legacy
	// INFO chatter is no longer needed for operator awareness — and
	// at the default 30s cadence it's pure log noise on a healthy
	// install. Operators who want a periodic INFO trace (e.g. for
	// dashboards scraping logs) can opt in via TOML or env override.
	cfg.GitHub.RateLimitLogEvery = 0
	// Baseline-cutoff defaults to one hour: long enough to forgive a
	// brief operator-initiated restart (the agent catches up on
	// activity it missed while down) but short enough to suppress the
	// "every comment ever made on every still-tracked PR" replay that
	// the hc-4ni.17 parser fix surfaced on Jim's box. Operators who
	// want a longer catch-up window override via TOML / env, and
	// setting the value to zero disables the gate entirely.
	cfg.PRComments.BaselineCutoffWindow = time.Hour
	// Ticket backend defaults to beads — historically the only
	// supported tracker, kept as the default so existing
	// installations boot unchanged when the new key is absent.
	// Operators select GitHub Issues by setting `[ticket] backend
	// = "github"` in TOML or HONEYCOMB_TICKET_BACKEND in the
	// environment.
	cfg.Ticket.Backend = TicketBackendBeads

	// Layer 2: User config (~/.config/honeycomb/config.toml).
	userConfigPath := filepath.Join(home, ".config", "honeycomb", "config.toml")
	if err := mergeFromTOML(cfg, userConfigPath); err != nil {
		return nil, fmt.Errorf("user config: %w", err)
	}

	// Layer 3: Repo config (walk parents for .honeycomb/config.toml).
	repoConfigPath := findRepoConfig(workDir)
	if repoConfigPath != "" {
		if err := mergeFromTOML(cfg, repoConfigPath); err != nil {
			return nil, fmt.Errorf("repo config: %w", err)
		}
		// RepoRoot is the directory that holds the .honeycomb/ dir — strip
		// the trailing "/.honeycomb/config.toml" from the match so the
		// stored path points at the repo, not the config file. Downstream
		// consumers (the TUI header bar) use filepath.Base on this to
		// render a "you are here" label.
		//
		// Normalise to an absolute path so the struct doc's "absolute path"
		// promise holds even when WithWorkDir was given a relative dir
		// (common in tests). filepath.Abs failing is genuinely unusual —
		// keep the un-normalised value so we don't lose the location
		// entirely, matching the "silently skip" posture of the other
		// cascade layers.
		repoRoot := filepath.Dir(filepath.Dir(repoConfigPath))
		if abs, err := filepath.Abs(repoRoot); err == nil {
			repoRoot = abs
		}
		cfg.RepoRoot = repoRoot
	}

	// Layer 4: Environment variable overrides.
	if err := applyEnvOverrides(cfg, o.envFunc); err != nil {
		return nil, err
	}

	// Resolve binary paths (env override or PATH lookup).
	if cfg.DoltBin == "" {
		cfg.DoltBin = resolveBin("dolt", "HONEYCOMB_DOLT_BIN", o.envFunc)
	}

	// Validate ports after all layers have merged.
	if err := validatePort("nntp_port", cfg.NNTPPort); err != nil {
		return nil, err
	}
	if err := validatePort("dolt_port", cfg.DoltPort); err != nil {
		return nil, err
	}

	// Validate coordinator tool-loop budget. We surface the breach with
	// the canonical TOML key so the operator can grep the message back
	// to the cascade layer they need to edit, regardless of whether the
	// value came from TOML or env.
	if err := validateRange(
		"coordinator.max_tool_rounds",
		cfg.Coordinator.MaxToolRounds,
		MinCoordinatorMaxToolRounds,
		MaxCoordinatorMaxToolRounds,
	); err != nil {
		return nil, err
	}
	if err := validateRange(
		"coordinator.tool_call_timeout_seconds",
		cfg.Coordinator.ToolCallTimeoutSeconds,
		MinCoordinatorToolCallTimeoutSeconds,
		MaxCoordinatorToolCallTimeoutSeconds,
	); err != nil {
		return nil, err
	}

	// Normalise ticket backend (TrimSpace + ToLower) before validation
	// so an operator's "GitHub" or " beads " survives — the wiring
	// layer keys off the canonical lower-case name.
	cfg.Ticket.Backend = strings.ToLower(strings.TrimSpace(cfg.Ticket.Backend))
	if cfg.Ticket.Backend == "" {
		cfg.Ticket.Backend = TicketBackendBeads
	}
	if err := validateTicketBackend(cfg.Ticket.Backend); err != nil {
		return nil, err
	}

	return cfg, nil
}

// validateRange returns an error when v is outside [min, max]. The name
// is reported verbatim so callers can choose a key string the operator
// will recognise from their TOML / env vocabulary.
func validateRange(name string, v, minVal, maxVal int) error {
	if v < minVal || v > maxVal {
		return fmt.Errorf("%s: %d out of range (%d-%d)", name, v, minVal, maxVal)
	}
	return nil
}

func validatePort(name string, port int) error {
	if port < 1 || port > 65535 {
		return fmt.Errorf("%s: port %d out of range (1-65535)", name, port)
	}
	return nil
}

func applyEnvOverrides(cfg *Config, getenv func(string) string) error {
	if err := envPort("HONEYCOMB_NNTP_PORT", &cfg.NNTPPort, getenv); err != nil {
		return err
	}
	if err := envPort("HONEYCOMB_DOLT_PORT", &cfg.DoltPort, getenv); err != nil {
		return err
	}
	if v := getenv("HONEYCOMB_DOLT_BIN"); v != "" {
		cfg.DoltBin = v
	}
	if v := getenv("HONEYCOMB_COORDINATOR_API_KEY"); v != "" {
		cfg.Coordinator.APIKey = v
	}
	// Tool-loop budget env overrides. We let the operator provide an
	// out-of-range value here and surface the violation in the post-merge
	// validateRange call, rather than rejecting it inline — that way the
	// error message uses the canonical config key (the same one the TOML
	// loader uses) instead of the env-var name, keeping the diagnostic
	// vocabulary consistent across cascade layers.
	if err := envInt("HONEYCOMB_COORDINATOR_MAX_TOOL_ROUNDS", &cfg.Coordinator.MaxToolRounds, getenv); err != nil {
		return err
	}
	if err := envInt("HONEYCOMB_COORDINATOR_TOOL_CALL_TIMEOUT_SECONDS", &cfg.Coordinator.ToolCallTimeoutSeconds, getenv); err != nil {
		return err
	}
	if v := getenv("HONEYCOMB_PR_COMMENTS_BASELINE_CUTOFF_WINDOW"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("HONEYCOMB_PR_COMMENTS_BASELINE_CUTOFF_WINDOW: invalid duration %q: %w", v, err)
		}
		if d < 0 {
			return fmt.Errorf("HONEYCOMB_PR_COMMENTS_BASELINE_CUTOFF_WINDOW: %s must be >= 0", v)
		}
		cfg.PRComments.BaselineCutoffWindow = d
	}
	// Triager selector: string-typed because the recognised vocabulary
	// is small and lives in the wiring layer (cmd/hc), not in config.
	// Unknown values are intentionally NOT rejected here — the pipeline
	// builder logs a WARN and falls back to the default so a typo
	// doesn't refuse to boot the daemon. The value is stored verbatim
	// here for symmetry with the TOML loader (mergeFromTOML), which
	// also surfaces the operator's choice raw; normalisation
	// (TrimSpace + ToLower) is the wiring layer's job in
	// cmd/hc.buildCommentTriager so the original input is preserved
	// for diagnostics.
	if v := getenv("HONEYCOMB_PR_COMMENTS_TRIAGER"); v != "" {
		cfg.PRComments.Triager = v
	}
	if v := getenv("HONEYCOMB_KNOWLEDGE_EMBEDDER_ENDPOINT"); v != "" {
		cfg.Knowledge.EmbedderEndpoint = v
	}
	if v := getenv("HONEYCOMB_KNOWLEDGE_EMBEDDER_MODEL"); v != "" {
		cfg.Knowledge.EmbedderModel = v
	}
	if v := getenv("HONEYCOMB_KNOWLEDGE_EMBEDDER_API_KEY"); v != "" {
		cfg.Knowledge.EmbedderAPIKey = v
	}
	if v := getenv("HONEYCOMB_KNOWLEDGE_EMBEDDER_API_KEY_HELPER"); v != "" {
		cfg.Knowledge.EmbedderAPIKeyHelper = v
	}
	if v := getenv("HONEYCOMB_KNOWLEDGE_STORE_FILE"); v != "" {
		cfg.Knowledge.StoreFile = v
	}
	if v := getenv("HONEYCOMB_TICKET_BACKEND"); v != "" {
		cfg.Ticket.Backend = v
	}
	return nil
}

// validateTicketBackend rejects unknown ticket backend identifiers
// after the cascade has finished merging. Centralised so TOML, env,
// and Go-default callers all share the same vocabulary check.
// Empty is treated as the default (beads) at resolution time, so it
// is normalised to the canonical name before validation rather than
// rejected here.
func validateTicketBackend(name string) error {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case TicketBackendBeads, TicketBackendGitHub:
		return nil
	default:
		return fmt.Errorf("ticket.backend: unknown backend %q (valid: %q, %q)",
			name, TicketBackendBeads, TicketBackendGitHub)
	}
}

func envPort(key string, dst *int, getenv func(string) string) error {
	v := getenv(key)
	if v == "" {
		return nil
	}
	port, err := strconv.Atoi(v)
	if err != nil {
		return fmt.Errorf("%s: invalid port %q: %w", key, v, err)
	}
	if port < 1 || port > 65535 {
		return fmt.Errorf("%s: port %d out of range (1-65535)", key, port)
	}
	*dst = port
	return nil
}

// envInt reads a non-port integer override. Range validation is the
// caller's responsibility — envInt only rejects unparseable input so
// every numeric knob in this package can share a single parser.
func envInt(key string, dst *int, getenv func(string) string) error {
	v := getenv(key)
	if v == "" {
		return nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fmt.Errorf("%s: invalid integer %q: %w", key, v, err)
	}
	*dst = n
	return nil
}

func resolveBin(name, envVar string, getenv func(string) string) string {
	if v := getenv(envVar); v != "" {
		return v
	}
	if path, err := exec.LookPath(name); err == nil {
		return path
	}
	return ""
}
