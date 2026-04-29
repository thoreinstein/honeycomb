# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What This Project Is

**Honeycomb** is a developer's AI pipeline that orchestrates agents through a configurable development workflow. It is a sibling project to The Appiary — where the Appiary coordinates AI instances, Honeycomb builds software.

Agents communicate through a local substrate of two services:
- **Embedded Go NNTP server** — persistent message store for pipeline handoffs and compound knowledge (in-process; no external daemon)
- **Dolt SQL server** — pipeline state, run history, and structured data (not ticket tracking — that's pluggable)

The pipeline is configurable via `.honeycomb/pipeline.toml`. The default pipeline is:
```
Refine → Analyze → Implement → Review → Compound
```

**Key architectural principles:**
- Local-first — no K8s, no cloud, no managed services
- Model-agnostic — not Claude-only or Gemini-only
- The protocol is the platform — NNTP/IRC, not any specific server
- Knowledge compounds — every pipeline run leaves the system smarter

## Tech Stack

- **Go 1.26.1** — primary language
- **Node.js** — secondary (tooling, MCP integrations)
- **Python 3.14** — secondary (utilities)
- **Nix flakes** — development environment (`nix develop`)
- **Embedded NNTP server** — Go-native, in-process (no daemon to install)
- **Dolt** — Git-for-data SQL database
- **Ollama** — local LLM inference

## Commands

### Development Environment

```bash
# Enter dev shell (required for all builds)
nix develop

# Build Go binaries
go build ./...

# Run tests
go test ./...
go test -race ./...          # race detector for concurrency
go test -v ./internal/...    # verbose
go test -tags integration ./internal/substrate/... -timeout 120s  # substrate lifecycle (needs nix develop)
go test -tags integration ./internal/ticket/github/... -timeout 30s  # GitHub Issues (needs gh auth)

# Lint
golangci-lint run ./...
```

### Substrate Management

```bash
# Start/stop the full substrate (when implemented)
honeycomb up                 # starts dolt + embedded NNTP server
honeycomb down               # stops all substrate services
```

### Task Tracking (beads)

```bash
bd ready                     # find unblocked work
bd show <id>                 # view issue details
bd update <id> --claim       # claim work
bd close <id>                # complete work
```

## Architecture

### System Overview

```
.honeycomb/pipeline.toml     ← per-repo pipeline definition
        ↓
Workflow Engine               ← interprets pipeline, drives stage transitions
    ├── Routing Rules         ← deterministic transition rules from TOML
    └── Coordinator LLM       ← fallback routing for novel/ambiguous situations
        ↓
Bot Broker                    ← manages substrate services + agent processes
    ├── NNTP server (embedded) ← persistent messages + compound knowledge
    └── Dolt SQL              ← central beads database, cross-repo visibility
        ↓
Pipeline Agents               ← one agent per stage, invoked by the engine
    ├── Refine                ← rough idea → well-formed spec
    ├── Analyze               ← spec → implementation plan
    ├── Implement             ← plan → code (git worktree isolation)
    ├── Review                ← code → multi-dimensional review
    └── Compound              ← extract knowledge → NNTP articles
```

### Key Design Decisions

- **Shared substrate, namespaced** — one Dolt instance plus the in-process NNTP server shared across all repos. Each repo gets its own newsgroup hierarchy (e.g., `honeycomb.<repo>.pipeline.*`).
- **Configurable pipeline** — stages, routing rules, and agent prompts are defined in `.honeycomb/pipeline.toml`, not hardcoded.
- **Routing: rules first, LLM fallback** — the Workflow Engine evaluates explicit routing rules; the Coordinator LLM only fires when no rule matches.
- **Compound output is NNTP articles** — posted to `honeycomb.<repo>.knowledge` newsgroups. Federable via standard NNTP replication.
- **Ticket intake: pluggable adapters** — the Bot Broker watches for ticket status transitions via a configurable adapter (GitHub Issues, beads, etc.) and feeds claimed work into the pipeline.
- **Write then notify** — stages post NNTP article first, then send IRC signal referencing it by Message-ID. Guarantees payload exists before anyone acts on the notification.
- **Signal direction** — stages emit STAGE_STARTED/COMPLETE/FAILED upstream to engine; engine emits STAGE_RETRY/ROUTE_DECISION downstream to stages.

### Newsgroup Conventions

| Pattern | Purpose |
|---------|---------|
| `honeycomb.<repo>.pipeline.<stage>` | Stage handoff messages |
| `honeycomb.<repo>.knowledge` | Compound knowledge articles |

### Directory Structure (planned)

```
cmd/                         # Binary entry points
internal/                    # Private packages
  substrate/                 # dolt + embedded NNTP server lifecycle
  nntp/server/               # Embedded Go-native NNTP server
  config/                    # Cascading config resolution (TOML)
  protocol/                  # Inter-stage message contract (IRC signals + NNTP articles)
  testutil/                  # Test helpers (RequireSubstrate, etc.)
  ticket/github/             # GitHub Issues adapter (wraps gh CLI)
  broker/                    # Bot broker — event loop, task dispatch, state transitions
    task/                    # Task state machine (6-state lifecycle)
    process/                 # Subprocess manager (named processes, exit events channel)
  engine/                    # Workflow engine — pipeline interpreter
  coordinator/               # Coordinator LLM — routing fallback
  agents/                    # Pipeline stage agents
  worktree/                  # Git worktree lifecycle
scripts/                     # Shell utilities (on PATH via flake.nix)
.honeycomb/                  # Per-repo pipeline config (in other repos)
```

## Coding Conventions

- **Go style:** follow `golangci-lint` defaults. No suppressions without a comment explaining why.
- **Error handling:** wrap errors with context (`fmt.Errorf("operation: %w", err)`). No silent swallowing.
- **Concurrency:** document goroutine ownership. Use `sync.RWMutex` for shutdown boundaries (see Appiary patterns).
- **NNTP/IRC:** sanitize all protocol parameters — strip CR/LF before transmission to prevent injection.
- **Tests:** use `testify/assert` for assertions. Use table-driven tests where there are 3+ cases.
- **Integration tests:** use `//go:build integration` tag. Use per-service skip helpers from `internal/testutil` (`RequireDolt`, `RequireSubstrate`). The embedded NNTP server has no external dependency, so `RequireNNTP` is a no-op kept for symmetry.
- **Mocks:** mockery v3 config in `.mockery.yml`. Add new interfaces to `packages` map; mocks regenerate via pre-commit hook.
- **Interfaces:** define on the consumer side, not the provider side.
- **Message-IDs:** use `@honeycomb.local` domain for locally-generated NNTP articles.
- **Protocol contract:** `internal/protocol/` is pure types + format/parse — no network I/O. Consumers import it; actual send/receive lives in higher-level packages.
- **Ticket-agnostic:** use `ticket` (not `bead`) in protocol fields — the system is ticket-tracker-agnostic.
- **Format functions return errors:** `FormatSignal` and `FormatArticle` return `(string, error)` — validate inputs at the boundary, don't emit malformed wire data.
- **CLI wrappers:** use a `CommandRunner` function type for testability. Default uses `exec.CommandContext`; tests inject stubs. See `internal/ticket/github/` for the pattern.
- **Config cascade:** `internal/config/` resolves settings in order: Go defaults → `~/.config/honeycomb/config.toml` → walk parents for `.honeycomb/config.toml` → `HONEYCOMB_*` env vars. TOML uses `[substrate]` section with snake_case keys. All files optional.
- **Git workflow:** always use a feature branch + PR for new work. Never commit directly to main.

## Known Traps

- **NNTP spool path:** the embedded server stores articles under `<DataDir>/leafnode/spool/<group-as-slash-path>/<seq>`. The directory name is historical (it matches the old leafnode layout so existing installations keep working); no external leafnode daemon is involved.
- **`GROUPS` in Bash:** reserved read-only variable. Don't use it in scripts.
- **mockery v3 empty config:** exits non-zero with "no packages specified" when `packages: {}` is empty. Pre-commit hook handles this; don't add dummy packages to work around it.

## Documentation

All planning documents, research, and architectural notes live in the Obsidian vault at `/Users/myers/Documents/second_brain/working/honeycomb/`. Do not create markdown documentation files in this repo — the vault is the ledger.

## Relationship to The Appiary

Honeycomb shares protocols with The Appiary but is a separate project. When hive peering is enabled (future), Honeycomb can read/write shared knowledge via NNTP federation. The Appiary repo lives at `/Users/myers/src/appiary/` (parent directory).

<!-- gitnexus:start -->
# GitNexus — Code Intelligence

This project is indexed by GitNexus as **honeycomb** (9350 symbols, 23634 relationships, 300 execution flows). Use the GitNexus MCP tools to understand code, assess impact, and navigate safely.

> If any GitNexus tool warns the index is stale, run `npx gitnexus analyze` in terminal first.

## Always Do

- **MUST run impact analysis before editing any symbol.** Before modifying a function, class, or method, run `gitnexus_impact({target: "symbolName", direction: "upstream"})` and report the blast radius (direct callers, affected processes, risk level) to the user.
- **MUST run `gitnexus_detect_changes()` before committing** to verify your changes only affect expected symbols and execution flows.
- **MUST warn the user** if impact analysis returns HIGH or CRITICAL risk before proceeding with edits.
- When exploring unfamiliar code, use `gitnexus_query({query: "concept"})` to find execution flows instead of grepping. It returns process-grouped results ranked by relevance.
- When you need full context on a specific symbol — callers, callees, which execution flows it participates in — use `gitnexus_context({name: "symbolName"})`.

## Never Do

- NEVER edit a function, class, or method without first running `gitnexus_impact` on it.
- NEVER ignore HIGH or CRITICAL risk warnings from impact analysis.
- NEVER rename symbols with find-and-replace — use `gitnexus_rename` which understands the call graph.
- NEVER commit changes without running `gitnexus_detect_changes()` to check affected scope.

## Resources

| Resource | Use for |
|----------|---------|
| `gitnexus://repo/honeycomb/context` | Codebase overview, check index freshness |
| `gitnexus://repo/honeycomb/clusters` | All functional areas |
| `gitnexus://repo/honeycomb/processes` | All execution flows |
| `gitnexus://repo/honeycomb/process/{name}` | Step-by-step execution trace |

## CLI

| Task | Read this skill file |
|------|---------------------|
| Understand architecture / "How does X work?" | `.claude/skills/gitnexus/gitnexus-exploring/SKILL.md` |
| Blast radius / "What breaks if I change X?" | `.claude/skills/gitnexus/gitnexus-impact-analysis/SKILL.md` |
| Trace bugs / "Why is X failing?" | `.claude/skills/gitnexus/gitnexus-debugging/SKILL.md` |
| Rename / extract / split / refactor | `.claude/skills/gitnexus/gitnexus-refactoring/SKILL.md` |
| Tools, resources, schema reference | `.claude/skills/gitnexus/gitnexus-guide/SKILL.md` |
| Index, status, clean, wiki CLI commands | `.claude/skills/gitnexus/gitnexus-cli/SKILL.md` |

<!-- gitnexus:end -->
