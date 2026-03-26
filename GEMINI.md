# Honeycomb Project Context

## What This Project Is

**Honeycomb** is a developer's AI pipeline that orchestrates agents through a configurable development workflow. It is a sibling project to The Appiary — where the Appiary coordinates AI instances, Honeycomb builds software.

The system runs on a local substrate of three services:
- **ngircd (IRC)** — real-time agent coordination
- **leafnode (NNTP)** — persistent message store for pipeline handoffs and compound knowledge
- **Dolt SQL server** — central issue/task database (beads) with cross-repo visibility

The pipeline is configurable via `.honeycomb/pipeline.toml`. The default pipeline:
```
Refine → Analyze → Implement → Review → Compound
```

## Tech Stack

- **Go 1.26.1** — primary language
- **Node.js** — secondary (tooling, MCP integrations)
- **Python 3.14** — secondary (utilities)
- **Nix flakes** — development environment (`nix develop`)
- **ngircd, leafnode, Dolt, Ollama** — substrate and inference

## Key Commands

```bash
nix develop                  # enter dev shell
go build ./...               # build
go test ./...                # test
golangci-lint run ./...      # lint
bd ready                     # find unblocked work
bd show <id>                 # view issue
bd update <id> --claim       # claim work
bd close <id>                # complete work
```

## Architecture

```
.honeycomb/pipeline.toml     ← per-repo pipeline definition
        ↓
Workflow Engine               ← interprets pipeline, drives transitions
    ├── Routing Rules         ← deterministic rules from TOML
    └── Coordinator LLM       ← fallback for novel situations
        ↓
Bot Broker                    ← manages substrate + agent processes
    ├── ngircd (IRC)
    ├── leafnode (NNTP)
    └── Dolt SQL
        ↓
Pipeline Agents               ← one per stage, invoked by engine
```

### Key Decisions

- **Shared substrate, namespaced** — one set of services, per-repo newsgroup hierarchies
- **Configurable pipeline** — `.honeycomb/pipeline.toml` defines stages, routing, prompts
- **Rules first, LLM fallback** — deterministic routing with intelligent escape hatch
- **Compound output → NNTP articles** — federable via standard replication
- **Watch + auto-start** — Bot Broker monitors beads transitions, feeds pipeline automatically
- **Model-agnostic** — not locked to any single LLM provider

## Coding Conventions

- Go style per `golangci-lint` defaults
- Wrap errors with context (`fmt.Errorf`)
- Document goroutine ownership
- Sanitize NNTP/IRC parameters (strip CR/LF)
- Consumer-side interfaces
- Table-driven tests for 3+ cases

## Known Traps

- **ngIRCd macOS PID:** set `ServerUID`/`ServerGID` to local user in `ngircd.conf`
- **leafnode getpeername:** needs real TCP sockets, use Go daemon wrapper
- **Bash `GROUPS`:** reserved read-only variable

## Documentation

All planning, research, and architectural notes live in the Obsidian vault at `/Users/myers/Documents/second_brain/working/honeycomb/`. Do not create documentation files in this repo.

## Relationship to The Appiary

Honeycomb shares NNTP/IRC protocols with The Appiary but is a separate project. Future hive peering enables cross-system knowledge federation.
