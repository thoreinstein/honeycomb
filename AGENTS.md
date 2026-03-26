# Agent Instructions

This file applies to all AI agents working in this repository (Claude Code, Gemini CLI, or any future agent). For tool-specific guidance, see CLAUDE.md or GEMINI.md.

## Project Overview

Honeycomb is a configurable AI development pipeline running on a local NNTP/IRC/Dolt substrate. See CLAUDE.md or GEMINI.md for full architecture details.

## Workflow Rules

### Task Tracking

This project uses **bd** (beads) for issue tracking. Run `bd onboard` to get started.

```bash
bd ready              # Find available work
bd show <id>          # View issue details
bd update <id> --claim  # Claim work atomically
bd close <id>         # Complete work
```

- Use `bd` for ALL task tracking — do NOT use TodoWrite, TaskCreate, or markdown TODO lists
- Run `bd prime` for detailed command reference and session close protocol
- Use `bd remember` for persistent knowledge — do NOT use MEMORY.md files
- Check dependencies before starting: `bd show <id>` lists blockers
- Do not start work on blocked issues

### Git Conventions

- **No remote configured yet** — all work is local
- **Branch from main** for feature work
- **One concern per commit** — atomic commits with clear messages
- **Worktrees for parallel work** — use `git worktree add` when multiple agents need simultaneous access

### Documentation

- All planning, research, and architectural notes live in the **Obsidian vault** at `/Users/myers/Documents/second_brain/working/honeycomb/`
- Do NOT create markdown documentation files in this repo
- Code comments should explain "why", not "what"

### Before Starting Work

1. Run `bd ready` to see what's available
2. Review the issue with `bd show <id>` — check for blockers and design notes
3. Claim the issue: `bd update <id> --claim`
4. Understand the existing code before making changes — read first, write second

### Before Marking Work Complete

1. Ensure tests pass: `go test ./...`
2. Ensure lint passes: `golangci-lint run ./...`
3. Ensure the build succeeds: `go build ./...`
4. Close the issue: `bd close <id>`

## Non-Interactive Shell Commands

**ALWAYS use non-interactive flags** with file operations to avoid hanging on confirmation prompts.

```bash
cp -f source dest           # NOT: cp source dest
mv -f source dest           # NOT: mv source dest
rm -f file                  # NOT: rm file
rm -rf directory            # NOT: rm -r directory
```

Other commands that may prompt:
- `scp` — use `-o BatchMode=yes`
- `ssh` — use `-o BatchMode=yes`
- `apt-get` — use `-y` flag
- `brew` — use `HOMEBREW_NO_AUTO_UPDATE=1`

## Coordination

Multiple agents may work in this repo. If you encounter unexpected changes, investigate before overwriting — it may be another agent's in-progress work. Use beads to see who has claimed what: `bd list --status=in_progress`.

<!-- BEGIN BEADS INTEGRATION v:1 profile:minimal hash:ca08a54f -->

## Beads Issue Tracker

This project uses **bd (beads)** for issue tracking. Run `bd prime` to see full workflow context and commands.

### Quick Reference

```bash
bd ready              # Find available work
bd show <id>          # View issue details
bd update <id> --claim  # Claim work
bd close <id>         # Complete work
```

### Rules

- Use `bd` for ALL task tracking — do NOT use TodoWrite, TaskCreate, or markdown TODO lists
- Run `bd prime` for detailed command reference and session close protocol
- Use `bd remember` for persistent knowledge — do NOT use MEMORY.md files
