# Honeycomb

Honeycomb is a Go CLI that coordinates coding agents from a rough ticket to a reviewed change. Each repository defines its own stages, prompts, and routing rules in [`.honeycomb/pipeline.toml`](.honeycomb/pipeline.toml).

**Who reviews the reviewer?** If a reviewer says “looks good” without checking the tests, asking the implementation agent to rewrite the code wastes a round trip. Honeycomb can send the review back instead.

## How a change moves through Honeycomb

This repository uses Gemini to refine the ticket and plan the work, Claude to implement it, and Codex to review the change. Claude also checks the specification and the quality of the review. The [starter configuration](internal/defaults/pipeline.toml) uses Claude throughout. You can change runners stage by stage.

```mermaid
flowchart TD
    A["Refine the ticket"] --> B["Check the specification"]
    B -->|Pass| C["Analyze and plan"]
    C --> D["Implement in a Git worktree"]
    D --> E["Review the change"]
    E --> F{"Check the review"}
    F -->|Missing evidence| E
    F -->|Changes needed| D
    F -->|Pass| G["Compound the lessons learned"]
```

The [review gate](.honeycomb/prompts/review-gate.md) asks for explicit findings on correctness, security, performance, style, and test coverage. The [routing rules](.honeycomb/pipeline.toml) distinguish two cases.

- **Incomplete review.** A missing verdict or a finding without a code reference can send the work back to review.
- **Implementation needs work.** A nonzero exit that falls through to the next rule sends the feedback back to implementation.

The final [compound stage](.honeycomb/prompts/compound.md) turns lessons from the run into articles that future runs can use.

## Under the hood

`hc run` submits a ticket to the local daemon. The client can exit while the daemon continues the work. An embedded NNTP server carries messages between stages, and Dolt stores run state and history.

| Start here | What to look for |
| --- | --- |
| [CLI](cmd/hc/cmd_run.go) | How a run request reaches the daemon or runs in the foreground |
| [Workflow engine](internal/engine/engine.go) | How the engine advances a run through its stages |
| [Routing rules](internal/engine/routing.go) and [tests](internal/engine/routing_test.go) | How exit codes and gate categories select the next stage |
| [Broker](internal/broker) | How Honeycomb coordinates agent processes |
| [Prompts](.honeycomb/prompts) | What each agent receives and what it must return |

## Try it locally

From the repository root, enter the Nix development shell and build the CLI. The routing tests are a good first stop before running any agents.

```sh
nix develop
go build -o ./hc ./cmd/hc
./hc --help
go test ./internal/engine -run 'TestMatchCondition|TestRuleEvaluator'
```

For a new project, put the built `hc` binary on your PATH and run `hc init` in the target Git repository. This repository already has a pipeline.

Before running a ticket, review the prompts, configure your ticket source, and authenticate the selected agent CLIs. Start in a disposable checkout. Agents can edit files and execute commands, and hosted models may receive repository content. Review the resulting diff and test results before merging.

Run `hc up` in one terminal. In another terminal in the same repository, use `hc status` to check the services and `hc run <ticket-id>` to submit an existing ticket. For a single run without a persistent daemon, use `hc run <ticket-id> --foreground` instead.
